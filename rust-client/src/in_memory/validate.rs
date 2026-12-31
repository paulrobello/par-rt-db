//! Value/document validators, coercion, and `FilterExpr` evaluation.
//!
//! Extracted from `in_memory.rs` (QA-108). Pure file movement. `stamp_ttl_default`
//! and `matches_filter` widen from private to `pub(super)` so the store/executor
//! (in `mod.rs`) and `run_query` (in `query.rs`) can call them.

use std::collections::BTreeMap;

use regex::Regex;

use super::*;

/// Deep clone of a JSON doc. Docs are pure JSON — safe to round-trip — so
/// cloning is just [`Value::clone`]. Named to mirror the TS helper.
pub fn clone_value(value: &Value) -> Value {
    value.clone()
}

/// Canonical string form for change detection, independent of key order.
/// `serde_json` with default features uses a `BTreeMap`-backed `Map`, so
/// [`Value`] already serializes with sorted keys — `to_string` is canonical.
/// If `preserve_order` is ever enabled on the `serde_json` dep, replace this
/// with a key-sorting canonicalizer (same caveat as `optimistic.rs`).
pub fn canonical(value: &Value) -> String {
    value.to_string()
}

/// `true` iff `value` is a 32-char lowercase hex string (an `_id`). Mirrors
/// the TS `/^[0-9a-f]+$/` (lowercase only).
pub fn is_hex_id(value: &Value) -> bool {
    match value.as_str() {
        Some(s) if s.len() == 32 => s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        _ => false,
    }
}

/// Parses `s` as an `i64` only when it is the value's canonical decimal
/// spelling (RT-052): `+5`, `005`, `-0`, and padded or signed zeros are
/// rejected, so every value has exactly one wire form. Mirrors server
/// `schema::is_valid_int64` (`s.parse::<i64>()` and `n.to_string() == s`).
pub fn parse_canonical_i64(s: &str) -> Option<i64> {
    s.parse::<i64>().ok().filter(|n| n.to_string() == s)
}

/// `true` iff `value` is a string holding the canonical decimal spelling of an
/// `i64` (the wire form of an `int64` field). Mirrors the TS `isInt64String`.
pub fn is_int64_string(value: &Value) -> bool {
    value.as_str().and_then(parse_canonical_i64).is_some()
}

/// `true` iff `value` is a base64-shaped string: length a multiple of 4, body in
/// `[A-Za-z0-9+/]`, at most two trailing `=`. Mirrors the TS regex
/// `/^[A-Za-z0-9+/]*={0,2}$/`.
pub fn is_base64_string(value: &Value) -> bool {
    let s = match value.as_str() {
        Some(s) => s,
        None => return false,
    };
    if s.len() % 4 != 0 {
        return false;
    }
    let bytes = s.as_bytes();
    let eq_count = bytes.iter().rev().take_while(|&&b| b == b'=').count();
    eq_count <= 2
        && bytes[..bytes.len() - eq_count]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
}

/// `true` iff `value` is a non-null, non-array JSON object. In `serde_json` the
/// only object kind is `Value::Object`, so this is `value.is_object()`.
pub fn is_plain_object(value: &Value) -> bool {
    value.is_object()
}

/// Recursive value validator — a port of server `schema::validate_value` and
/// the TS `validateValue` at `ts-client/src/in_memory.ts:150-198`. Switches on
/// the [`FieldType`] variant.
pub fn validate_value(ty: &FieldType, value: &Value) -> bool {
    match ty {
        FieldType::String => value.is_string(),
        FieldType::Number => value.is_number(),
        FieldType::Boolean => value.is_boolean(),
        FieldType::Null => value.is_null(),
        FieldType::Id { .. } => is_hex_id(value),
        // Numbers compare by value: literal 5 accepts 5.0, as on the server.
        FieldType::Literal { value: lit } => match (value, lit) {
            (Value::Number(a), Value::Number(b)) => {
                par_rt_db_core::engine::cmp_numbers(a, b) == Some(std::cmp::Ordering::Equal)
            }
            _ => value == lit,
        },
        FieldType::Optional { inner } => value.is_null() || validate_value(inner, value),
        FieldType::Union { variants } => variants.iter().any(|v| validate_value(v, value)),
        FieldType::Array { element } => value
            .as_array()
            .is_some_and(|arr| arr.iter().all(|item| validate_value(element, item))),
        FieldType::Object { fields } => {
            let map = match value.as_object() {
                Some(m) => m,
                None => return false,
            };
            // Reject unknown keys.
            for key in map.keys() {
                if !fields.contains_key(key) {
                    return false;
                }
            }
            // Declared fields: present-and-valid, or absent-and-optional.
            for (field, field_ty) in fields {
                match map.get(field) {
                    Some(v) => {
                        if !validate_value(field_ty, v) {
                            return false;
                        }
                    }
                    None if !matches!(field_ty, FieldType::Optional { .. }) => return false,
                    None => {}
                }
            }
            true
        }
        FieldType::Int64 => is_int64_string(value),
        FieldType::Bytes => is_base64_string(value),
        FieldType::Any => true,
        FieldType::Record { value: value_ty } => value
            .as_object()
            .is_some_and(|m| m.values().all(|v| validate_value(value_ty, v))),
        FieldType::Vector { dimensions } => {
            let arr = match value.as_array() {
                Some(a) => a,
                None => return false,
            };
            // pgvector stores float4: a component must be finite AND within
            // the f32 range (RT-012) — 1e308 is finite but unrepresentable.
            arr.len() == (*dimensions as usize)
                && arr.iter().all(|v| {
                    v.as_f64()
                        .is_some_and(|f| f.is_finite() && f.abs() <= f32::MAX as f64)
                })
        }
    }
}

/// Returns the relative path of the first string value or object key inside
/// `value` that contains a NUL (U+0000), or `None` when the tree is clean —
/// the mirror of server `find_nul_path`. Path segments join with `.` from
/// the scanned root; the caller adds the field name. Postgres text and jsonb
/// cannot store U+0000, so a doc Postgres would reject must fail validation
/// before it reaches a bind (adversarial round 1 RT-012).
pub(crate) fn find_nul_path(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => s.contains('\0').then(String::new),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(i, item)| find_nul_path(item).map(|rest| format!("[{i}]{rest}"))),
        Value::Object(obj) => {
            for (key, item) in obj {
                if key.contains('\0') {
                    return Some(key.clone());
                }
                if let Some(rest) = find_nul_path(item) {
                    return Some(format!("{key}.{rest}"));
                }
            }
            None
        }
        _ => None,
    }
}

/// Full-document validator — a port of server `schema::validate_doc` and the TS
/// `validateDoc` at `ts-client/src/in_memory.ts:200-219`. Returns the first
/// violation as an [`RtDbError`] with code `SCHEMA_VIOLATION`.
///
/// Reserved (`_`-prefixed) and unknown fields are rejected, every declared
/// field is either present-and-valid or absent-and-optional, and no string
/// value or object key anywhere in the doc carries a NUL (U+0000) — Postgres
/// text/jsonb cannot store one (RT-012).
pub fn validate_doc(table: &TableDef, doc: &Value) -> Result<(), RtDbError> {
    let map = doc.as_object();
    let map = match map {
        Some(m) => m,
        None => {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                "document must be a JSON object",
            ));
        }
    };
    for key in map.keys() {
        if key.contains('\0') {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!(
                    "field '{key}' contains NUL (U+0000), which Postgres text/jsonb cannot store"
                ),
            ));
        }
        if key.starts_with('_') {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!("field '{key}' is reserved"),
            ));
        }
        if !table.fields.contains_key(key) {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!("unknown field '{key}'"),
            ));
        }
    }
    for (field, field_ty) in &table.fields {
        match map.get(field) {
            Some(v) => {
                if !validate_value(field_ty, v) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("field '{field}' has an invalid value"),
                    ));
                }
                if let Some(path) = find_nul_path(v) {
                    let full = if path.is_empty() {
                        field.clone()
                    } else {
                        format!("{field}.{path}")
                    };
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "field '{full}' contains NUL (U+0000), which Postgres text/jsonb cannot store"
                        ),
                    ));
                }
                check_constraints_for_field(table, field, v)?;
            }
            None if !matches!(field_ty, FieldType::Optional { .. }) => {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!("field '{field}' is required"),
                ));
            }
            None => {}
        }
    }
    Ok(())
}

/// Unwraps `Optional` layers to the base type — constraints apply to the
/// non-null values of an optional field; null itself never violates. Port of
/// server `schema::strip_optional`.
pub(super) fn strip_optional(mut ty: &FieldType) -> &FieldType {
    while let FieldType::Optional { inner } = ty {
        ty = inner;
    }
    ty
}

/// Write-path constraint check for one present field value — a port of server
/// `schema::value::check_constraints_for_field` and the TS
/// `checkConstraintsForField`. Null never violates; a missing `constraints`
/// entry is a no-op. `min`/`max` compare inclusively — f64 compare on
/// `number`, exact i64 compare on `int64` (the decimal-string wire form parses
/// to i64); `minLength`/`maxLength` count Unicode scalar values; `pattern` is
/// an unanchored regex search. Violations are `SCHEMA_VIOLATION` naming the
/// field and constraint.
pub(super) fn check_constraints_for_field(
    table: &TableDef,
    field_name: &str,
    value: &Value,
) -> Result<(), RtDbError> {
    let Some(fc) = table.constraints.get(field_name) else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let violate = |label: &str| {
        RtDbError::new(
            ErrorCode::SchemaViolation,
            format!("field '{field_name}' violates its '{label}' constraint"),
        )
    };
    match table.fields.get(field_name).map(strip_optional) {
        Some(FieldType::Number) => {
            let v = value.as_f64().unwrap_or(f64::NAN);
            if let Some(min) = fc.min.as_ref().and_then(|n| n.as_f64())
                && v < min
            {
                return Err(violate("min"));
            }
            if let Some(max) = fc.max.as_ref().and_then(|n| n.as_f64())
                && v > max
            {
                return Err(violate("max"));
            }
        }
        Some(FieldType::Int64) => {
            let v = value.as_str().and_then(parse_canonical_i64);
            let Some(v) = v else {
                return Ok(());
            };
            let bound = |n: &serde_json::Number| {
                n.as_i64()
                    .or_else(|| n.as_f64().map(|f| f as i64))
                    .unwrap_or(i64::MAX)
            };
            if let Some(min) = fc.min.as_ref().map(bound)
                && v < min
            {
                return Err(violate("min"));
            }
            if let Some(max) = fc.max.as_ref().map(bound)
                && v > max
            {
                return Err(violate("max"));
            }
        }
        Some(FieldType::String) => {
            let s = value.as_str().unwrap_or_default();
            let len = s.chars().count() as u64;
            if let Some(lo) = fc.min_length
                && len < lo
            {
                return Err(violate("minLength"));
            }
            if let Some(hi) = fc.max_length
                && len > hi
            {
                return Err(violate("maxLength"));
            }
            if let Some(pattern) = &fc.pattern {
                let ok = Regex::new(pattern).is_ok_and(|re| re.is_match(s));
                if !ok {
                    return Err(violate("pattern"));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Push-time validation of ONE constraints entry against its field's type —
/// a port of server `schema::value::validate_constraints_entry`. The base
/// type (after `Optional` unwrapping) must be `number`/`int64` for
/// `min`/`max`, `string` for `minLength`/`maxLength`/`pattern`; a misapplied
/// constraint is a `SCHEMA_VIOLATION` naming the field. `pattern` must
/// compile under the `regex` crate (unanchored-search semantics). Also
/// enforces `min <= max` and `minLength <= maxLength` when both ends are
/// declared.
pub(super) fn validate_constraints_entry(
    field_name: &str,
    field_type: &FieldType,
    fc: &par_rt_db_core::schema::FieldConstraints,
) -> Result<(), RtDbError> {
    let base = strip_optional(field_type);
    let bounds_ok = matches!(base, FieldType::Number | FieldType::Int64);
    for (label, bound) in [("min", fc.min.as_ref()), ("max", fc.max.as_ref())] {
        let Some(bound) = bound else { continue };
        if !bounds_ok {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!(
                    "constraints on field '{field_name}': '{label}' is legal only on number/int64 fields"
                ),
            ));
        }
        if matches!(base, FieldType::Int64) && bound.is_f64() {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!(
                    "constraints on field '{field_name}': '{label}' bound must be an integer on an int64 field"
                ),
            ));
        }
    }
    let string_ok = matches!(base, FieldType::String);
    for (label, present) in [
        ("minLength", fc.min_length.is_some()),
        ("maxLength", fc.max_length.is_some()),
        ("pattern", fc.pattern.is_some()),
    ] {
        if present && !string_ok {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!(
                    "constraints on field '{field_name}': '{label}' is legal only on string fields"
                ),
            ));
        }
    }
    if let (Some(lo), Some(hi)) = (&fc.min, &fc.max) {
        let lo = lo.as_f64().unwrap_or(f64::NEG_INFINITY);
        let hi = hi.as_f64().unwrap_or(f64::INFINITY);
        if lo > hi {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!("constraints on field '{field_name}': 'min' exceeds 'max'"),
            ));
        }
    }
    if let (Some(lo), Some(hi)) = (fc.min_length, fc.max_length)
        && lo > hi
    {
        return Err(RtDbError::new(
            ErrorCode::SchemaViolation,
            format!("constraints on field '{field_name}': 'minLength' exceeds 'maxLength'"),
        ));
    }
    if let Some(pattern) = &fc.pattern
        && let Err(err) = Regex::new(pattern)
    {
        return Err(RtDbError::new(
            ErrorCode::SchemaViolation,
            format!("constraints on field '{field_name}': invalid pattern: {err}"),
        ));
    }
    Ok(())
}

/// Push-time validation of a table's whole `constraints` map — a port of
/// server `schema::validate`'s `validate_constraints`: every key names a
/// declared field, then each entry is checked by
/// [`validate_constraints_entry`]. Called by the
/// `InMemorySchemaValidateExt` schema validation (both `push_schema` and the
/// migrate derived-schema validation), so an in-memory push rejects with
/// `SCHEMA_VIOLATION` what the live server 422s.
pub(super) fn validate_constraints(table_name: &str, table: &TableDef) -> Result<(), RtDbError> {
    for (field, fc) in &table.constraints {
        let fty = table.fields.get(field).ok_or_else(|| {
            RtDbError::new(
                ErrorCode::SchemaViolation,
                format!(
                    "constraints key '{field}' is not a declared field of table '{table_name}'"
                ),
            )
        })?;
        validate_constraints_entry(field, fty, fc)?;
    }
    Ok(())
}

/// Removes keys whose value is `null` for an `Optional` field whose inner type
/// does not itself accept `null` — a port of server `strip_unset_optionals` and
/// the TS helper at `ts-client/src/in_memory.ts:225-240`. An
/// inserted/patched-then-nulled optional lands as "key absent", matching the
/// server's single representation of an unset optional.
pub fn strip_unset_optionals(table: &TableDef, doc: &Value) -> Value {
    let map = match doc.as_object() {
        Some(m) => m,
        None => return doc.clone(),
    };
    let mut out = Map::new();
    for (key, value) in map {
        if value.is_null()
            && let Some(FieldType::Optional { inner }) = table.fields.get(key)
            && !validate_value(inner, value)
        {
            continue;
        }
        out.insert(key.clone(), value.clone());
    }
    Value::Object(out)
}

/// Stamps the TTL field at insert when the table declares a
/// `default_duration_ms` and the document omits the field. After this, the TTL
/// field is ordinary (patch/replace manipulate it normally). Mirrors server
/// `txn::stamp_ttl_default` and the TS `stampTtlDefault`
/// (`ts-client/src/in_memory.ts:407-425`); runs BEFORE validation so the
/// stamped value satisfies a required numeric field. Returns a cloned map with
/// the field set when a stamp is applied, otherwise the original doc cloned
/// unchanged.
pub(super) fn stamp_ttl_default(
    table_def: &TableDef,
    doc: &Map<String, Value>,
    now: i64,
) -> Map<String, Value> {
    if let Some(ttl) = &table_def.ttl
        && let Some(d) = ttl.default_duration_ms
        && !doc.contains_key(&ttl.field)
    {
        let mut out = doc.clone();
        let at = now.saturating_add(d);
        // int64 travels as a decimal string.
        let value = if is_int64_field(table_def.fields.get(&ttl.field)) {
            Value::String(at.to_string())
        } else {
            Value::from(at)
        };
        out.insert(ttl.field.clone(), value);
        out
    } else {
        doc.clone()
    }
}

/// Stamps the table's `updatedAtField` (FM-36) with `now`, overwriting any
/// client-supplied value — the same authority model as the server's owner
/// stamp. Runs on every version-bumping write path: insert, patch, replace,
/// upsert (both branches), patchByQuery, and cascade setNull. The value
/// matches the field's wire convention: a JSON number on `number`, a decimal
/// string on `int64`. Mirrors server `txn::stamp_updated_at`; like
/// [`stamp_ttl_default`] it runs BEFORE validation so the stamp satisfies a
/// required field. Returns a cloned map with the field stamped, otherwise the
/// original doc cloned unchanged.
pub(super) fn stamp_updated_at(
    table_def: &TableDef,
    doc: &Map<String, Value>,
    now: i64,
) -> Map<String, Value> {
    if let Some(field) = &table_def.updated_at_field {
        let mut out = doc.clone();
        let value = match table_def.fields.get(field) {
            Some(FieldType::Int64) => Value::String(now.to_string()),
            _ => Value::from(now),
        };
        out.insert(field.clone(), value);
        out
    } else {
        doc.clone()
    }
}

/// Applies the table's push-time-validated `defaults` (FM-32) to a NEW
/// document: every key the doc omits is stamped from the schema. Runs after
/// [`stamp_ttl_default`] (a ttl default on the same field wins) and before the
/// owner/principal stamps (server-stamped values win). Callers are exactly the
/// new-document paths — insert, replace, upsert-insert; `patch` (and
/// upsert-update / patch-by-query) never re-apply, so clearing an optional
/// field stays cleared. Mirrors server `txn::apply_defaults`; like
/// `stamp_ttl_default` it runs BEFORE validation so a stamped value satisfies
/// a required field. Returns a cloned map with the defaults set, otherwise the
/// original doc cloned unchanged.
pub(super) fn apply_defaults(table_def: &TableDef, doc: &Map<String, Value>) -> Map<String, Value> {
    let mut out = doc.clone();
    for (field, value) in &table_def.defaults {
        if !out.contains_key(field) {
            out.insert(field.clone(), value.clone());
        }
    }
    out
}

/// The server's insert stamps in `do_insert` order: ttl default, updatedAt,
/// defaults, auto-increment, computed. [`validate_insert_doc`] shares it with
/// the engine's insert so the two cannot drift.
pub(super) fn stamp_insert(
    table_def: &TableDef,
    doc: &Map<String, Value>,
    now: i64,
    auto_increment: impl FnOnce(Map<String, Value>) -> Map<String, Value>,
) -> Result<Map<String, Value>, RtDbError> {
    let stamped = stamp_ttl_default(table_def, doc, now);
    let stamped = stamp_updated_at(table_def, &stamped, now);
    let stamped = apply_defaults(table_def, &stamped);
    // Auto-increment overwrites any client value and any defaults entry
    // (FM-37). Computed runs last (ENH-028) so its expressions see final
    // inputs.
    stamp_computed(table_def, auto_increment(stamped), now)
}

/// [`validate_doc`] for a document about to be inserted: applies the fields the
/// server fills at insert (with `1` standing in for the auto-increment value),
/// then validates. The owner stamp of a scoped token is not applied, so a
/// required `ownerField` missing from `doc` is still reported.
pub fn validate_insert_doc(table: &TableDef, doc: &Value, now: i64) -> Result<(), RtDbError> {
    let Some(map) = doc.as_object() else {
        return validate_doc(table, doc);
    };
    let stamped = stamp_insert(table, map, now, |mut doc| {
        if let Some(field) = &table.auto_increment_field {
            doc.insert(field.clone(), Value::String("1".to_string()));
        }
        doc
    })?;
    validate_doc(table, &Value::Object(stamped))
}

/// Applies a patch's `fields` onto `doc` — a port of server `txn::apply_patch`
/// and the TS `applyPatch` (`ts-client/src/in_memory.ts:243-265`). A `null`
/// onto an `Optional` field whose inner type doesn't itself accept `null`
/// deletes the key (mirroring `strip_unset_optionals`'s single representation
/// of an unset optional); the merged doc is then re-validated whole.
///
/// The auto-increment field (FM-37) is server-assigned and immutable after
/// insert. A patch may carry it back unchanged (round-trip friendly), but any
/// different value — including a type-shifted form of the same number — is
/// rejected. Mirrors the check at the top of server `txn::apply_patch`;
/// because every patch-shaped path here (`Patch`, upsert's update branch,
/// `patchByQuery`, cascade setNull) funnels through this function, one check
/// covers them all exactly as on the server.
///
/// ENH-028: a computed key in the patch is dropped, not merged — the stamp
/// below re-derives it from the final doc, so skipping here also keeps a
/// wrong-typed client value from failing `validate_value` first. After the
/// merge, `stamp_computed` re-evaluates every computed entry over the merged
/// doc (`now` feeds `Now` expressions) and the result is re-validated whole,
/// exactly the server's apply_patch order.
pub fn apply_patch(
    table: &TableDef,
    doc: &Value,
    fields: &Map<String, Value>,
    now: i64,
) -> Result<Value, RtDbError> {
    if let Some(auto) = &table.auto_increment_field
        && let Some(value) = fields.get(auto)
        && doc.get(auto) != Some(value)
    {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("autoIncrementField '{auto}' cannot be changed"),
        ));
    }
    let mut merged = match doc.as_object() {
        Some(m) => m.clone(),
        None => Map::new(),
    };
    for (field, value) in fields {
        // A computed key in the patch is dropped, not merged (see the doc
        // comment above) — the stamp below re-derives it from the final doc.
        if table.computed.contains_key(field) {
            continue;
        }
        let field_ty = match table.fields.get(field) {
            Some(t) => t,
            None => {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!("unknown field '{field}'"),
                ));
            }
        };
        // null on an Optional<String> (or any Optional whose inner rejects null)
        // deletes the key — the server's strip_unset_optionals semantics.
        let strip = if let FieldType::Optional { inner } = field_ty {
            value.is_null() && !validate_value(inner, value)
        } else {
            false
        };
        if strip {
            merged.remove(field);
            continue;
        }
        if !validate_value(field_ty, value) {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!("field '{field}' has an invalid value"),
            ));
        }
        merged.insert(field.clone(), value.clone());
    }
    let merged = stamp_computed(table, merged, now)?;
    let merged_value = Value::Object(merged);
    validate_doc(table, &merged_value)?;
    Ok(merged_value)
}

// ---------------------------------------------------------------------------
// Filter evaluation — a port of `validateFilter`/`evalFilterExpr` and the leaf
// helpers in `ts-client/src/in_memory.ts:361-488`. The server compiles a
// `FilterExpr` once against the table's declared fields
// (`query::compile_filter`), then evaluates the compiled predicate per row
// (`query::jsonb_lhs_and_bind`). This harness mirrors that two-phase split:
// [`validate_filter`] runs once in `run_query` before the row loop,
// [`eval_filter_expr`] runs per row inside [`matches_filter`].
// ---------------------------------------------------------------------------

/// The six leaf comparison operators, mirroring `FilterLeafOp` in the TS
/// source. Used as the dispatch key for [`compare_leaf`]/[`compare_values`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterOp {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// Value-kind domain that picks the comparison semantics for a leaf, mirroring
/// `inValueKind`'s three variants. Post-[`check_leaf_value`] the
/// `Boolean` fallthrough is unreachable — every value is one of the three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueKind {
    String,
    Number,
    Boolean,
}

/// Structural + kind validation of a [`FilterExpr`] against a table's declared
/// fields, mirroring server `query::compile_filter` (both its
/// `validate_filter_expr_fields` pre-checks and the per-leaf
/// `field_lhs_and_bind` typing) and the TS `validateFilter`
/// (`ts-client/src/in_memory.ts:361-386`). Returns `BAD_REQUEST` for: an empty
/// `and`/`or`, an empty `in`, an unknown field, a non-string/number/boolean
/// leaf value, mixed-type `in` values, a value whose JSON kind does not
/// match the field's declared type (SEC-126 — indexed fields type through the
/// eq-bind conversion, other declared fields through the jsonb kind check),
/// or an `olderThan` leaf — this is the READ-context entry point; only
/// [`validate_by_query_filter`] (the by-query step filters) admits it.
/// Call once before evaluating per row.
pub fn validate_filter(expr: &FilterExpr, table: &TableDef) -> Result<(), RtDbError> {
    validate_filter_expr_fields(expr, table, false)
}

/// SEC-007: hard ceiling on `and`/`or`/`not` nesting in a filter expression.
/// Mirrors `server/src/schema/filter.rs::MAX_FILTER_DEPTH`.
pub const MAX_FILTER_DEPTH: usize = 32;

/// SEC-007: hard ceiling on `in` list length. Mirrors
/// `server/src/schema/filter.rs::MAX_IN_VALUES`.
pub const MAX_IN_VALUES: usize = 1000;

/// Cap on the values one filter binds in total. Mirrors
/// `server/src/schema/filter.rs::MAX_FILTER_BINDS`.
pub const MAX_FILTER_BINDS: usize = 60_000;

/// The by-query step-filter chokepoint (`patchByQuery`/`deleteByQuery`) — the
/// ONE filter context that accepts the execution-time-relative `olderThan`
/// leaf, mirroring server `compile_scan_where`'s
/// `compile_filter(.., allow_relative_time = true)`: its cutoff is derived
/// from the engine clock at execution (per fire for a scheduled txn), which
/// is the whole point of the operator.
pub fn validate_by_query_filter(expr: &FilterExpr, table: &TableDef) -> Result<(), RtDbError> {
    validate_filter_expr_fields(expr, table, true)
}

/// Core walk behind both entry points — the `allow_relative_time` axis of
/// server `schema::validate_filter_expr_fields` (the engine's filter
/// validation has no principal-marker mode, so this flag is the only axis).
fn validate_filter_expr_fields(
    expr: &FilterExpr,
    table: &TableDef,
    allow_relative_time: bool,
) -> Result<(), RtDbError> {
    validate_filter_expr_fields_at(expr, table, allow_relative_time, 1)?;
    if count_filter_values(expr) > MAX_FILTER_BINDS {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("filter: at most {MAX_FILTER_BINDS} values in total"),
        ));
    }
    Ok(())
}

/// The values the server would bind for `expr`.
fn count_filter_values(expr: &FilterExpr) -> usize {
    match expr {
        FilterExpr::And { exprs } | FilterExpr::Or { exprs } => {
            exprs.iter().map(count_filter_values).sum()
        }
        FilterExpr::Not { expr } => count_filter_values(expr),
        FilterExpr::In { values, .. } => values.len(),
        FilterExpr::Exists { .. } => 0,
        _ => 1,
    }
}

/// Depth-tracking walk behind [`validate_filter_expr_fields`]. `depth` starts
/// at 1 for the top-level expr and increments for each child of `And`/`Or`/
/// `Not`, mirroring server `validate_filter_expr_fields_at`.
fn validate_filter_expr_fields_at(
    expr: &FilterExpr,
    table: &TableDef,
    allow_relative_time: bool,
    depth: usize,
) -> Result<(), RtDbError> {
    if depth > MAX_FILTER_DEPTH {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("filter nesting exceeds {MAX_FILTER_DEPTH} levels"),
        ));
    }
    match expr {
        FilterExpr::And { exprs } => {
            if exprs.is_empty() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "and filter requires at least one expr",
                ));
            }
            for e in exprs {
                validate_filter_expr_fields_at(e, table, allow_relative_time, depth + 1)?;
            }
            Ok(())
        }
        FilterExpr::Or { exprs } => {
            if exprs.is_empty() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "or filter requires at least one expr",
                ));
            }
            for e in exprs {
                validate_filter_expr_fields_at(e, table, allow_relative_time, depth + 1)?;
            }
            Ok(())
        }
        FilterExpr::In { field, values } => {
            if values.is_empty() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "in filter requires at least one value",
                ));
            }
            if values.len() > MAX_IN_VALUES {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!("in: at most {MAX_IN_VALUES} values"),
                ));
            }
            for v in values {
                check_leaf_value(field, v, table)?;
            }
            // int64 values convert to one kind, so strings and integers mix.
            let converts = is_int64_field(Some(leaf_field_type(field, table)?));
            let first_kind = in_value_kind(&values[0]);
            for v in &values[1..] {
                if !converts && in_value_kind(v) != first_kind {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        "in filter values must all be the same type",
                    ));
                }
            }
            for v in values {
                check_leaf_kind(field, v, table)?;
            }
            Ok(())
        }
        FilterExpr::Eq { field, value }
        | FilterExpr::Neq { field, value }
        | FilterExpr::Gt { field, value }
        | FilterExpr::Gte { field, value }
        | FilterExpr::Lt { field, value }
        | FilterExpr::Lte { field, value } => {
            let ordering = matches!(
                expr,
                FilterExpr::Gt { .. }
                    | FilterExpr::Gte { .. }
                    | FilterExpr::Lt { .. }
                    | FilterExpr::Lte { .. }
            );
            if !ordering {
                return check_leaf(field, value, table);
            }
            let column = index_column_type(leaf_field_type(field, table)?).map_err(|_| {
                RtDbError::new(
                    ErrorCode::BadRequest,
                    format!("field '{field}' must be a scalar indexable type for comparison"),
                )
            })?;
            check_leaf(field, value, table)?;
            // A string literal or a union of them is a text column, which
            // only a string can be ordered against.
            if column.pg == query::PgType::Text && !value.is_string() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "filter on field '{field}' value kind does not match declared field type"
                    ),
                ));
            }
            Ok(())
        }
        FilterExpr::Contains { field, value } => {
            let ty = leaf_field_type(field, table)?;
            let inner = match ty {
                FieldType::Optional { inner } => inner.as_ref(),
                _ => ty,
            };
            let compatible = match inner {
                FieldType::Array { element } => {
                    index_column_type(element).is_ok_and(|column| column.pg == query::PgType::Text)
                }
                _ => false,
            };
            if !compatible {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "field '{field}' must be an array-of-strings (or array-of-id) field for contains"
                    ),
                ));
            }
            check_leaf(field, value, table)
        }
        // Execution-time-relative leaf, in the server's check order: context,
        // ms >= 0, declared field, numeric field type. Everything except the
        // context gate also guards the by-query path (the server runs the
        // same four checks from `validate_filter_expr_fields` there).
        FilterExpr::OlderThan { field, ms } => {
            if !allow_relative_time {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "olderThan filter is only allowed in patchByQuery/deleteByQuery filters",
                ));
            }
            if *ms < 0 {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "olderThan ms must be >= 0",
                ));
            }
            let fty = leaf_field_type(field, table)?;
            let inner = match fty {
                FieldType::Optional { inner } => inner.as_ref(),
                _ => fty,
            };
            if !matches!(inner, FieldType::Number | FieldType::Int64) {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!("field '{field}' must be a number or int64 field for olderThan"),
                ));
            }
            Ok(())
        }
        FilterExpr::Not { expr } => {
            validate_filter_expr_fields_at(expr, table, allow_relative_time, depth + 1)
        }
        FilterExpr::Exists { field } => {
            leaf_field_type(field, table)?;
            Ok(())
        }
    }
}

/// Resolves a filter field to its declared type, `BAD_REQUEST`ing on an
/// unknown field. The guard every leaf shape runs before its value checks.
fn leaf_field_type<'a>(field: &str, table: &'a TableDef) -> Result<&'a FieldType, RtDbError> {
    table.fields.get(field).ok_or_else(|| {
        RtDbError::new(
            ErrorCode::BadRequest,
            format!("filter references unknown field '{field}'"),
        )
    })
}

/// `BAD_REQUEST` if `field` is not in the table's declared fields or `value`
/// is not a string/number/boolean. Mirrors `checkLeafValue`
/// (`ts-client/src/in_memory.ts:388-395`).
fn check_leaf_value(field: &str, value: &Value, table: &TableDef) -> Result<(), RtDbError> {
    leaf_field_type(field, table)?;
    if !matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            "filter value must be a string, number, or boolean",
        ));
    }
    Ok(())
}

/// One value-carrying leaf after the scalar guard: the SEC-126 kind check.
fn check_leaf(field: &str, value: &Value, table: &TableDef) -> Result<(), RtDbError> {
    check_leaf_value(field, value, table)?;
    check_leaf_kind(field, value, table)
}

/// SEC-126: type-checks a leaf value against the field's declared type,
/// mirroring server `query::field_lhs_and_bind`. A field appearing in any
/// declared index types through the same eq-bind conversion as index `eq`
/// prefixes ([`coerce_index_value`], the `eq_bind_for` mirror — an indexed
/// int64 field takes its decimal-STRING wire form); any other declared field
/// requires only the value's JSON kind to match the declared type
/// ([`validate_jsonb_comparison_value`]). Mismatch is a `BAD_REQUEST` before
/// any row is evaluated, not a permissive no-match.
fn check_leaf_kind(field: &str, value: &Value, table: &TableDef) -> Result<(), RtDbError> {
    let field_ty = leaf_field_type(field, table)?;
    let indexed = table
        .indexes
        .iter()
        .any(|idx| idx.fields.iter().any(|f| f == field));
    if indexed {
        return coerce_index_value(table, field, value).map(|_| ());
    }
    validate_jsonb_comparison_value(field, field_ty, value)
}

/// Returns `Ok(())` when `value`'s JSON kind can be compared against a
/// declared-but-not-indexed field of type `ty`, else `Err(BadRequest)` — a
/// port of server `query::validate_jsonb_comparison_value`. The `Optional`
/// wrapper is unwrapped. RT-002: int64 accepts the exact decimal-string wire
/// form OR an integral JSON number on this path, matching the indexed path —
/// the server casts `(doc->>'f')::int8` and an f64 cast would round past
/// 2^53. A fractional/exponent number is a kind mismatch on both paths.
/// Complex/unknown field types (Any, Literal, Union, Array, Object, …)
/// accept any scalar so existing callers are not widened.
fn validate_jsonb_comparison_value(
    field: &str,
    ty: &FieldType,
    value: &Value,
) -> Result<(), RtDbError> {
    let inner = match ty {
        FieldType::Optional { inner } => inner.as_ref(),
        _ => ty,
    };
    // Postgres text cannot carry U+0000; reject at the bind seam (RT-012).
    // The int64 arm compares on the exact-i64 path and already rejects
    // unparseable strings through its kind check, so it skips this gate
    // like the server's jsonb_lhs_and_bind.
    if !matches!(inner, FieldType::Int64)
        && let Value::String(s) = value
        && s.contains('\0')
    {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            "filter value contains NUL (U+0000), which Postgres text/jsonb cannot store",
        ));
    }
    let ok = match inner {
        FieldType::String | FieldType::Id { .. } | FieldType::Bytes => value.is_string(),
        FieldType::Number => value.is_number(),
        // RT-002: exact int64 — a PARSEABLE decimal string or an integral
        // number (`0.0` counts: serde parses it as f64), no f64 rounding,
        // same kinds as the indexed path. A non-numeric string is rejected at
        // bind time on the server (`::int8` cast input), so the port rejects
        // it here too.
        FieldType::Int64 => {
            value.as_str().and_then(parse_canonical_i64).is_some() || value.is_i64() || {
                let f = value.as_f64();
                f.map(|f| f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0)
                    .unwrap_or(false)
            }
        }
        FieldType::Boolean => value.is_boolean(),
        // Any / Literal / Union / Array / Object / Record / Vector / Null:
        // no reliable static check; accept any scalar (existing behavior).
        _ => matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)),
    };
    if ok {
        Ok(())
    } else {
        Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("filter on field '{field}' value kind does not match declared field type"),
        ))
    }
}

/// Value-kind domain for an `in` value, mirroring `inValueKind`
/// (`ts-client/src/in_memory.ts:397-401`).
fn in_value_kind(value: &Value) -> ValueKind {
    match value {
        Value::String(_) => ValueKind::String,
        Value::Number(_) => ValueKind::Number,
        _ => ValueKind::Boolean,
    }
}

/// Evaluate a [`FilterExpr`] predicate against a stored doc, mirroring server
/// `query::field_lhs_and_bind` / `jsonb_lhs_and_bind` and the TS
/// `evalFilterExpr` (`ts-client/src/in_memory.ts:410-421`): the filter value's
/// kind picks the comparison domain — string compares the doc field's `->>`
/// text, number compares it as `float8`, boolean as `boolean` — EXCEPT on a
/// declared `int64` field, where a string value (the wire form the server
/// types as a `bigint` bind, whether via an index's typed column or the jsonb
/// path) compares numerically: decimal strings must order `-605 < -1 < 15`,
/// not lexicographically (ENH-027 parity fix). A null/absent field never
/// matches (SQL NULL exclusion). `fields` is the table's declared field map
/// (pass an empty map for type-less evaluation, e.g. unit tests). Assumes
/// [`validate_filter`] already passed. An `olderThan` leaf fail-closes to
/// `false` here — this entry point serves the read filters, `authorize`
/// predicates, case whens, and unique-index wheres, every one of which
/// rejects the operator at validation (the by-query scan uses
/// [`eval_filter_expr_at`], mirroring server `filter_matches`'s `false` arm).
pub fn eval_filter_expr(
    expr: &FilterExpr,
    doc: &Value,
    fields: &BTreeMap<String, FieldType>,
) -> bool {
    eval_filter_with_clock(expr, doc, fields, None)
}

/// The by-query evaluator: identical to [`eval_filter_expr`] except that an
/// `olderThan` leaf compares the doc value against `now − ms` — strict
/// less-than, with `now` the engine clock at execution. Callers read the
/// clock ONCE per step (the server derives the cutoff a single time when it
/// compiles the scan predicate), so every row of one scan sees the same
/// cutoff.
pub fn eval_filter_expr_at(
    expr: &FilterExpr,
    doc: &Value,
    fields: &BTreeMap<String, FieldType>,
    now: i64,
) -> bool {
    eval_filter_with_clock(expr, doc, fields, Some(now))
}

/// Shared core: `now` is `Some` only on the by-query path (the one context
/// whose validation admits `olderThan`); `None` fail-closes that leaf.
fn eval_filter_with_clock(
    expr: &FilterExpr,
    doc: &Value,
    fields: &BTreeMap<String, FieldType>,
    now: Option<i64>,
) -> bool {
    match expr {
        FilterExpr::And { exprs } => exprs
            .iter()
            .all(|e| eval_filter_with_clock(e, doc, fields, now)),
        FilterExpr::Or { exprs } => exprs
            .iter()
            .any(|e| eval_filter_with_clock(e, doc, fields, now)),
        FilterExpr::In { field, values } => values
            .iter()
            .any(|v| compare_leaf(FilterOp::Eq, field, v, doc, fields)),
        FilterExpr::Eq { field, value } => compare_leaf(FilterOp::Eq, field, value, doc, fields),
        FilterExpr::Neq { field, value } => compare_leaf(FilterOp::Neq, field, value, doc, fields),
        FilterExpr::Gt { field, value } => compare_leaf(FilterOp::Gt, field, value, doc, fields),
        FilterExpr::Gte { field, value } => compare_leaf(FilterOp::Gte, field, value, doc, fields),
        FilterExpr::Lt { field, value } => compare_leaf(FilterOp::Lt, field, value, doc, fields),
        FilterExpr::Lte { field, value } => compare_leaf(FilterOp::Lte, field, value, doc, fields),
        FilterExpr::Not { expr } => !eval_filter_with_clock(expr, doc, fields, now),
        FilterExpr::Contains { field, value } => match doc.get(field) {
            Some(Value::Array(arr)) => arr.iter().any(|v| v == value),
            _ => false,
        },
        FilterExpr::Exists { field } => matches!(doc.get(field), Some(v) if !v.is_null()),
        // `now == None` is the fail-closed context (see `eval_filter_expr`).
        // With a clock: strict `value < now − ms`; a null/absent/non-numeric
        // value never matches (SQL NULL exclusion — the server's NULL lhs
        // falls out of the `<` comparison). An int64 field's decimal-string
        // wire form parses and compares exactly as i64 (the typed `bigint`
        // column path — `i64::MAX` is not f64-exact); everything else
        // compares as `float8` via `doc_to_number` (numeric strings parse,
        // mirroring `(doc->>'f')::float8`).
        FilterExpr::OlderThan { field, ms } => now.is_some_and(|now| {
            let cutoff = now.saturating_sub(*ms);
            match doc.get(field) {
                Some(Value::String(s)) if is_int64_field(fields.get(field)) => {
                    s.parse::<i64>().is_ok_and(|lhs| lhs < cutoff)
                }
                Some(v) if !v.is_null() => doc_to_number(v).is_some_and(|lhs| lhs < cutoff as f64),
                _ => false,
            }
        }),
    }
}

/// Per-leaf comparison, mirroring `compareLeaf`
/// (`ts-client/src/in_memory.ts:423-444`) plus the server's typed-column arm
/// for declared `int64` fields (ENH-027 parity fix — see
/// [`eval_filter_expr`]). `doc[field]` null/absent → `false` (SQL NULL
/// exclusion); the filter value's kind picks the comparison domain, except
/// that a string value against a declared `int64` field compares numerically.
fn compare_leaf(
    op: FilterOp,
    field: &str,
    filter_value: &Value,
    doc: &Value,
    fields: &BTreeMap<String, FieldType>,
) -> bool {
    let doc_val = match doc.get(field) {
        Some(v) if !v.is_null() => v,
        _ => return false,
    };
    // A field with no fixed scalar kind compares by JSON kind, as the server's
    // jsonb comparison does.
    if !has_scalar_kind(fields.get(field))
        && let (Value::Number(lhs), Value::Number(rhs)) = (doc_val, filter_value)
    {
        return par_rt_db_core::engine::cmp_numbers(lhs, rhs)
            .is_some_and(|order| compare_values(op, &order, &std::cmp::Ordering::Equal));
    }
    if matches!(op, FilterOp::Eq | FilterOp::Neq) && !has_scalar_kind(fields.get(field)) {
        return query::same_value(doc_val, filter_value) == (op == FilterOp::Eq);
    }
    if is_int64_field(fields.get(field))
        && (matches!(filter_value, Value::String(_)) || filter_value.as_i64().is_some())
    {
        // RT-002: the server binds int64 filter comparisons (string OR
        // integral number) as exact `int8`/i64 on both the typed column and
        // the jsonb path. Parse both sides exactly as i64 (i64::MAX is not
        // f64-exact); an unparseable value never matches.
        let lhs = doc_val
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .or_else(|| doc_val.as_i64())
            .or_else(|| {
                doc_val
                    .as_f64()
                    .filter(|f| f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0)
                    .map(|f| f as i64)
            });
        let Some(lhs) = lhs else {
            return false;
        };
        let rhs = match filter_value {
            Value::String(s) => s.parse::<i64>().ok(),
            other => other.as_i64().or_else(|| {
                other
                    .as_f64()
                    .filter(|f| f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0)
                    .map(|f| f as i64)
            }),
        };
        let Some(rhs) = rhs else {
            return false;
        };
        return compare_values(op, &lhs, &rhs);
    }
    match filter_value {
        Value::String(s) => {
            let lhs = doc_to_text(doc_val);
            compare_values(op, &lhs, s)
        }
        Value::Number(_) => match doc_to_number(doc_val) {
            Some(lhs) => match filter_value.as_f64() {
                Some(rhs) => compare_values(op, &lhs, &rhs),
                None => false,
            },
            None => false,
        },
        Value::Bool(b) => match doc_val {
            Value::Bool(db) => compare_values(op, db, b),
            _ => false,
        },
        // Unreachable post-validate (`check_leaf_value` rejects non-string/
        // number/boolean values); defensively treat as no-match.
        _ => false,
    }
}

/// Whether the declared type fixes one scalar kind (through `Optional`). A
/// field with no declaration counts as scalar.
fn has_scalar_kind(ty: Option<&FieldType>) -> bool {
    let inner = match ty {
        Some(FieldType::Optional { inner }) => Some(inner.as_ref()),
        other => other,
    };
    matches!(
        inner,
        None | Some(
            FieldType::String
                | FieldType::Id { .. }
                | FieldType::Bytes
                | FieldType::Number
                | FieldType::Int64
                | FieldType::Boolean
        )
    )
}

/// Whether a declared field type is `int64` (an `optional<int64>` unwraps to
/// it — `eq_bind_for` unwraps `Optional` the same way).
fn is_int64_field(ty: Option<&FieldType>) -> bool {
    match ty {
        Some(FieldType::Int64) => true,
        Some(FieldType::Optional { inner }) => matches!(**inner, FieldType::Int64),
        _ => false,
    }
}

/// Mirrors Postgres `doc->>'field'`: the JSON text of the value. Ports
/// `docToText` (`ts-client/src/in_memory.ts:447-452`) — string→as-is,
/// number→`JSON.stringify(n)` (integer-valued numbers render without a decimal
/// point, matching JS), boolean→"true"/"false", else JSON text.
fn doc_to_text(doc_val: &Value) -> String {
    match doc_val {
        Value::String(s) => s.clone(),
        // JS `JSON.stringify` renders integer-valued numbers with no decimal
        // (`5`, not `5.0`); serde_json emits `"5.0"` for a float-backed
        // integer, so route integer-backed numbers to their exact form and
        // canonicalize integer-valued floats within JS's safe-integer range.
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(u) = n.as_u64() {
                u.to_string()
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() && f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0 {
                    (f as i64).to_string()
                } else {
                    n.to_string()
                }
            } else {
                n.to_string()
            }
        }
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

/// Mirrors Postgres `(doc->>'field')::float8`: a finite number, or a parsed
/// numeric string. Ports `docToNumber` (`ts-client/src/in_memory.ts:455-462`).
fn doc_to_number(doc_val: &Value) -> Option<f64> {
    match doc_val {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            trimmed.parse::<f64>().ok().filter(|f| f.is_finite())
        }
        _ => None,
    }
}

/// Op dispatch over a same-typed pair (string/number/boolean — the filter
/// value's kind fixes the domain, so the operands never mix). Ports
/// `compareValues` (`ts-client/src/in_memory.ts:464-483`).
fn compare_values<T: PartialEq + PartialOrd>(op: FilterOp, lhs: &T, rhs: &T) -> bool {
    match op {
        FilterOp::Eq => lhs == rhs,
        FilterOp::Neq => lhs != rhs,
        FilterOp::Gt => lhs > rhs,
        FilterOp::Gte => lhs >= rhs,
        FilterOp::Lt => lhs < rhs,
        FilterOp::Lte => lhs <= rhs,
    }
}

/// Filter hook for [`InMemoryRtDbClient::run_query`] and the by-query write
/// steps. Delegates to [`eval_filter_expr`]; validation runs once in
/// `run_query` before the row loop, so by the time this runs the filter is
/// structurally sound.
pub(super) fn matches_filter(
    expr: &FilterExpr,
    doc: &Value,
    fields: &BTreeMap<String, FieldType>,
) -> bool {
    eval_filter_expr(expr, doc, fields)
}
