//! Value-level validation and typing: `validate_value`/`validate_doc` (checked
//! against `FieldType` at write time) and `indexed_column_type` (the
//! typed-column mapping shared with `ddl`). `is_widening_of` (the safe-widening
//! rule for additive schema pushes) lives in `par_rt_db_core::schema` (ARC-004)
//! and is re-exported from `schema::types`. Structural schema validation lives
//! in `schema::validate`.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use regex::Regex;

use crate::error::RtDbError;

use super::types::{FieldConstraints, FieldType, TableDef};

/// Short tag naming a field type's kind, for error messages.
fn type_tag(ty: &FieldType) -> &'static str {
    match ty {
        FieldType::String => "string",
        FieldType::Number => "number",
        FieldType::Boolean => "boolean",
        FieldType::Null => "null",
        FieldType::Id { .. } => "id",
        FieldType::Literal { .. } => "literal",
        FieldType::Optional { .. } => "optional",
        FieldType::Union { .. } => "union",
        FieldType::Array { .. } => "array",
        FieldType::Object { .. } => "object",
        FieldType::Int64 => "int64",
        FieldType::Bytes => "bytes",
        FieldType::Any => "any",
        FieldType::Record { .. } => "record",
        FieldType::Vector { .. } => "vector",
    }
}

fn is_string_literal_union(variants: &[FieldType]) -> bool {
    !variants.is_empty()
        && variants
            .iter()
            .all(|variant| matches!(variant, FieldType::Literal { value } if value.is_string()))
}

/// Whether a field type is array-of-strings-compatible: `Array<T>` (or
/// `Optional<Array<T>>`) where `T`'s `indexed_column_type` maps to Postgres
/// `text`. Used by `collaboratorsField` validation — the jsonb `?` membership
/// test is sound against a bound text uid only when the array elements are
/// themselves string-compatible. Unwraps one layer of `Optional` to admit
/// nullable collaborator arrays, mirroring `owner_field`'s Optional handling.
pub(super) fn is_string_array_field(ty: &FieldType) -> bool {
    let inner = match ty {
        FieldType::Optional { inner } => inner,
        other => other,
    };
    if let FieldType::Array { element } = inner {
        indexed_column_type(element).is_ok_and(|(pg_type, _)| pg_type == "text")
    } else {
        false
    }
}

/// Column type for an indexed field. Indexable types: `String`->"text",
/// `Number`->"double precision", `Int64`->"bigint", `Boolean`->"boolean",
/// `Id`->"text", `Literal(string)`->"text", `Union` where every variant is
/// `Literal(string)`->"text". `Optional<indexable>` -> (pg_type, nullable=true).
/// Anything else is an error.
pub fn indexed_column_type(ty: &FieldType) -> Result<(&'static str, bool), RtDbError> {
    match ty {
        FieldType::String => Ok(("text", false)),
        FieldType::Number => Ok(("double precision", false)),
        FieldType::Int64 => Ok(("bigint", false)),
        FieldType::Boolean => Ok(("boolean", false)),
        FieldType::Id { .. } => Ok(("text", false)),
        FieldType::Literal { value } if value.is_string() => Ok(("text", false)),
        FieldType::Union { variants } if is_string_literal_union(variants) => Ok(("text", false)),
        FieldType::Optional { inner } => {
            let (pg_type, _) = indexed_column_type(inner)?;
            Ok((pg_type, true))
        }
        other => Err(RtDbError::schema(format!(
            "field type '{}' is not indexable",
            type_tag(other)
        ))),
    }
}

fn is_valid_id(value: &serde_json::Value) -> bool {
    match value.as_str() {
        Some(s) => {
            s.len() == 32
                && s.chars()
                    .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
        }
        None => false,
    }
}

/// An int64 is the canonical decimal spelling of an `i64`: the string must
/// equal its own parsed value's `to_string()` (RT-052), so `+5`, `005`, `-0`
/// are rejected and every value has exactly one wire form.
pub(crate) fn parse_canonical_int64(s: &str) -> Option<i64> {
    s.parse::<i64>().ok().filter(|n| n.to_string() == s)
}

fn is_valid_int64(value: &serde_json::Value) -> bool {
    value.as_str().and_then(parse_canonical_int64).is_some()
}

fn is_valid_base64(value: &serde_json::Value) -> bool {
    match value.as_str() {
        Some(s) => STANDARD.decode(s).is_ok(),
        None => false,
    }
}

/// Whether some JSON string is a valid value of `ty`. Exhaustive, so a new
/// type has to be classified.
pub(crate) fn admits_string(ty: &FieldType) -> bool {
    match ty {
        FieldType::String
        | FieldType::Id { .. }
        | FieldType::Int64
        | FieldType::Bytes
        | FieldType::Any => true,
        FieldType::Literal { value } => value.is_string(),
        FieldType::Optional { inner } => admits_string(inner),
        FieldType::Union { variants } => variants.iter().any(admits_string),
        FieldType::Number
        | FieldType::Boolean
        | FieldType::Null
        | FieldType::Array { .. }
        | FieldType::Object { .. }
        | FieldType::Record { .. }
        | FieldType::Vector { .. } => false,
    }
}

/// Numbers match by value: the stored schema holds `1e17` as an integer, and a
/// client may send it either way.
fn literal_matches(expected: &serde_json::Value, value: &serde_json::Value) -> bool {
    match (expected, value) {
        (serde_json::Value::Number(a), serde_json::Value::Number(b)) => {
            par_rt_db_core::engine::cmp_numbers(a, b) == Some(std::cmp::Ordering::Equal)
        }
        _ => expected == value,
    }
}

/// Validate a single value against a type (recursive; used by validate_doc and patch).
pub fn validate_value(ty: &FieldType, value: &serde_json::Value) -> bool {
    match ty {
        FieldType::String => value.is_string(),
        FieldType::Number => value.is_number(),
        FieldType::Boolean => value.is_boolean(),
        FieldType::Null => value.is_null(),
        FieldType::Id { .. } => is_valid_id(value),
        FieldType::Literal { value: expected } => literal_matches(expected, value),
        FieldType::Optional { inner } => value.is_null() || validate_value(inner, value),
        FieldType::Union { variants } => variants
            .iter()
            .any(|variant| validate_value(variant, value)),
        FieldType::Array { element } => match value.as_array() {
            Some(items) => items.iter().all(|item| validate_value(element, item)),
            None => false,
        },
        FieldType::Object { fields } => match value.as_object() {
            Some(obj) => {
                if obj.keys().any(|key| !fields.contains_key(key)) {
                    return false;
                }
                fields
                    .iter()
                    .all(|(field_name, field_type)| match obj.get(field_name) {
                        Some(field_value) => validate_value(field_type, field_value),
                        None => matches!(field_type, FieldType::Optional { .. }),
                    })
            }
            None => false,
        },
        FieldType::Int64 => is_valid_int64(value),
        FieldType::Bytes => is_valid_base64(value),
        FieldType::Any => true,
        FieldType::Record { value: value_ty } => match value.as_object() {
            Some(obj) => obj.values().all(|v| validate_value(value_ty, v)),
            None => false,
        },
        FieldType::Vector { dimensions } => match value.as_array() {
            Some(items) => {
                items.len() == *dimensions as usize
                    && items.iter().all(|el| {
                        el.as_f64()
                            .is_some_and(|n| n.is_finite() && n.abs() <= f32::MAX as f64)
                    })
            }
            None => false,
        },
    }
}

/// Returns the relative path of the first string value or object key inside
/// `value` that contains a NUL (U+0000), or `None` when the tree is clean.
/// Path segments join with `.` from the scanned root; the root caller adds
/// the field name. Postgres text and jsonb cannot store U+0000, so a doc
/// Postgres would reject must fail validation before it reaches a bind
/// (adversarial round 1 RT-012).
pub(crate) fn find_nul_path(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => s.contains('\0').then(String::new),
        serde_json::Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(i, item)| find_nul_path(item).map(|rest| format!("[{i}]{rest}"))),
        serde_json::Value::Object(obj) => {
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

/// Full-document validation: every schema field present-and-valid (Optional may be absent),
/// no unknown fields, no "_"-prefixed fields. Errors are SchemaViolation naming the field path.
/// Constraints are checked per PRESENT field (null skips — see
/// `check_constraints_for_field`), so insert/replace/upsert/snapshot-import
/// (the full-doc paths) and the patch paths' merged-doc re-validation all
/// enforce them through this one seam.
pub fn validate_doc(
    table: &TableDef,
    doc: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), RtDbError> {
    for key in doc.keys() {
        if key.contains('\0') {
            return Err(RtDbError::schema(format!(
                "field '{key}' contains NUL (U+0000), which Postgres text/jsonb cannot store"
            )));
        }
        if key.starts_with('_') {
            return Err(RtDbError::schema(format!("field '{key}' is reserved")));
        }
        if !table.fields.contains_key(key) {
            return Err(RtDbError::schema(format!("unknown field '{key}'")));
        }
    }

    for (field_name, field_type) in &table.fields {
        match doc.get(field_name) {
            Some(value) => {
                if !validate_value(field_type, value) {
                    return Err(RtDbError::schema(format!(
                        "field '{field_name}' has an invalid value"
                    )));
                }
                if let Some(path) = find_nul_path(value) {
                    let full = if path.is_empty() {
                        field_name.clone()
                    } else {
                        format!("{field_name}.{path}")
                    };
                    return Err(RtDbError::schema(format!(
                        "field '{full}' contains NUL (U+0000), which Postgres text/jsonb cannot store"
                    )));
                }
                check_constraints_for_field(table, field_name, value)?;
            }
            None => {
                if !matches!(field_type, FieldType::Optional { .. }) {
                    return Err(RtDbError::schema(format!(
                        "field '{field_name}' is required"
                    )));
                }
            }
        }
    }

    Ok(())
}

/// Unwraps `Optional` layers to the base type (constraints apply to the
/// non-null values of an optional field; null itself never violates).
pub(crate) fn strip_optional(mut ty: &FieldType) -> &FieldType {
    while let FieldType::Optional { inner } = ty {
        ty = inner;
    }
    ty
}

/// Push-time validation of ONE constraints entry against its field's type:
/// the base type (after `Optional` unwrapping) must be `number`/`int64` for
/// `min`/`max`, `string` for `minLength`/`maxLength`/`pattern`; a misapplied
/// constraint is a `SCHEMA_VIOLATION` naming the field. `pattern` must
/// compile under the `regex` crate (unanchored-search semantics) — an
/// invalid regex is a push error naming the field. Also enforces
/// `min <= max` and `minLength <= maxLength` when both ends are declared.
pub fn validate_constraints_entry(
    field_name: &str,
    field_type: &FieldType,
    fc: &FieldConstraints,
) -> Result<(), RtDbError> {
    let base = strip_optional(field_type);
    let bounds_ok = matches!(base, FieldType::Number | FieldType::Int64);
    for (label, bound) in [("min", fc.min.as_ref()), ("max", fc.max.as_ref())] {
        let Some(bound) = bound else { continue };
        if !bounds_ok {
            return Err(RtDbError::schema(format!(
                "constraints on field '{field_name}': '{label}' is legal only on number/int64 fields"
            )));
        }
        if matches!(base, FieldType::Int64) {
            // RT-031: the bound must be an exact i64. `is_f64()` alone let
            // u64-range literals (e.g. 2^63) through — serde stores them as
            // u64 — and the runtime bound closure then saturated via
            // `unwrap_or(i64::MAX)`, silently clamping every row to the
            // opposite extreme. A negative out-of-i64 bound arrives as f64
            // and got the misleading "must be an integer" message; name the
            // range instead.
            let in_range = bound.as_i64().is_some();
            if !in_range {
                return Err(RtDbError::schema(format!(
                    "constraints on field '{field_name}': '{label}' bound must be an integer within the int64 range"
                )));
            }
        }
    }
    let string_ok = matches!(base, FieldType::String);
    for (label, present) in [
        ("minLength", fc.min_length.is_some()),
        ("maxLength", fc.max_length.is_some()),
        ("pattern", fc.pattern.is_some()),
    ] {
        if present && !string_ok {
            return Err(RtDbError::schema(format!(
                "constraints on field '{field_name}': '{label}' is legal only on string fields"
            )));
        }
    }
    if let (Some(lo), Some(hi)) = (&fc.min, &fc.max) {
        let lo = lo.as_f64().unwrap_or(f64::NEG_INFINITY);
        let hi = hi.as_f64().unwrap_or(f64::INFINITY);
        if lo > hi {
            return Err(RtDbError::schema(format!(
                "constraints on field '{field_name}': 'min' exceeds 'max'"
            )));
        }
    }
    if let (Some(lo), Some(hi)) = (fc.min_length, fc.max_length)
        && lo > hi
    {
        return Err(RtDbError::schema(format!(
            "constraints on field '{field_name}': 'minLength' exceeds 'maxLength'"
        )));
    }
    if let Some(pattern) = &fc.pattern
        && let Err(err) = compiled_pattern(pattern)
    {
        return Err(RtDbError::schema(format!(
            "constraints on field '{field_name}': invalid pattern: {err}"
        )));
    }
    Ok(())
}

/// Write-path constraint check for one present field value. Null never
/// violates; a missing `constraints` entry is a no-op. `min`/`max` compare
/// inclusively (`v >= min && v <= max`) — f64 compare on `number`, exact i64
/// compare on `int64` (the decimal-string wire form parses to i64; integer
/// bounds are guaranteed by push validation). `minLength`/`maxLength` count
/// Unicode scalar values; `pattern` is an unanchored `regex` search.
/// Violations are `SCHEMA_VIOLATION` naming the field and constraint.
pub fn check_constraints_for_field(
    table: &TableDef,
    field_name: &str,
    value: &serde_json::Value,
) -> Result<(), RtDbError> {
    let Some(fc) = table.constraints.get(field_name) else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let field_type = table.fields.get(field_name);
    let base = field_type.map(strip_optional);
    let violate = |label: &str| {
        RtDbError::schema(format!(
            "field '{field_name}' violates its '{label}' constraint"
        ))
    };
    match base {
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
            let v = value.as_str().and_then(|s| s.parse::<i64>().ok());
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
                let ok = compiled_pattern(pattern).is_ok_and(|re| re.is_match(s));
                if !ok {
                    return Err(violate("pattern"));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Distinct `pattern` texts whose compiled form is kept.
const PATTERN_CACHE_CAP: usize = 256;

static PATTERN_CACHE: LazyLock<Mutex<HashMap<String, Arc<Regex>>>> = LazyLock::new(Mutex::default);

#[cfg(test)]
thread_local! {
    static PATTERN_COMPILES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The compiled form of a `pattern` constraint. Compiling takes milliseconds
/// and every written value is checked inside the committer turn, so results are
/// shared process-wide. Compiles outside the lock; a failed compile is not
/// kept. Shared through `Arc` because a cloned `Regex` starts with an empty
/// search cache.
fn compiled_pattern(pattern: &str) -> Result<Arc<Regex>, regex::Error> {
    let cache = || PATTERN_CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(re) = cache().get(pattern) {
        return Ok(Arc::clone(re));
    }
    #[cfg(test)]
    PATTERN_COMPILES.set(PATTERN_COMPILES.get() + 1);
    let re = Arc::new(Regex::new(pattern)?);
    let mut entries = cache();
    if entries.len() >= PATTERN_CACHE_CAP
        && let Some(evicted) = entries.keys().next().cloned()
    {
        entries.remove(&evicted);
    }
    entries.insert(pattern.to_string(), Arc::clone(&re));
    Ok(re)
}

#[cfg(test)]
mod tests {
    use super::*;

    // One test, because the cache is process-wide and `cargo test` runs tests as
    // threads: filling it evicts arbitrary entries, so the count comes first.
    #[test]
    fn a_pattern_compiles_once_and_the_cache_stays_bounded() {
        let table: TableDef = serde_json::from_value(serde_json::json!({
            "fields": {"k": {"type": "string"}},
            "constraints": {"k": {"pattern": "^cached-[0-9]+$"}}
        }))
        .expect("table");
        let before = PATTERN_COMPILES.get();
        for _ in 0..3 {
            check_constraints_for_field(&table, "k", &serde_json::json!("cached-1"))
                .expect("matches");
        }
        check_constraints_for_field(&table, "k", &serde_json::json!("other"))
            .expect_err("unmatched");
        assert_eq!(PATTERN_COMPILES.get() - before, 1);

        for i in 0..PATTERN_CACHE_CAP + 20 {
            let re = compiled_pattern(&format!("^bounded-{i}$")).expect("compiles");
            assert!(re.is_match(&format!("bounded-{i}")));
        }
        let len = PATTERN_CACHE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        assert!(len <= PATTERN_CACHE_CAP, "{len} entries");
    }
}
