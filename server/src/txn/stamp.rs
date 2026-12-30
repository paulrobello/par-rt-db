//! Write-path document stamping: owner, authorize, TTL default, updatedAt, auto-increment, declared defaults, and computed fields (ARC-008 split; pure move from the former single-file `txn.rs`).

use sqlx::PgConnection;

use crate::auth::PrincipalCtx;
use crate::ddl::pg_sequence;
use crate::dsl::{FilterExpr, filter_matches};
use crate::error::RtDbError;
use crate::schema::{FieldType, TableDef};
use crate::value_expr::eval_value_expr;

// ARC-202: the wire types this module used to define live in `dsl.rs` now;
// re-exported so every `crate::txn::` path (and the integration tests'
// `rtdb_server::txn::` paths) keep resolving unchanged.
/// Forces `doc[owner_field] = owner` for owner-gated tables when the caller is
/// a user, overwriting any client-supplied value. Bypass callers and
/// non-owner tables leave `doc` unchanged. For new documents only: an update
/// keeps the stored owner (see [`strip_owner`]).
pub(crate) fn stamp_owner(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    owner: Option<&str>,
) -> serde_json::Map<String, serde_json::Value> {
    if let (Some(field), Some(uid)) = (&table_def.owner_field, owner) {
        doc.insert(field.clone(), serde_json::Value::String(uid.to_string()));
    }
    doc
}

/// Drops a user caller's `owner_field` from the fields of a partial update, so
/// the stored owner survives an edit by a collaborator and a client-supplied
/// value cannot transfer the row. Bypass callers and non-owner tables are
/// unchanged.
pub(crate) fn strip_owner(
    table_def: &TableDef,
    mut fields: serde_json::Map<String, serde_json::Value>,
    owner: Option<&str>,
) -> serde_json::Map<String, serde_json::Value> {
    if let (Some(field), Some(_)) = (&table_def.owner_field, owner) {
        fields.remove(field);
    }
    fields
}

/// PA-008 owner-scope stamping for NEW documents: when the caller is an
/// owner-scoped machine token and the table declares an `ownerField`, a doc
/// that omits the field is stamped with the token's owner; a doc that names a
/// different owner is `Forbidden` (a scoped caller may not create rows under
/// someone else's name). The token's scope, not the payload, is the authority
/// — the same model as `stamp_owner`. Non-scoped callers pass through
/// unchanged; a scoped caller on an ownerField-less table is refused (the
/// table gate `authorize_owner_scope_table` normally refuses the whole op
/// earlier, this is the write-path backstop).
pub(crate) fn stamp_owner_scope(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> Result<serde_json::Map<String, serde_json::Value>, RtDbError> {
    if let Some(scope) = &ctx.owner_scope {
        let Some(field) = &table_def.owner_field else {
            return Err(RtDbError::forbidden(
                "token is owner-scoped but the table declares no ownerField",
            ));
        };
        match doc.get(field) {
            None | Some(serde_json::Value::Null) => {
                doc.insert(field.clone(), serde_json::Value::String(scope.clone()));
            }
            Some(serde_json::Value::String(s)) if s == scope => {}
            Some(_) => {
                return Err(RtDbError::forbidden(
                    "write names a different owner than the token's owner scope",
                ));
            }
        }
    }
    Ok(doc)
}

/// PA-008: drops an owner-scoped token's `ownerField` from the fields of a
/// partial update, so a scoped caller cannot transfer a row to another owner
/// (the stored owner survives — the same authority model as `strip_owner`).
pub(crate) fn strip_owner_scope(
    table_def: &TableDef,
    mut fields: serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> serde_json::Map<String, serde_json::Value> {
    if let (Some(field), Some(_)) = (&table_def.owner_field, &ctx.owner_scope) {
        fields.remove(field);
    }
    fields
}

/// PA-008 post-write verification on every scope-visible write path: the final
/// doc must carry the caller's owner scope at `ownerField`. Runs inside the
/// serialized txn so a `Forbidden` rolls the whole txn back atomically — the
/// same discipline as `verify_authorize_doc`. No-op for non-scoped callers.
pub(crate) fn verify_owner_scope_doc(
    table_def: &TableDef,
    doc: &serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> Result<(), RtDbError> {
    if let (Some(scope), Some(field)) = (&ctx.owner_scope, &table_def.owner_field) {
        let ok = matches!(
            doc.get(field),
            Some(serde_json::Value::String(s)) if s == scope
        );
        if !ok {
            return Err(RtDbError::forbidden(
                "write names a different owner than the token's owner scope",
            ));
        }
    }
    Ok(())
}

/// The `$user` half of the stampable-field collector — see
/// [`marker_eq_fields`]. Empty when `expr` has no stampable `$user` leaf, in
/// which case that half of `stamp_authorize` is a no-op.
fn user_eq_fields(expr: &FilterExpr) -> Vec<String> {
    marker_eq_fields(expr, "$user")
}

/// The `$email` twin of [`user_eq_fields`]: the `field` of every
/// `Eq { field, value: {"$email": true} }` leaf reachable through `And`/`Or`.
fn email_eq_fields(expr: &FilterExpr) -> Vec<String> {
    marker_eq_fields(expr, "$email")
}

/// Shared walker behind [`user_eq_fields`] and [`email_eq_fields`]: collects the
/// `field` of every `Eq { field, value: {<key>: true} }` leaf reachable through
/// `And`/`Or`. `Not` is intentionally NOT descended: a negated equality
/// (`Not(Eq{owner,$user})`) is a prohibition, not a stampable ownership, and
/// stamping it would invert the predicate's meaning. `Contains`, `Exists`,
/// `In`, the comparison operators, `Neq`, and any non-marker `Eq` value
/// contribute nothing — only an exact `Eq{field,<key>: true}` asserts "this
/// field IS the caller" and is therefore stampable. De-dups preserving first
/// occurrence.
fn marker_eq_fields(expr: &FilterExpr, key: &str) -> Vec<String> {
    /// `true` only for the exact principal marker `{"<key>": true}` — the sole
    /// value form that makes an `Eq` leaf stampable. Mirrors `resolve_value`'s
    /// marker tests in `dsl.rs` so the two paths agree on what `$user`/`$email`
    /// resolve to.
    fn is_marker(v: &serde_json::Value, key: &str) -> bool {
        if let serde_json::Value::Object(map) = v
            && map.len() == 1
        {
            return map.get(key).and_then(|x| x.as_bool()) == Some(true);
        }
        false
    }
    fn walk(expr: &FilterExpr, key: &str, out: &mut Vec<String>) {
        match expr {
            FilterExpr::Eq { field, value } if is_marker(value, key) => {
                if !out.iter().any(|f| f == field) {
                    out.push(field.clone());
                }
            }
            FilterExpr::And { exprs } | FilterExpr::Or { exprs } => {
                for e in exprs {
                    walk(e, key, out);
                }
            }
            // `Not` is NOT descended — see the doc comment. Every other leaf
            // variant is non-stampable by construction.
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(expr, key, &mut out);
    out
}

/// For each `Eq { field, value: {"$user": true} }` leaf reachable through
/// `And`/`Or` in `table.authorize` (other than `owner_field`, which
/// `stamp_owner` owns), force `doc[field] = ctx.user_id`; same for
/// `{"$email": true}` leaves with `ctx.email`. Both overwrite any client value
/// — unforgeable, exactly like `stamp_owner` (the caller's identity, not
/// their claim). `Not`, `Contains`, `Exists`, and non-marker leaves are not
/// stampable; a table without `authorize` is a no-op, as is a caller without
/// the identity a marker needs (`user_id = None` bypasses; an `email`-less
/// caller's `$email` fields stamp nothing and the predicate fail-closes in
/// `verify_authorize_doc`). For new documents only: an update keeps the
/// stored values (see [`strip_authorize`]). Call AFTER `stamp_owner`; then
/// call `verify_authorize_doc` to reject predicates the stamp could not
/// satisfy (no stampable leaf, or an unsatisfied `And`/literal branch).
pub(crate) fn stamp_authorize(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> serde_json::Map<String, serde_json::Value> {
    if let (Some(expr), Some(uid)) = (&table_def.authorize, &ctx.user_id) {
        for field in user_eq_fields(expr) {
            // The owner field is `stamp_owner`'s alone: stamping it here would
            // hand a collaborator the row on every edit (RT-265).
            if table_def.owner_field.as_deref() == Some(field.as_str()) {
                continue;
            }
            doc.insert(field, serde_json::Value::String(uid.clone()));
        }
    }
    if let (Some(expr), Some(email)) = (&table_def.authorize, &ctx.email) {
        for field in email_eq_fields(expr) {
            if table_def.owner_field.as_deref() == Some(field.as_str()) {
                continue;
            }
            doc.insert(field, serde_json::Value::String(email.clone()));
        }
    }
    doc
}

/// The `authorize` twin of [`strip_owner`]: drops a user caller's `$user`-equality
/// fields from the fields of a partial update, so the stored values survive.
/// A caller admitted by another arm of an `Or` must not take the row by writing
/// it, and an unset field stays unset. Bypass callers and tables without
/// `authorize` are unchanged.
pub(crate) fn strip_authorize(
    table_def: &TableDef,
    mut fields: serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> serde_json::Map<String, serde_json::Value> {
    if let (Some(expr), Some(_)) = (&table_def.authorize, &ctx.user_id) {
        for field in user_eq_fields(expr)
            .into_iter()
            .chain(email_eq_fields(expr))
        {
            fields.remove(&field);
        }
    }
    fields
}

/// Replace's twin of [`strip_authorize`]: a replace writes a whole document, so
/// each `$user`-equality field takes its `stored` value, or stays absent when
/// the stored document has none. `owner_field` is the caller's to carry.
pub(crate) fn keep_authorize(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    stored: &serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> serde_json::Map<String, serde_json::Value> {
    if let (Some(expr), Some(_)) = (&table_def.authorize, &ctx.user_id) {
        for field in user_eq_fields(expr)
            .into_iter()
            .chain(email_eq_fields(expr))
        {
            if table_def.owner_field.as_deref() == Some(field.as_str()) {
                continue;
            }
            match stored.get(&field) {
                Some(value) => doc.insert(field, value.clone()),
                None => doc.remove(&field),
            };
        }
    }
    doc
}

/// Post-write verification for every write path on an `authorize`-gated table:
/// a user caller must leave the doc satisfying the predicate. The insert stamp
/// satisfies every `Eq{field,$user}` leaf, but a predicate with no stampable
/// leaf (e.g. `Eq{visibility,"public"}` or `Contains{editors,$user}`) stamps
/// nothing — the client must satisfy it from supplied values, else `Forbidden`.
/// Updates stamp nothing (see [`strip_authorize`]), so this also rejects an
/// update that would leave the caller outside the rule (e.g. making another
/// user's public row private). Bypass callers (`user_id = None`) and tables
/// without `authorize` are no-ops. Runs inside the serialized txn so a
/// `Forbidden` rolls back the whole transaction (same atomicity guarantee as
/// the patch/replace/delete pre-check).
pub(crate) fn verify_authorize_doc(
    table_def: &TableDef,
    doc: &serde_json::Map<String, serde_json::Value>,
    ctx: &PrincipalCtx,
) -> Result<(), RtDbError> {
    if let Some(authorize) = &table_def.authorize
        && ctx.user_id.is_some()
        && !filter_matches(
            &serde_json::Value::Object(doc.clone()),
            authorize,
            ctx,
            table_def,
        )
    {
        return Err(RtDbError::forbidden(
            "write conflicts with the table's authorize predicate",
        ));
    }
    Ok(())
}

/// Stamps the TTL field at insert time when the table declares a
/// `default_duration_ms` and the document omits the field. Both insert paths
/// stamp — the `Insert` step and upsert's insert branch (a doc born via
/// upsert is born at insert time; the engines' shared insert paths agree).
/// After this, the TTL field is ordinary (patch/replace manipulate it
/// normally). See `docs/superpowers/specs/2026-08-01-document-ttl-design.md`.
pub(crate) fn stamp_ttl_default(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    now: i64,
) -> serde_json::Map<String, serde_json::Value> {
    if let Some(ttl) = &table_def.ttl
        && let Some(duration) = ttl.default_duration_ms
        && !doc.contains_key(&ttl.field)
    {
        let expires_at = now.saturating_add(duration);
        let value = match table_def.fields.get(&ttl.field) {
            Some(FieldType::Int64) => serde_json::Value::String(expires_at.to_string()),
            Some(FieldType::Optional { inner }) if matches!(**inner, FieldType::Int64) => {
                serde_json::Value::String(expires_at.to_string())
            }
            _ => serde_json::Value::from(expires_at),
        };
        doc.insert(ttl.field.clone(), value);
    }
    doc
}

/// Stamps the table's `updatedAtField` (FM-36) with the current epoch-ms,
/// overwriting any client-supplied value — the same authority model as
/// `stamp_owner`. Runs on every version-bumping write path: insert, patch,
/// replace, upsert (both branches), patchByQuery, and cascade setNull. The
/// value matches the field's wire convention (`validate_value` /
/// `scalar_bind`): a JSON number on `number`, a decimal string on `int64`.
/// Snapshot replay (`insert_snapshot_row`) is not a step path and preserves
/// the stored value verbatim — import never re-stamps.
pub(crate) fn stamp_updated_at(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    now: i64,
) -> serde_json::Map<String, serde_json::Value> {
    if let Some(field) = &table_def.updated_at_field {
        let value = match table_def.fields.get(field) {
            Some(FieldType::Int64) => serde_json::Value::String(now.to_string()),
            _ => serde_json::Value::from(now),
        };
        doc.insert(field.clone(), value);
    }
    doc
}

/// Stamps the table's `autoIncrementField` with the next value of the table's
/// Postgres sequence, overwriting any client-supplied value — the same
/// authority model as `stamp_updated_at`. Runs on the two insert paths only
/// (`Insert` and upsert's insert branch); after insert the field is
/// immutable (`apply_patch` / `do_replace` reject changes). The value is a
/// decimal string, matching the int64 wire convention (`validate_value` /
/// `scalar_bind`). `nextval` is non-transactional: a rolled-back txn still
/// consumes its number, so sequences are monotonic but not gap-free.
/// Snapshot replay (`insert_snapshot_row`) is not a step path and preserves
/// the stored value verbatim — import never re-stamps.
pub(crate) async fn stamp_auto_increment(
    conn: &mut PgConnection,
    pg_schema_name: &str,
    table_def: &TableDef,
    table_name: &str,
    mut doc: serde_json::Map<String, serde_json::Value>,
) -> Result<serde_json::Map<String, serde_json::Value>, RtDbError> {
    if let Some(field) = &table_def.auto_increment_field {
        let seq_ident = pg_sequence(table_name);
        // `nextval` takes the sequence name as a regclass — a string literal
        // of the double-quoted ident (a bare quoted identifier would be read
        // as a table reference).
        let next: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT nextval('\"{pg_schema_name}\".\"{seq_ident}\"'::regclass)"
        )))
        .fetch_one(&mut *conn)
        .await?;
        doc.insert(field.clone(), serde_json::Value::String(next.to_string()));
    }
    Ok(doc)
}

/// Applies the table's push-time-validated `defaults` (FM-32) to a NEW
/// document: every key the doc omits is stamped from the schema. Runs after
/// `stamp_ttl_default` (a ttl default on the same field wins) and before the
/// owner/authorize stamps (server-stamped principal values win). Callers are
/// exactly the new-document paths — insert, replace, upsert-insert; `patch`
/// (and upsert-update / patchByQuery) never re-apply, so clearing an optional
/// field stays cleared.
pub(crate) fn apply_defaults(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
) -> serde_json::Map<String, serde_json::Value> {
    for (field, value) in &table_def.defaults {
        if !doc.contains_key(field) {
            doc.insert(field.clone(), value.clone());
        }
    }
    doc
}

/// Stamps the table's computed fields (ENH-028): every `computed` entry is
/// re-evaluated against the final doc and stored — a null result REMOVES the
/// key (an unset optional field is an absent key, `strip_unset_optionals`'
/// shape convention) and a non-null result overwrites whatever is there (the
/// ownerField authority model: client-supplied values never survive). An
/// evaluation error fails the whole write as `bad_request`, naming the field.
/// Runs last in the stamp chain — after ttl default, updatedAt, defaults,
/// owner/authorize, and autoIncrement, so expressions see final inputs
/// (including a freshly stamped updatedAt) — and before `validate_doc` at
/// every site: `apply_patch` (patch, upsert's update branch, patchByQuery,
/// and cascade setNull via `do_patch`), `do_insert` (insert + upsert's insert
/// branch), and `do_replace`. `handle_merge_users` (committer.rs) bypasses
/// the `do_*` functions and calls this directly on the rewritten doc, so a
/// computed expr over a principal-bearing field sees the rewritten uid. A
/// `Case` predicate would need a principal, but push validation rejects
/// principal markers inside computed expressions, so the bypass ctx is
/// semantically irrelevant. Snapshot replay (`insert_snapshot_row`) is not a
/// step path and preserves stored values verbatim — import never re-stamps.
pub(crate) fn stamp_computed(
    table_def: &TableDef,
    mut doc: serde_json::Map<String, serde_json::Value>,
    now: i64,
) -> Result<serde_json::Map<String, serde_json::Value>, RtDbError> {
    for (name, expr) in &table_def.computed {
        let value =
            eval_value_expr(expr, &doc, now, &PrincipalCtx::bypass(), table_def).map_err(|e| {
                RtDbError::bad_request(format!("computed field '{name}': {}", e.message))
            })?;
        if value.is_null() {
            doc.remove(name);
        } else {
            let stored = match table_def.fields.get(name) {
                Some(ty) => normalize_computed_value(ty, value),
                None => value,
            };
            doc.insert(name.clone(), stored);
        }
    }
    Ok(doc)
}

/// Normalizes a computed result to its field's wire form before it is stored:
/// the value interpreter yields JSON numbers, but an `Int64`-declared field
/// stores the canonical decimal STRING (`schema::is_valid_int64`), and
/// `validate_doc` runs immediately after stamping — so a `Cast::ToInt64`
/// (or integral arithmetic) result would otherwise fail every write. Only
/// fields DECLARED `Int64` (through `Optional`) are rewritten; `Number`
/// fields keep their numeric value (RT-164).
fn normalize_computed_value(ty: &FieldType, value: serde_json::Value) -> serde_json::Value {
    if !value.is_i64() {
        return value;
    }
    let mut base = ty;
    while let FieldType::Optional { inner } = base {
        base = inner;
    }
    if let (FieldType::Int64, Some(i)) = (base, value.as_i64()) {
        serde_json::Value::String(i.to_string())
    } else {
        value
    }
}

#[cfg(test)]
mod computed_normalization_tests {
    #[test]
    fn ttl_default_follows_the_field_type_and_saturates() {
        let table = |ty: serde_json::Value| -> crate::schema::TableDef {
            serde_json::from_value(serde_json::json!({
                "fields": {"at": ty}, "indexes": [],
                "ttl": {"field": "at", "defaultDurationMs": 10}
            }))
            .expect("table")
        };
        let stamped = |ty: serde_json::Value, now: i64| {
            super::stamp_ttl_default(&table(ty), serde_json::Map::new(), now)["at"].clone()
        };
        let int64 = serde_json::json!({"type":"int64"});
        let optional = serde_json::json!({"type":"optional","inner":{"type":"int64"}});
        let number = serde_json::json!({"type":"number"});
        assert_eq!(stamped(int64.clone(), 5), serde_json::json!("15"));
        assert_eq!(stamped(optional, 5), serde_json::json!("15"));
        assert_eq!(stamped(number, 5), serde_json::json!(15));
        assert_eq!(
            stamped(int64, i64::MAX),
            serde_json::json!(i64::MAX.to_string())
        );
    }

    use super::*;

    /// RT-164: an integral interpreter result stores the canonical decimal
    /// string on an Int64-declared field (through Optional); Number-declared
    /// fields and non-integral values pass through untouched.
    #[test]
    fn computed_int64_results_store_decimal_strings() {
        let int64 = FieldType::Int64;
        let optional_int64 = FieldType::optional(FieldType::Int64);
        let number = FieldType::Number;
        for ty in [&int64, &optional_int64] {
            assert_eq!(
                normalize_computed_value(ty, serde_json::json!(42)),
                serde_json::json!("42")
            );
        }
        assert_eq!(
            normalize_computed_value(&number, serde_json::json!(42)),
            serde_json::json!(42)
        );
        assert_eq!(
            normalize_computed_value(&int64, serde_json::json!(4.5)),
            serde_json::json!(4.5)
        );
        assert_eq!(
            normalize_computed_value(&int64, serde_json::json!("42")),
            serde_json::json!("42")
        );
    }
}
