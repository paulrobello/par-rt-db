//! App-level onDelete cascade machinery: CascadeCaller, on_delete_ref, has_on_delete_children, visible_child_ids, delete_row_cascade (ARC-008 split; pure move from the former single-file `txn.rs`).

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;

use sqlx::PgConnection;

use crate::auth::PrincipalCtx;
use crate::db::now_ms;
use crate::ddl::{pg_col, pg_table};
use crate::error::RtDbError;
use crate::schema::{FieldType, OnDeleteAction, SchemaDef, SchemaDefExt, TableDef};
use crate::txn::{
    MAX_CASCADE_ROWS, OpKind, WriteSet, do_patch, do_soft_delete, doc_visible_to, row_visible_to,
    stamp_updated_at,
};

// ARC-202: the wire types this module used to define live in `dsl.rs` now;
// re-exported so every `crate::txn::` path (and the integration tests'
// `rtdb_server::txn::` paths) keep resolving unchanged.
/// The `onDelete` action `ty` declares when it references `parent_table`, or
/// `None` when the type is not an `id`/`optional<id>` pointing at it (or
/// declares no action). Push validation guarantees an `onDelete`-bearing `Id`
/// appears only at the top level or directly under one `Optional`, so this
/// two-shape walk is exhaustive.
fn on_delete_ref(ty: &FieldType, parent_table: &str) -> Option<OnDeleteAction> {
    match ty {
        FieldType::Id {
            table,
            on_delete: Some(action),
        } if table == parent_table => Some(*action),
        FieldType::Optional { inner } => on_delete_ref(inner, parent_table),
        _ => None,
    }
}

/// Whether ANY table in `schema` declares an `onDelete` field referencing
/// `parent` — i.e. deleting a `parent` row has app-level FK consequences the
/// caller must honor (the TTL reaper's bulk-vs-cascade branch: a plain bulk
/// DELETE is safe only when this returns `false`).
pub(crate) fn has_on_delete_children(schema: &SchemaDef, parent: &str) -> bool {
    schema.tables.values().any(|td| {
        td.fields
            .values()
            .any(|ty| on_delete_ref(ty, parent).is_some())
    })
}

/// The first table accepted by `is_ruled` whose rows deleting a `parent` row
/// could delete or null out, following `cascade` children transitively.
/// `restrict` changes nothing, and a soft delete never cascades.
pub(crate) fn on_delete_reaches<'a>(
    schema: &'a SchemaDef,
    parent: &str,
    is_ruled: impl Fn(&str) -> bool,
) -> Option<&'a str> {
    let mut seen = HashSet::new();
    let mut pending = vec![parent];
    while let Some(table) = pending.pop() {
        if !seen.insert(table) || schema.tables.get(table).is_none_or(|td| td.soft_delete) {
            continue;
        }
        for (child, child_def) in &schema.tables {
            for action in child_def
                .fields
                .values()
                .filter_map(|ty| on_delete_ref(ty, table))
            {
                if action == OnDeleteAction::Restrict {
                    continue;
                }
                if is_ruled(child) {
                    return Some(child);
                }
                if action == OnDeleteAction::Cascade {
                    pending.push(child);
                }
            }
        }
    }
    None
}

/// Who the initiating delete acts for, and therefore which children the
/// `onDelete` walk may touch (RT-150/RT-151). The rule: a delete can be
/// *blocked* by a child its caller cannot see (`restrict` stays a
/// schema-deterministic probe across owners — RT-150 keeps it so), but it can
/// never *destroy or modify* one — `cascade`/`setNull` skip children that fail
/// the caller's per-row gates, leaving them as ordinary dangling references,
/// a state the read path already renders as null (lookups) and a direct write
/// never reaches (IMP-008).
#[derive(Clone, Copy)]
pub(crate) enum CascadeCaller<'a> {
    /// System-initiated (admin purge arm, TTL reaper): the documented
    /// per-row bypass — cascade crosses owners exactly as before (the same
    /// bypass FEATURE_MATRIX row 23 documents for TTL deletes).
    System,
    /// The background bulk-delete chunk arm carries only the submitting
    /// principal's user id (`Some` = user, `None` = machine token), not a
    /// full `PrincipalCtx`, so it composes the `ownerField`/
    /// `collaboratorsField` gate only (no `authorize` predicate, no host
    /// policy).
    Owner(Option<&'a str>),
    /// An interactive txn step: the full per-row gate via `doc_visible_to`
    /// (ownerField/collaboratorsField/`authorize` + host policy). A machine
    /// or admin principal (`user_id: None`) bypasses per-row rules — the
    /// documented row-20 bypass.
    Principal(&'a PrincipalCtx),
}

impl CascadeCaller<'_> {
    /// Whether the child docs must be fetched alongside their ids: only a
    /// caller that composes per-row gates evaluates them.
    fn needs_docs(&self) -> bool {
        !matches!(self, CascadeCaller::System | CascadeCaller::Owner(None))
    }

    /// Whether `doc` of `child_table` is visible to this caller. Only called
    /// when [`Self::needs_docs`] is true, so the `Value::Null` placeholder
    /// fetched for system callers is never evaluated.
    fn child_visible(&self, doc: &serde_json::Value, table_def: &TableDef, table: &str) -> bool {
        match self {
            CascadeCaller::System => true,
            CascadeCaller::Owner(None) => true,
            CascadeCaller::Owner(Some(uid)) => {
                if table_def.owner_field.is_none() && table_def.collaborators_field.is_none() {
                    true
                } else {
                    row_visible_to(
                        doc,
                        table_def.owner_field.as_deref(),
                        table_def.collaborators_field.as_deref(),
                        uid,
                    )
                }
            }
            CascadeCaller::Principal(ctx) => doc_visible_to(doc, table_def, ctx, table),
        }
    }
}

/// Live (non-soft-deleted) children of `parent_id` in `child_table` under
/// `field_name`, each as `(id, doc)` — the doc feeds [`CascadeCaller::
/// child_visible`]. Soft-deleted children are invisible to every `onDelete`
/// action (FM-33). `limit_one` fetches a single hit (the `restrict`
/// existence probe); otherwise the fetch is capped at the cascade row budget
/// plus one, which bounds memory on a pathological fan-out without ever
/// dropping a row that could still be processed within budget (processing
/// past the budget conflicts first). Callers that cannot compose per-row
/// gates (`needs_docs() == false`) fetch ids only, keeping the system
/// paths' cost identical to the pre-RT-150 query.
#[allow(clippy::too_many_arguments)]
async fn visible_child_ids(
    conn: &mut PgConnection,
    pg_schema_name: &str,
    child_table_def: &TableDef,
    child_table_name: &str,
    field_name: &str,
    parent_id: &str,
    caller: &CascadeCaller<'_>,
    limit_one: bool,
) -> Result<Vec<(String, serde_json::Value)>, RtDbError> {
    let table_ident = pg_table(child_table_name);
    let col = pg_col(field_name);
    let mut sql = if caller.needs_docs() {
        format!(
            "SELECT \"id\", \"doc\" FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE \"{col}\" = $1"
        )
    } else {
        format!("SELECT \"id\" FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE \"{col}\" = $1")
    };
    if child_table_def.soft_delete {
        sql.push_str(" AND \"deleted_at\" IS NULL");
    }
    if limit_one {
        sql.push_str(" LIMIT 1");
    } else {
        sql.push_str(&format!(" LIMIT {}", MAX_CASCADE_ROWS + 1));
    }
    let rows: Vec<(String, serde_json::Value)> = if caller.needs_docs() {
        sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(parent_id)
            .fetch_all(&mut *conn)
            .await?
    } else {
        sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(sql))
            .bind(parent_id)
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .map(|(id,)| (id, serde_json::Value::Null))
            .collect()
    };
    Ok(rows)
}

/// Shared, borrow-only threading for one cascade batch (QA-005): the open
/// sqlx transaction, the physical schema name, the pushed schema (the FK
/// walk), the accumulating write set, the cycle/batch guard, and the reaper
/// override travel together from every initiating caller (the `Delete` /
/// `DeleteByQuery` steps, the purge arm, the TTL reaper) through the
/// recursion — the list `delete_row_cascade` used to re-declare at every
/// hop. Borrow-bundle precedent: `StepCtx` (`steps.rs`), `CommitterCtx`.
/// The per-initiating-row budget and the row identity stay parameters: the
/// purge and reaper loops reset `cascade_rows` per initiating row while
/// sharing one context, and `table_name`/`id` name the row being deleted.
pub(crate) struct CascadeCtx<'a> {
    pub(crate) conn: &'a mut PgConnection,
    pub(crate) pg_schema_name: &'a str,
    pub(crate) schema: &'a SchemaDef,
    pub(crate) write_set: &'a mut WriteSet,
    pub(crate) visited: &'a mut HashSet<(String, String)>,
    pub(crate) force_hard: bool,
    /// RT-150/RT-151: which principal the initiating delete acts for —
    /// drives child-visibility composition in every arm.
    pub(crate) caller: CascadeCaller<'a>,
}

/// Deletes row `id` of `table_name` expanding the app-level `onDelete` rules
/// (FM-33), entirely on the caller's open sqlx transaction (single-writer
/// invariant: never a second connection). NOT SQL-FK — the graph is declared
/// in the pushed schema and walked here, so it composes with per-db schema
/// pushes and needs no physical FK constraints.
///
/// Semantics (per the FM-33 spec):
/// - `softDelete` table (unless `force_hard`): the row is STAMPED, not
///   removed, and the recursion stops — nothing past a stamped row is touched.
///   Soft delete is never itself a cascade trigger.
/// - Children first, parent last, walking every schema table field declaring
///   an `onDelete` action referencing this table (deterministic BTreeMap
///   order): `restrict` conflicts on the first live child (naming
///   `table.field`, and the child id only when the caller can see it —
///   RT-150); `cascade` recurses per live child the caller can see (RT-151);
///   `setNull` patches `{field: null}` per live visible child (the key is
///   REMOVED from the doc body — `apply_patch`'s unset semantics — the typed
///   column goes NULL, and `version` bumps; a patch-shaped `DocOp`).
/// - `visited` guards cycles (self- and mutual-reference) and lets a
///   `DeleteByQuery` step skip rows an earlier row's cascade already removed.
/// - `cascade_rows` is the shared per-initiating-step budget
///   ([`MAX_CASCADE_ROWS`]): every stamped/deleted/nulled row plus each
///   initiator counts; over-budget is a `conflict`, so the txn rolls back
///   atomically.
/// - `force_hard` (reaper) physically removes rows even on `softDelete`
///   tables and propagates through the recursion.
// Boxed-return future: the recursion (a cascade child is itself deleted via
// `delete_row_cascade`) is illegal in a bare `async fn` (E0733) — the future's
// size is unbounded. `Box::pin` per level is the standard fix; depth is capped
// by MAX_CASCADE_ROWS, so the allocation chain is bounded by the same budget.
pub(crate) fn delete_row_cascade<'a>(
    ctx: &'a mut CascadeCtx<'_>,
    table_name: &'a str,
    id: &'a str,
    cascade_rows: &'a mut usize,
) -> Pin<Box<dyn Future<Output = Result<(), RtDbError>> + Send + 'a>> {
    Box::pin(async move {
        let pg_schema_name = ctx.pg_schema_name;
        let table_def = ctx.schema.table(table_name)?;
        if !ctx.visited.insert((table_name.to_string(), id.to_string())) {
            return Ok(());
        }
        if *cascade_rows >= MAX_CASCADE_ROWS {
            return Err(RtDbError::conflict(format!(
                "onDelete cascade exceeds the limit of {MAX_CASCADE_ROWS} rows"
            )));
        }
        *cascade_rows += 1;

        if table_def.soft_delete && !ctx.force_hard {
            let body = do_soft_delete(ctx.conn, ctx.pg_schema_name, table_name, id).await?;
            ctx.write_set.touch(table_name, id, OpKind::Delete);
            // Stamped = deleted as far as every consumer is concerned: `after =
            // None` ⇒ `fan_out` always re-runs.
            ctx.write_set.capture_delete(table_name, id, body);
            return Ok(());
        }

        for (child_table_name, child_table_def) in &ctx.schema.tables {
            for (field_name, field_type) in &child_table_def.fields {
                let Some(action) = on_delete_ref(field_type, table_name) else {
                    continue;
                };
                match action {
                    OnDeleteAction::Restrict => {
                        let hits = visible_child_ids(
                            ctx.conn,
                            ctx.pg_schema_name,
                            child_table_def,
                            child_table_name,
                            field_name,
                            id,
                            &ctx.caller,
                            true,
                        )
                        .await?;
                        if let Some((child_id, child_doc)) = hits.first() {
                            // RT-150: the probe stays schema-deterministic (an
                            // invisible child still blocks the delete), but the
                            // message names the child id only when the caller can
                            // see it (IMP-008) — a hidden cross-owner child reads
                            // as existence-only.
                            if ctx.caller.child_visible(
                                child_doc,
                                child_table_def,
                                child_table_name,
                            ) {
                                return Err(RtDbError::conflict(format!(
                                    "cannot delete '{table_name}': '{child_table_name}.{field_name}' \
                                    is referenced by document '{child_id}'"
                                )));
                            }
                            return Err(RtDbError::conflict(format!(
                                "cannot delete '{table_name}': '{child_table_name}.{field_name}' \
                                is referenced by a document you cannot see"
                            )));
                        }
                    }
                    OnDeleteAction::Cascade => {
                        let children = visible_child_ids(
                            ctx.conn,
                            ctx.pg_schema_name,
                            child_table_def,
                            child_table_name,
                            field_name,
                            id,
                            &ctx.caller,
                            false,
                        )
                        .await?;
                        for (child_id, child_doc) in children {
                            // RT-151: a user-initiated cascade never destroys a
                            // row its caller cannot see — invisible children are
                            // skipped (left as dangling references, a state the
                            // read path already renders as null).
                            if !ctx.caller.child_visible(
                                &child_doc,
                                child_table_def,
                                child_table_name,
                            ) {
                                continue;
                            }
                            delete_row_cascade(
                                &mut *ctx,
                                child_table_name,
                                &child_id,
                                cascade_rows,
                            )
                            .await?;
                        }
                    }
                    OnDeleteAction::SetNull => {
                        let children = visible_child_ids(
                            ctx.conn,
                            ctx.pg_schema_name,
                            child_table_def,
                            child_table_name,
                            field_name,
                            id,
                            &ctx.caller,
                            false,
                        )
                        .await?;
                        for (child_id, child_doc) in children {
                            // RT-151: same visibility composition as cascade —
                            // an invisible child is never patched either.
                            if !ctx.caller.child_visible(
                                &child_doc,
                                child_table_def,
                                child_table_name,
                            ) {
                                continue;
                            }
                            if *cascade_rows >= MAX_CASCADE_ROWS {
                                return Err(RtDbError::conflict(format!(
                                    "onDelete cascade exceeds the limit of {MAX_CASCADE_ROWS} rows"
                                )));
                            }
                            *cascade_rows += 1;
                            // `{field: null}` on the optional-id REMOVES the key
                            // (apply_patch's unset semantics), so the typed column
                            // recomputes to NULL and `version` bumps.
                            let mut fields = serde_json::Map::new();
                            fields.insert(field_name.clone(), serde_json::Value::Null);
                            let fields = stamp_updated_at(child_table_def, fields, now_ms());
                            let (pre_doc, merged, created_at) = do_patch(
                                ctx.conn,
                                ctx.pg_schema_name,
                                child_table_def,
                                child_table_name,
                                &child_id,
                                &fields,
                            )
                            .await?;
                            ctx.write_set
                                .touch(child_table_name, &child_id, OpKind::Patch);
                            ctx.write_set.capture_doc(
                                child_table_name,
                                &child_id,
                                Some(Some(&pre_doc)),
                                Some(Some(&merged)),
                                Some(created_at),
                            );
                        }
                    }
                }
            }
        }

        let table_ident = pg_table(table_name);
        let body: Option<serde_json::Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "DELETE FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE \"id\" = $1 RETURNING \"doc\""
        )))
        .bind(id)
        .fetch_optional(&mut *ctx.conn)
        .await?;
        let body =
            body.ok_or_else(|| RtDbError::not_found(format!("document '{id}' not found")))?;
        ctx.write_set.touch(table_name, id, OpKind::Delete);
        ctx.write_set.capture_delete(table_name, id, body);
        Ok(())
    })
}
