//! Migration DB applier (QA-003 split): runs each validated directive's
//! DDL + DML inside a caller-supplied transaction. The invariant it upholds:
//! every typed `f_<field>` column stays consistent with the `doc` jsonb after
//! each directive. The pre-migration schema is read from the db's `meta` row
//! inside the tx, then advanced per directive into a `working` copy, so a
//! later directive resolves an entity an earlier one renamed/changed by its
//! current name. Each arm also receives the schema as it stands after its own
//! directive, never the post-batch one, where the names and types it needs may
//! already be gone.

use crate::ddl::{
    backfill_expr, drop_stale_not_null, drop_token_table, indexed_fields, pg_col, pg_index_name,
    pg_schema, pg_search_col, pg_sequence, pg_table, pg_vector_col, reposition_sequence,
    sync_index_names,
};
use crate::error::RtDbError;
use crate::schema::{
    FieldType, SchemaDef, TableDef, TableDefExt, check_constraints_for_field, indexed_column_type,
    validate_value,
};
use crate::txn::{DocOp, OpKind};
use std::collections::BTreeSet;

use super::backfill::{
    all_ids, bind_execute, coerce_value, computed_field_names, computed_fields_referencing,
    ids_where, load_schema_in_tx, push_ops, recompute_all_indexed, recompute_columns_for_ids,
    restamp_computed_fields, rewrite_doc_key,
};
use super::index::{create_btree_index, drop_btree_index, indexes_reading};
use super::log::MigrationLog;
use super::plan::{
    cast_name, filter_expr_references_field, require_field_ident, require_index_ident,
    require_table_ident, validate_one,
};
use super::{CondSource, Directive, DirectiveReport, ExprSource, MigrateBind};
use crate::value_expr::Cast;
use crate::value_expr::compile_value_expr;

// ---- DB applier (Task 3) ---------------------------------------------------
//
/// Per-directive outcome of applying a migration: per-directive `reports`, the
/// set of tables `touched` (drives subscription re-run in Task 6), and the
/// document `ops` (feed the op-feed / activity stream via Task 6's committer
/// arm). `Default` so future tasks can extend it incrementally.
#[derive(Default, Debug)]
pub struct MigrationEffects {
    pub reports: Vec<DirectiveReport>,
    pub touched: BTreeSet<String>,
    pub ops: Vec<DocOp>,
    /// The change-log rows for the committer arm to append.
    pub(crate) log: MigrationLog,
}

/// Bundles the per-directive apply context (the tx, the schema names, and the
/// effects accumulator) shared by every `apply_*` DB-applier and `apply_one`,
/// replacing the repeated argument tuple each used to carry individually.
struct MigrateCtx<'a, 'c> {
    tx: &'a mut sqlx::Transaction<'c, sqlx::Postgres>,
    schema_name: &'a str,
    db: &'a str,
    old: &'a SchemaDef,
    derived: &'a SchemaDef,
    /// The schema the whole batch arrives at.
    target: &'a SchemaDef,
    fx: &'a mut MigrationEffects,
    dry_run: bool,
}

/// Applies already-validated `directives` inside `tx` against `db`'s physical
/// tables. `derived` is the post-migration schema (from `plan_migration`),
/// which the per-directive fold must arrive at.
/// Bulk casts mirror `ddl::backfill_expr`. Does NOT commit; on `dry_run` the
/// caller rolls the tx back, and effects are still collected for the preview.
pub async fn apply_migration(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    directives: &[Directive],
    derived: &SchemaDef,
    dry_run: bool,
) -> Result<MigrationEffects, RtDbError> {
    let schema_name = pg_schema(db);
    let old = load_schema_in_tx(tx, &schema_name)
        .await?
        .ok_or_else(|| RtDbError::internal("no schema stored for database"))?;
    // Index names an earlier version left behind would escape `dropIndex`.
    sync_index_names(tx, &schema_name, &old, derived).await?;
    drop_stale_not_null(tx, &schema_name, &old).await?;
    let mut working = old;
    let mut fx = MigrationEffects::default();
    for (at, d) in directives.iter().enumerate() {
        // `plan_migration` already proved the sequence folds cleanly, so this
        // cannot fail here.
        let mut next = working.clone();
        validate_one(&mut next, d)?;
        let step = step_schema(&next, &directives[at + 1..]);
        let mut ctx = MigrateCtx {
            tx: &mut *tx,
            schema_name: &schema_name,
            db,
            old: &working,
            derived: &step,
            target: derived,
            fx: &mut fx,
            dry_run,
        };
        let report = apply_one(&mut ctx, d).await?;
        fx.reports.push(report);
        working = next;
    }
    if working != *derived {
        return Err(RtDbError::internal(
            "migration steps do not fold to the planned schema",
        ));
    }
    Ok(fx)
}

/// `schema` without the computed entries an arm must not stamp: those a later
/// directive drops, and those that do not type-check against it. A batch may
/// retype a computed field's input and only then drop or retype the computed
/// field, and only the final schema has to be consistent.
fn step_schema(schema: &SchemaDef, rest: &[Directive]) -> SchemaDef {
    let mut step = schema.clone();
    for (table_name, table) in step.tables.iter_mut() {
        let probe = table.clone();
        table.computed.retain(|field, expr| {
            if dropped_later(table_name, field, rest) {
                return false;
            }
            let mut one = probe.clone();
            one.computed = [(field.clone(), expr.clone())].into();
            one.validate_computed(table_name).is_ok()
        });
    }
    step
}

/// Follows `table.field` through the renames in `rest` to a drop of either,
/// with no directive reading the field on the way.
fn dropped_later(table: &str, field: &str, rest: &[Directive]) -> bool {
    let (mut table, mut field) = (table, field);
    for d in rest {
        match d {
            Directive::RenameTable { from, to } if from == table => table = to,
            Directive::RenameField { table: t, from, to } if t == table && from == field => {
                field = to
            }
            Directive::EvalExpr {
                table: t,
                expr,
                where_clause,
                ..
            } if t == table && may_read(expr, where_clause.as_ref(), field) => return false,
            Directive::DropTable { name } if name == table => return true,
            Directive::DropField { table: t, field: f } if t == table && f == field => {
                return true;
            }
            _ => {}
        }
    }
    false
}

/// Whether an `evalExpr` can read `field`. Raw SQL might read anything.
fn may_read(expr: &ExprSource, cond: Option<&CondSource>, field: &str) -> bool {
    let in_expr = match expr {
        ExprSource::Typed(ve) => {
            let mut found = false;
            crate::value_expr::walk_value_expr_fields(ve, &mut |f| found |= f == field);
            found
        }
        ExprSource::Legacy(_) => true,
    };
    in_expr
        || match cond {
            Some(CondSource::Typed(f)) => filter_expr_references_field(f, field),
            Some(CondSource::Legacy(_)) => true,
            None => false,
        }
}

async fn apply_one(
    ctx: &mut MigrateCtx<'_, '_>,
    d: &Directive,
) -> Result<DirectiveReport, RtDbError> {
    match d {
        Directive::RenameField { table, from, to } => {
            apply_rename_field(ctx, table, from, to).await
        }
        Directive::RenameTable { from, to } => apply_rename_table(ctx, from, to).await,
        Directive::DropField { table, field } => apply_drop_field(ctx, table, field).await,
        Directive::DropTable { name } => apply_drop_table(ctx, name).await,
        Directive::DropIndex { table, name } => apply_drop_index(ctx, table, name).await,
        Directive::SetDefault {
            table,
            field,
            value,
        } => apply_set_default(ctx, table, field, value).await,
        Directive::ChangeType {
            table,
            field,
            to,
            cast,
            default,
        } => apply_change_type(ctx, table, field, to, cast, default).await,
        Directive::EvalExpr {
            table,
            set,
            expr,
            where_clause,
        } => apply_eval_expr(ctx, table, set, expr, where_clause).await,
    }
}

async fn apply_rename_field(
    ctx: &mut MigrateCtx<'_, '_>,
    table: &str,
    from: &str,
    to: &str,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let old = ctx.old;
    let fx = &mut *ctx.fx;
    // SEC-124: `from` and `to` are interpolated into the SQL string literals
    // below (`doc ? '{from}'`, `doc - '{from}'`, `doc->'{from}'`, and the
    // `jsonb_set` path literal in `rewrite_doc_key`). A real check — the prior
    // `debug_assert!` compiled away under `--release` (the Dockerfile builds
    // release). `from` is also existence-checked in `validate_one`, and `to`
    // by `derived.validate()` upstream; this is the defense-in-depth backstop.
    require_field_ident(from)?;
    require_field_ident(to)?;
    let t = pg_table(table);
    let old_table = table_def(old, table)?;
    // A document may still hold `to` as an undeclared key (a schema restore
    // keeps data). The rename would leave it beside a NULL column, or
    // overwrite it.
    let held: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM \"{schema_name}\".\"{t}\" WHERE doc ? '{to}' LIMIT 1"
    )))
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((id,)) = held {
        return Err(RtDbError::bad_request(format!(
            "cannot rename onto '{table}.{to}': document '{id}' still holds a '{to}' key; \
             declare '{to}' with its old type, drop it with dropField, then rename"
        )));
    }
    // A predicate on an unindexed field reads `doc->>'{from}'`, which Postgres
    // cannot follow across the key rewrite.
    for ix in indexes_reading(old_table, &[from]) {
        drop_btree_index(tx, schema_name, table, &ix.name).await?;
    }
    // Rename the typed column only if the source field is indexed
    // (checked on the pre-migration table — the column still bears the
    // old name). RENAME COLUMN preserves the column's type and values,
    // and Postgres rewrites index column references to follow it, so
    // the index keeps working. Do NOT recompute the column as text.
    // A case-only rename keeps the column's physical name.
    if indexed_fields(old_table).contains(from) && pg_col(from) != pg_col(to) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"{schema_name}\".\"{t}\" RENAME COLUMN \"{}\" TO \"{}\"",
            pg_col(from),
            pg_col(to)
        )))
        .execute(&mut **tx)
        .await?;
    }
    let ids = ids_where(tx, schema_name, &t, &format!("doc ? '{from}'"), &[]).await?;
    fx.log
        .capture(tx, schema_name, table, old_table, &ids)
        .await?;
    let n = rewrite_doc_key(tx, schema_name, &t, from, to).await?;
    let new_table = table_def(ctx.derived, table)?;
    for ix in indexes_reading(new_table, &[to]) {
        create_btree_index(tx, schema_name, table, new_table, ix).await?;
    }
    sqlx::query(
        "UPDATE rtdb_auth.machine_tokens \
         SET insert_values = jsonb_set(insert_values, ARRAY[$2, 'field'], to_jsonb($4::text)) \
         WHERE db_name = $1 AND insert_values -> $2::text ->> 'field' = $3",
    )
    .bind(ctx.db)
    .bind(table)
    .bind(from)
    .bind(to)
    .execute(&mut **tx)
    .await?;
    fx.touched.insert(table.to_string());
    push_ops(&mut fx.ops, table, &ids, OpKind::Patch);
    Ok(DirectiveReport {
        op: "renameField".into(),
        affected_rows: n,
        ..Default::default()
    })
}

async fn apply_rename_table(
    ctx: &mut MigrateCtx<'_, '_>,
    from: &str,
    to: &str,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let fx = &mut *ctx.fx;
    // SEC-124: `from`/`to` flow into a `pg_table()` physical ident inside a
    // double-quoted DDL literal; `pg_table` only lowercases + prefixes, so a
    // quote-bearing name would still break out of the `"..."` quoting. Real
    // check (prior site had no backstop at all).
    require_table_ident(from)?;
    require_table_ident(to)?;
    // Physical table rename; docs are untouched -> no DocOps, but the
    // table is recorded as touched so subscriptions re-run. A case-only
    // rename keeps every physical name.
    if pg_table(from) != pg_table(to) {
        free_relation_name(tx, schema_name, &pg_table(to)).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"{schema_name}\".\"{}\" RENAME TO \"{}\"",
            pg_table(from),
            pg_table(to)
        )))
        .execute(&mut **tx)
        .await?;
        // The auto-increment sequence is standalone and named after the table
        // (`seq_<table>`); it must follow the rename or the next insert's
        // `nextval` targets a missing relation.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER SEQUENCE IF EXISTS \"{schema_name}\".\"{}\" RENAME TO \"{}\"",
            pg_sequence(from),
            pg_sequence(to)
        )))
        .execute(&mut **tx)
        .await?;
        sync_index_names(tx, schema_name, ctx.derived, ctx.target).await?;
    }
    // Insert rules are keyed by table name: a rule left under the old name
    // would restrict nothing.
    sqlx::query(
        "UPDATE rtdb_auth.machine_tokens \
         SET tables = array_replace(tables, $2, $3), \
             insert_values = CASE WHEN insert_values ? $2::text \
                 THEN (insert_values - $2::text) \
                      || jsonb_build_object($3::text, insert_values -> $2::text) \
                 ELSE insert_values END \
         WHERE db_name = $1 AND $2 = ANY(tables)",
    )
    .bind(ctx.db)
    .bind(from)
    .bind(to)
    .execute(&mut **tx)
    .await?;
    fx.log.rename_table(from, to);
    fx.touched.insert(to.to_string());
    Ok(DirectiveReport {
        op: "renameTable".into(),
        affected_rows: 0,
        ..Default::default()
    })
}

/// Tables and indexes share one namespace, and Postgres names a table's primary
/// key index `t_<table>_pkey`, itself a legal table name. Nothing refers to the
/// key by name, so an index holding `name` moves to `pk_<its oid>`.
async fn free_relation_name(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_name: &str,
    name: &str,
) -> Result<(), RtDbError> {
    let holder: Option<(String,)> = sqlx::query_as(
        "SELECT c.oid::text FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace ns ON ns.oid = c.relnamespace \
         WHERE ns.nspname = $1 AND c.relname = $2 AND c.relkind = 'i'",
    )
    .bind(schema_name)
    .bind(name)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((oid,)) = holder {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER INDEX \"{schema_name}\".\"{name}\" RENAME TO \"pk_{oid}\""
        )))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn apply_drop_field(
    ctx: &mut MigrateCtx<'_, '_>,
    table: &str,
    field: &str,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let old = ctx.old;
    let fx = &mut *ctx.fx;
    // SEC-124: see RenameField. `field` is interpolated unbound into
    // `doc ? '{field}'` and `doc - '{field}'` literals.
    require_field_ident(field)?;
    let t = pg_table(table);
    // Reject dropping a field still referenced by an index — dropping
    // its typed column would desync the physical index from the derived
    // schema. Name the offending index(es) so the caller drops them first.
    let old_table = table_def(old, table)?;
    let blocking: Vec<&str> = old_table
        .indexes
        .iter()
        .filter(|ix| {
            ix.fields.iter().any(|f| f == field)
                || ix
                    .vector
                    .as_ref()
                    .is_some_and(|v| v.filter_fields.iter().any(|f| f == field))
                || ix
                    .r#where
                    .as_ref()
                    .is_some_and(|pred| filter_expr_references_field(pred, field))
        })
        .map(|ix| ix.name.as_str())
        .collect();
    if !blocking.is_empty() {
        return Err(RtDbError::bad_request(format!(
            "drop index '{}' before dropping field '{table}.{field}'",
            blocking.join("', '")
        )));
    }
    // Only rows that carry the field have their `doc` change (key
    // removal is a no-op on rows without it), so scope the rewrite, the
    // reported `affected_rows`, and the DocOps to those carriers —
    // matching the spec's "DocOps for the affected rows" and the other
    // data-bearing directives. The typed-column drop below is table-wide.
    let ids = ids_where(tx, schema_name, &t, &format!("doc ? '{field}'"), &[]).await?;
    fx.log
        .capture(tx, schema_name, table, old_table, &ids)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{schema_name}\".\"{t}\" SET doc = doc - '{field}' \
         WHERE doc ? '{field}'"
    )))
    .execute(&mut **tx)
    .await?;
    // Drop the typed column (no-op if the field was never indexed).
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"{schema_name}\".\"{t}\" DROP COLUMN IF EXISTS \"{}\"",
        pg_col(field)
    )))
    .execute(&mut **tx)
    .await?;
    fx.touched.insert(table.to_string());
    push_ops(&mut fx.ops, table, &ids, OpKind::Patch);
    Ok(DirectiveReport {
        op: "dropField".into(),
        affected_rows: ids.len() as i64,
        ..Default::default()
    })
}

async fn apply_drop_table(
    ctx: &mut MigrateCtx<'_, '_>,
    name: &str,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let fx = &mut *ctx.fx;
    let t = pg_table(name);
    let ids = all_ids(tx, schema_name, &t).await?;
    fx.log
        .capture(tx, schema_name, name, table_def(ctx.old, name)?, &ids)
        .await?;
    fx.log.drop_table(name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"{schema_name}\".\"{t}\""
    )))
    .execute(&mut **tx)
    .await?;
    // Standalone auto-increment sequence: nothing cascades to it, so it is
    // dropped explicitly (guarded — tables without a counter are unaffected).
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SEQUENCE IF EXISTS \"{schema_name}\".\"{}\"",
        pg_sequence(name)
    )))
    .execute(&mut **tx)
    .await?;
    drop_token_table(tx, ctx.db, name).await?;
    fx.touched.insert(name.to_string());
    push_ops(&mut fx.ops, name, &ids, OpKind::Delete);
    Ok(DirectiveReport {
        op: "dropTable".into(),
        affected_rows: ids.len() as i64,
        ..Default::default()
    })
}

async fn apply_drop_index(
    ctx: &mut MigrateCtx<'_, '_>,
    table: &str,
    name: &str,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let old = ctx.old;
    let derived = ctx.derived;
    let fx = &mut *ctx.fx;
    // SEC-124: `table` and `name` are composed into the `i_{table}_{name}`
    // index ident and dropped inside a `"..."` literal;
    // a quote-bearing value would still escape the quoting (prior site had
    // no backstop). `name` is index-scoped (30-char cap, like push_schema).
    require_table_ident(table)?;
    require_index_ident(name)?;
    // No DocOps; the table is touched so subscriptions re-run.
    let idx = pg_index_name("i", table, name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP INDEX IF EXISTS \"{schema_name}\".\"{idx}\""
    )))
    .execute(&mut **tx)
    .await?;
    // `old` is the schema before this directive (still has the dropped index);
    // `derived` is the schema after it (the index is gone). Drop the index's
    // generated/maintained columns that no surviving index owns, so a
    // later push_schema/migrate re-creating the index can't collide on
    // an orphan column — parity with `ddl::reconcile_diff`'s
    // `drop_search_cols` / `drop_vector_cols` / `drop_columns`.
    let dropped_index = old
        .tables
        .get(table)
        .and_then(|t| t.indexes.iter().find(|i| i.name == *name));
    let t_ident = pg_table(table);
    // A dropped search index leaves its generated `s_` tsvector column.
    if dropped_index.map(|i| i.search).unwrap_or(false) {
        // …and its `tg_` trigram GIN (FM-30), dropped before any column it
        // references.
        let trgm_idx = pg_index_name("tg", table, name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP INDEX IF EXISTS \"{schema_name}\".\"{trgm_idx}\""
        )))
        .execute(&mut **tx)
        .await?;
        let sv_col = pg_search_col(name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"{schema_name}\".\"{t_ident}\" DROP COLUMN IF EXISTS \"{sv_col}\""
        )))
        .execute(&mut **tx)
        .await?;
    }
    // A dropped vector index leaves its write-maintained `v_` vector(N)
    // column (the vector field itself lives in `doc` jsonb, not a typed
    // `f_` column).
    if dropped_index.and_then(|i| i.vector.as_ref()).is_some() {
        let v_col = pg_vector_col(name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"{schema_name}\".\"{t_ident}\" DROP COLUMN IF EXISTS \"{v_col}\""
        )))
        .execute(&mut **tx)
        .await?;
    }
    // Drop the `f_` columns no surviving index owns, a vector index's
    // `filterFields` included. An orphan column blocks a later push's ADD
    // COLUMN, and a NOT NULL one blocks every insert.
    let derived_table = table_def(derived, table)?;
    let still_indexed = indexed_fields(derived_table);
    let owned = indexed_fields(table_def(old, table)?);
    let dropped: Vec<&str> = owned
        .difference(&still_indexed)
        .map(String::as_str)
        .collect();
    for field_name in &dropped {
        let col = pg_col(field_name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"{schema_name}\".\"{t_ident}\" DROP COLUMN IF EXISTS \"{col}\""
        )))
        .execute(&mut **tx)
        .await?;
    }
    // Postgres silently drops an index whose predicate read a dropped column;
    // rebuild each survivor against `doc`.
    for ix in indexes_reading(derived_table, &dropped) {
        drop_btree_index(tx, schema_name, table, &ix.name).await?;
        create_btree_index(tx, schema_name, table, derived_table, ix).await?;
    }
    fx.touched.insert(table.to_string());
    Ok(DirectiveReport {
        op: "dropIndex".into(),
        affected_rows: 0,
        ..Default::default()
    })
}

async fn apply_set_default(
    ctx: &mut MigrateCtx<'_, '_>,
    table: &str,
    field: &str,
    value: &serde_json::Value,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let derived = ctx.derived;
    let dry_run = ctx.dry_run;
    let fx = &mut *ctx.fx;
    // SEC-124: see RenameField. `field` is interpolated unbound into
    // `NOT doc ? '{field}'` and a jsonb_set path literal.
    require_field_ident(field)?;
    let t = pg_table(table);
    let value_json = serde_json::to_string(value).map_err(|e| {
        tracing::error!(error = %e, "migrate value serialization failed");
        RtDbError::internal("internal error")
    })?;
    // Capture the rows lacking the field BEFORE the update — after the
    // update they have it, so the `WHERE NOT doc ? '{field}'` predicate
    // would no longer match them.
    let ids = ids_where(tx, schema_name, &t, &format!("NOT doc ? '{field}'"), &[]).await?;
    fx.log
        .capture(tx, schema_name, table, table_def(ctx.old, table)?, &ids)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{schema_name}\".\"{t}\" \
         SET doc = jsonb_set(doc, '{{\"{field}\"}}', $1::jsonb, true) \
         WHERE NOT doc ? '{field}'"
    )))
    .bind(&value_json)
    .execute(&mut **tx)
    .await?;
    // If the field is indexed, recompute its typed `f_` column for the
    // affected rows (they now carry the default). `derived` carries the
    // field's post-migration type.
    let derived_table = table_def(derived, table)?;
    if indexed_fields(derived_table).contains(field) {
        let fty = derived_table.fields.get(field).ok_or_else(|| {
            RtDbError::internal(format!("setDefault targets absent field '{table}.{field}'"))
        })?;
        let (pg_type, _) = indexed_column_type(fty)?;
        let col = pg_col(field);
        let expr = backfill_expr(pg_type, field)?;
        recompute_columns_for_ids(tx, schema_name, &t, &col, &expr, &ids).await?;
    }
    // ENH-028 invariant (stored computed value == expr over the doc): the
    // defaulted field may feed a computed expression — after this rewrite the
    // stored stamp would be stale until each row's next write, so re-derive
    // the dependent entries for exactly the rows that received the default,
    // then refresh their typed columns (`recompute_all_indexed` — the
    // dependent computed fields may be indexed even when `field` is not).
    let dependents = computed_fields_referencing(derived_table, field);
    let backs_vector = derived_table
        .indexes
        .iter()
        .any(|ix| ix.vector.is_some() && ix.fields.iter().any(|f| f == field));
    if !dependents.is_empty() {
        restamp_computed_fields(tx, schema_name, &t, table, derived, &dependents, &ids).await?;
    }
    if backs_vector || !dependents.is_empty() {
        recompute_all_indexed(tx, schema_name, &t, table, derived, &ids).await?;
    }
    if derived_table.auto_increment_field.as_deref() == Some(field) {
        advance_counter(tx, schema_name, table, field, "setDefault", dry_run).await?;
    }
    let n = ids.len() as i64;
    fx.touched.insert(table.to_string());
    push_ops(&mut fx.ops, table, &ids, OpKind::Patch);
    Ok(DirectiveReport {
        op: "setDefault".into(),
        affected_rows: n,
        ..Default::default()
    })
}

async fn apply_change_type(
    ctx: &mut MigrateCtx<'_, '_>,
    table: &str,
    field: &str,
    to: &FieldType,
    cast: &Cast,
    default: &Option<serde_json::Value>,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let old = ctx.old;
    let derived = ctx.derived;
    let fx = &mut *ctx.fx;
    // SEC-124: see RenameField. `field` is interpolated unbound into
    // `doc ? '{field}'`, `doc->'{field}'`, and a jsonb_set path literal.
    require_field_ident(field)?;
    let t = pg_table(table);
    let (pg_type, nullable) = indexed_column_type(to).map_err(|_| {
        RtDbError::bad_request(format!(
            "changeType target for {table}.{field} is not indexable"
        ))
    })?;
    // Validate any supplied default is representable in the target type
    // before we touch a row. The column recompute below reads the doc we
    // just wrote; an unrepresentable default would otherwise break the
    // `ALTER ... USING` cast on the defaulted rows with a Postgres error
    // instead of a clean BadRequest naming the misconfiguration.
    // A cast can succeed and still miss the target (a literal union, or
    // `toString` into a number field).
    let fit = |v: &serde_json::Value| coerce_value(*cast, v).filter(|c| validate_value(to, c));
    if let Some(d) = default
        && coerce_value(*cast, d).is_none()
    {
        return Err(RtDbError::bad_request(format!(
            "changeType default for {table}.{field} is not representable under cast {}",
            cast_name(*cast)
        )));
    }
    if let Some(d) = default
        && fit(d).is_none()
    {
        return Err(RtDbError::bad_request(format!(
            "changeType default for {table}.{field} does not match the target type"
        )));
    }
    // The typed `f_` column exists iff the source field was indexed on
    // the pre-migration table. Non-indexed fields carry their value
    // only in `doc` jsonb, so the ALTER below is gated on this.
    let old_table = table_def(old, table)?;
    let field_indexed = indexed_fields(old_table).contains(field);
    // Optional nulls and absent keys stay as stored and do not emit DocOps.
    let ids = ids_where(
        tx,
        schema_name,
        &t,
        &format!("doc->>'{field}' IS NOT NULL"),
        &[],
    )
    .await?;
    fx.log
        .capture(tx, schema_name, table, old_table, &ids)
        .await?;
    // A partial predicate was built for the old type: Postgres would re-parse
    // its literal against the recast column, or keep comparing the text.
    for ix in indexes_reading(old_table, &[field]) {
        drop_btree_index(tx, schema_name, table, &ix.name).await?;
    }
    for id in &ids {
        let row: Option<(Option<serde_json::Value>,)> = sqlx::query_as(sqlx::AssertSqlSafe(
            format!("SELECT doc->'{field}' FROM \"{schema_name}\".\"{t}\" WHERE id = $1"),
        ))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((Some(val),)) = row else { continue };
        let new_val = match (fit(&val), default) {
            (Some(v), _) => v,
            // Up-front validation guarantees `coerce_value(*cast, d)` is
            // `Some`, so store the coerced form — otherwise the doc would
            // carry the default's original JSON type (e.g. bool `true`
            // under `ToNumber`) and the `ALTER ... USING (doc->>'field')
            // ::<pg>` re-cast below would reject it (e.g. `'true'::float8`
            // errors in Postgres), turning a clean `BadRequest` into a 500.
            (None, Some(d)) => coerce_value(*cast, d).unwrap_or_else(|| d.clone()),
            (None, None) => {
                return Err(RtDbError::bad_request(format!(
                    "changeType cannot coerce value in {table}.{id} ({val}) and no default given"
                )));
            }
        };
        // Constraint re-validation on the coerced value: the retyped field's
        // declared constraints (if any) must hold in every migrated row, so a
        // `changeType` cannot push existing data outside its declared bounds
        // (the whole migrate txn fails and rolls back, naming the field).
        check_constraints_for_field(table_def(derived, table)?, field, &new_val)?;
        let s = serde_json::to_string(&new_val).map_err(|e| {
            tracing::error!(error = %e, "migrate coerced value serialization failed");
            RtDbError::internal("internal error")
        })?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"{schema_name}\".\"{t}\" \
             SET doc = jsonb_set(doc, '{{\"{field}\"}}', $1::jsonb, true) \
             WHERE id = $2"
        )))
        .bind(&s)
        .bind(id)
        .execute(&mut **tx)
        .await?;
    }
    // Recast the typed column to the new pg type. The recompute reads
    // the already-updated `doc`, which per the loop above holds a value
    // that is coercible under the cast (or the default, validated up
    // front to be representable), so the `USING` cast cannot fail. A
    // non-indexed field has no `f_` column to alter.
    if field_indexed {
        let col = pg_col(field);
        let using_expr = backfill_expr(pg_type, field)?;
        // Postgres refuses ALTER TYPE, even to the same type, on a column a
        // generated `s_` column reads.
        let same_type = old_table
            .fields
            .get(field)
            .and_then(|ty| indexed_column_type(ty).ok())
            .is_some_and(|(old_pg_type, _)| old_pg_type == pg_type);
        if same_type {
            recompute_columns_for_ids(tx, schema_name, &t, &col, &using_expr, &ids).await?;
        } else {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE \"{schema_name}\".\"{t}\" \
                 ALTER COLUMN \"{col}\" TYPE {pg_type} USING ({using_expr})"
            )))
            .execute(&mut **tx)
            .await?;
        }
        if nullable {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE \"{schema_name}\".\"{t}\" ALTER COLUMN \"{col}\" DROP NOT NULL"
            )))
            .execute(&mut **tx)
            .await?;
        }
    }
    // ENH-028 invariant (stored computed value == expr over the doc): the
    // cast rewrote the stored values of `field`; `field` itself when computed,
    // and every computed expression reading it, must re-derive for the affected rows (the carriers captured
    // above — untouched rows keep their stamp), then refresh typed columns.
    // `derived` carries the post-batch computed map, so a directive sequence
    // (rename, then changeType on the renamed field) resolves dependents by
    // the field's current name — the same resolution `apply_eval_expr` uses.
    let new_table = table_def(derived, table)?;
    let computed = new_table.computed.contains_key(field);
    let mut restamped = computed_fields_referencing(new_table, field);
    if computed {
        restamped.push(field.to_string());
    }
    if !restamped.is_empty() {
        restamp_computed_fields(tx, schema_name, &t, table, derived, &restamped, &ids).await?;
        if computed {
            check_computed_fits(tx, schema_name, table, field, to, &ids).await?;
        }
        recompute_all_indexed(tx, schema_name, &t, table, derived, &ids).await?;
    }
    for ix in indexes_reading(new_table, &[field]) {
        create_btree_index(tx, schema_name, table, new_table, ix).await?;
    }
    fx.touched.insert(table.to_string());
    push_ops(&mut fx.ops, table, &ids, OpKind::Patch);
    Ok(DirectiveReport {
        op: "changeType".into(),
        affected_rows: ids.len() as i64,
        ..Default::default()
    })
}

/// The expression, not the cast, decides what a retyped computed field holds,
/// so its re-stamped values are checked against the new type.
async fn check_computed_fits(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_name: &str,
    table: &str,
    field: &str,
    ty: &FieldType,
    ids: &[String],
) -> Result<(), RtDbError> {
    require_field_ident(field)?;
    let rows: Vec<(String, Option<serde_json::Value>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, doc->'{field}' FROM \"{schema_name}\".\"{}\" WHERE id = ANY($1)",
            pg_table(table)
        )))
        .bind(ids)
        .fetch_all(&mut **tx)
        .await?;
    for (id, value) in rows {
        if !validate_value(ty, &value.unwrap_or(serde_json::Value::Null)) {
            return Err(RtDbError::bad_request(format!(
                "changeType of computed field '{table}.{field}': its expression does not give \
                 the new type (doc {id})"
            )));
        }
    }
    Ok(())
}

async fn apply_eval_expr(
    ctx: &mut MigrateCtx<'_, '_>,
    table: &str,
    set: &str,
    expr: &ExprSource,
    where_clause: &Option<CondSource>,
) -> Result<DirectiveReport, RtDbError> {
    let tx = &mut *ctx.tx;
    let schema_name = ctx.schema_name;
    let derived = ctx.derived;
    let dry_run = ctx.dry_run;
    let fx = &mut *ctx.fx;
    // Capture the affected ids BEFORE the rewrite using the same predicate so
    // DocOps cover exactly the rows about to change. Scoping the indexed-column
    // recompute by these ids (not by re-evaluating the predicate) is strictly
    // correct even when `expr` modifies a field the predicate tests — a
    // predicate-scoped recompute could miss a row whose new doc no longer
    // matches it, leaving its `f_` column stale. Mirrors `setDefault`.
    let t = pg_table(table);
    let derived_table = table_def(derived, table)?;

    match (expr, where_clause) {
        // ENH-020 typed path: `expr` is a closed `ValueExpr`, `where` a
        // `FilterExpr`. Every literal is bound `$n`; every field reads
        // `doc->'field'`. The grammar is closed, so this path cannot carry the
        // SEC-107 injection — there is no raw-SQL node to interpolate.
        (ExprSource::Typed(ve), cond) => {
            // Compile the typed `where` once for the id-SELECT ($1..).
            let (cond_sql, cond_binds) = match cond {
                Some(CondSource::Typed(f)) => {
                    let (sql, binds) = crate::query::compile_filter(f, derived_table, 1, false)?;
                    (sql, binds)
                }
                Some(CondSource::Legacy(_)) => {
                    return Err(RtDbError::bad_request(
                        "evalExpr typed 'expr' requires a typed 'where' (FilterExpr); \
                         a legacy raw-SQL 'where' is not allowed on the typed path",
                    ));
                }
                None => ("true".to_string(), Vec::new()),
            };
            let cond_migrate_binds: Vec<MigrateBind> =
                cond_binds.iter().cloned().map(Into::into).collect();
            let ids = ids_where(tx, schema_name, &t, &cond_sql, &cond_migrate_binds)
                .await
                .map_err(|e| typed_expr_rejected(e, table, set))?;
            fx.log
                .capture(tx, schema_name, table, table_def(ctx.old, table)?, &ids)
                .await?;

            // Compile `expr` ($1..), then re-compile `where` to continue
            // numbering ($m+1..) for the UPDATE statement.
            let mut expr_binds: Vec<MigrateBind> = Vec::new();
            let expr_sql = compile_value_expr(ve, derived_table, 1, &mut expr_binds)?;
            let (cond_sql2, cond_binds2) = match cond {
                Some(CondSource::Typed(f)) => {
                    let start = 1 + expr_binds.len();
                    crate::query::compile_filter(f, derived_table, start, false)?
                }
                _ => ("true".to_string(), Vec::new()),
            };
            let mut all_binds = expr_binds;
            all_binds.extend(cond_binds2.into_iter().map(Into::into));
            let update_sql = format!(
                "UPDATE \"{schema_name}\".\"{t}\" \
                 SET doc = jsonb_set(doc, '{{\"{set}\"}}', to_jsonb(({expr_sql})), true) \
                 WHERE {cond_sql2}"
            );
            bind_execute(&update_sql, &all_binds, tx)
                .await
                .map_err(|e| typed_expr_rejected(e, table, set))?;

            check_evaluated(tx, schema_name, table, derived_table, set, &ids, |e| {
                typed_expr_rejected(e, table, set)
            })
            .await?;

            restamp_computed_fields(
                tx,
                schema_name,
                &t,
                table,
                derived,
                &computed_field_names(derived_table),
                &ids,
            )
            .await?;
            recompute_all_indexed(tx, schema_name, &t, table, derived, &ids).await?;
            if derived_table.auto_increment_field.as_deref() == Some(set) {
                advance_counter(tx, schema_name, table, set, "evalExpr", dry_run).await?;
            }
            Ok(report(table, ids, fx))
        }
        // Legacy raw-SQL path (SEC-107 boundary, gated to root admin_key by
        // `admin_migrate`). `expr` and `where` run as-is against this db's
        // `doc`. Retained for one deprecation cycle under dual-accept.
        //
        // IMP-001: the principal gate is not the whole boundary. The root
        // admin_key is an application credential; the role executing this
        // transaction is whatever `RTDB_DATABASE_URL` names, and the shipped
        // Compose connects as the cluster's bootstrap superuser. `expr` and
        // `where` are arbitrary expressions, function calls and subqueries
        // included, so run as that role they reach past the database:
        // `pg_read_file` puts a server file into a document, and `lo_import`
        // in one of the two statements with `lo_export` in the other writes
        // one out. The arm therefore runs only under a role confined to the
        // database and fails closed otherwise. The typed arm needs no such
        // check: its grammar has no function-call node.
        (ExprSource::Legacy(raw), where_clause) => {
            let (cond_sql, binds): (String, Vec<MigrateBind>) = match where_clause {
                Some(CondSource::Legacy(cond)) => (cond.clone(), Vec::new()),
                Some(CondSource::Typed(_)) => {
                    return Err(RtDbError::bad_request(
                        "evalExpr legacy raw-SQL 'expr' requires a legacy raw-SQL 'where'; \
                         a typed 'where' is not allowed on the legacy path",
                    ));
                }
                None => ("true".to_string(), Vec::new()),
            };
            if !raw_sql_role_confined(tx).await? {
                tracing::warn!(
                    schema_name,
                    table,
                    "legacy raw-SQL evalExpr refused: the database role is a superuser \
                     or can reach server files or programs"
                );
                return Err(RtDbError::bad_request(LEGACY_RAW_SQL_REFUSED));
            }
            let ids = ids_where(tx, schema_name, &t, &cond_sql, &binds)
                .await
                .map_err(raw_sql_rejected)?;
            fx.log
                .capture(tx, schema_name, table, table_def(ctx.old, table)?, &ids)
                .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE \"{schema_name}\".\"{t}\" \
                 SET doc = jsonb_set(doc, '{{\"{set}\"}}', to_jsonb(({raw})), true) \
                 WHERE {cond_sql}"
            )))
            .execute(&mut **tx)
            .await
            .map_err(raw_sql_rejected)?;
            check_evaluated(
                tx,
                schema_name,
                table,
                derived_table,
                set,
                &ids,
                raw_sql_rejected,
            )
            .await?;
            // The legacy rewrite feeds the same computed re-stamp: whichever
            // path rewrote the doc, computed values derived from pre-rewrite
            // inputs would be stale until each row's next write.
            restamp_computed_fields(
                tx,
                schema_name,
                &t,
                table,
                derived,
                &computed_field_names(derived_table),
                &ids,
            )
            .await?;
            recompute_all_indexed(tx, schema_name, &t, table, derived, &ids).await?;
            if derived_table.auto_increment_field.as_deref() == Some(set) {
                advance_counter(tx, schema_name, table, set, "evalExpr", dry_run).await?;
            }
            Ok(report(table, ids, fx))
        }
    }
}

/// RT-011: an `evalExpr` UPDATE writes SQL-evaluated values the Rust side never
/// saw. Re-reads the touched docs and applies the write path's type and
/// constraint checks to `set`, so a violation fails the whole migrate txn and
/// no migrated row sits outside its declared type or bounds.
async fn check_evaluated(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_name: &str,
    table: &str,
    table_def: &TableDef,
    set: &str,
    ids: &[String],
    rejected: impl Fn(sqlx::Error) -> RtDbError,
) -> Result<(), RtDbError> {
    let Some(ty) = table_def.fields.get(set) else {
        return Ok(());
    };
    let rows = sqlx::query_as::<_, (String, serde_json::Value)>(sqlx::AssertSqlSafe(format!(
        "SELECT id, doc FROM \"{schema_name}\".\"{}\" WHERE id = ANY($1)",
        pg_table(table)
    )))
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(rejected)?;
    for (id, doc) in rows {
        let v = doc.get(set).unwrap_or(&serde_json::Value::Null);
        if !validate_value(ty, v) {
            return Err(RtDbError::schema(format!(
                "migrate evalExpr produced a value violating the declared type of '{set}' on '{table}' (doc {id})"
            )));
        }
        check_constraints_for_field(table_def, set, v)?;
    }
    Ok(())
}

/// Moves the table's sequence past the counter values a directive wrote, so
/// later inserts do not repeat them. A stored value with no `bigint` successor
/// is refused. A dry run skips the move: `setval` survives the rollback.
async fn advance_counter(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_name: &str,
    table: &str,
    field: &str,
    op: &str,
    dry_run: bool,
) -> Result<(), RtDbError> {
    require_field_ident(field)?;
    let (unusable,): (bool,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM \"{schema_name}\".\"{}\" \
         WHERE CASE WHEN pg_input_is_valid(doc->>'{field}', 'bigint') \
             THEN (doc->>'{field}')::bigint = 9223372036854775807 \
             ELSE doc->>'{field}' IS NOT NULL END)",
        pg_table(table)
    )))
    .fetch_one(&mut **tx)
    .await?;
    if unusable {
        return Err(RtDbError::bad_request(format!(
            "{op} on '{table}.{field}' leaves a value the autoIncrementField cannot count past"
        )));
    }
    if dry_run {
        return Ok(());
    }
    reposition_sequence(tx, schema_name, table, field).await
}

/// Maps a failure of the typed `evalExpr` statements. A data exception (class
/// 22: division by zero, numeric overflow, bad text-to-number cast), a NULL
/// result nulling the doc (23502) or a syntax or type-rule failure (class 42)
/// is the caller's expression, so it is
/// a 400 naming the directive, as is a stored result too large for a double
/// to decode (a numeric past f64 range, read back by the type re-check).
/// Anything else keeps the default mapping. The driver's text is never
/// returned.
fn typed_expr_rejected(err: sqlx::Error, table: &str, set: &str) -> RtDbError {
    let rejected = err
        .as_database_error()
        .and_then(|db| db.code())
        .filter(|code| code.starts_with("22") || code.starts_with("42") || code == "23502");
    if let Some(code) = rejected {
        tracing::warn!(error = %err, "typed evalExpr rejected by Postgres");
        return RtDbError::bad_request(format!(
            "evalExpr on '{table}.{set}' was rejected by Postgres (SQLSTATE {code})"
        ));
    }
    if matches!(
        err,
        sqlx::Error::ColumnDecode { .. } | sqlx::Error::Decode(_)
    ) {
        tracing::warn!(error = %err, "typed evalExpr produced an undecodable value");
        return RtDbError::bad_request(format!(
            "evalExpr on '{table}.{set}' produced a value outside the representable range"
        ));
    }
    RtDbError::from(err)
}

/// Client-facing text when the legacy raw-SQL arm is refused because the role
/// executing it can reach past the database. Names both remedies: the typed
/// form, which is never refused, and a confined server role.
const LEGACY_RAW_SQL_REFUSED: &str = "legacy raw-SQL evalExpr is refused while the server's \
     database role is a superuser or can read server files or run programs; use the typed \
     ValueExpr form, or run the server under a non-superuser role";

/// True when the role executing `tx` is confined to the database: not a
/// superuser, and holding none of the predefined roles that read or write
/// server files or run programs. Holding includes membership, because a
/// role's privileges are inherited by its members: a plain member of the
/// superuser role can already read the server's data directory. Read on
/// `tx`'s own connection, so it is the role the raw SQL would run as.
async fn raw_sql_role_confined(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<bool, RtDbError> {
    let (confined,): (bool,) = sqlx::query_as(
        "SELECT NOT EXISTS ( \
             SELECT 1 FROM pg_catalog.pg_roles r \
             WHERE (r.rolsuper OR r.rolname IN ( \
                        'pg_read_server_files', 'pg_write_server_files', \
                        'pg_execute_server_program')) \
               AND pg_catalog.pg_has_role(current_user, r.oid, 'MEMBER'))",
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(confined)
}

/// True for a SQLSTATE class in which Postgres rejected the statement itself:
/// a data exception, an integrity violation, a syntax or access-rule
/// violation, an unsupported feature. Lock waits, timeouts, serialization
/// failures and resource exhaustion are outcomes, not rejections, and keep the
/// default `From<sqlx::Error>` mapping.
pub(super) fn is_rejected_sqlstate(code: &str) -> bool {
    matches!(code.get(..2), Some("22" | "23" | "42" | "0A"))
}

/// Maps a failure of the legacy raw SQL. A rejection is the caller's own
/// statement, so it is a 400 naming the SQLSTATE. The driver's text is not
/// returned: it echoes identifiers and fragments of the statement. Anything
/// that is not a rejection keeps the default mapping.
fn raw_sql_rejected(err: sqlx::Error) -> RtDbError {
    let rejected = err
        .as_database_error()
        .and_then(|db| db.code())
        .filter(|code| is_rejected_sqlstate(code));
    match rejected {
        Some(code) => {
            tracing::warn!(error = %err, "legacy evalExpr raw SQL rejected by Postgres");
            RtDbError::bad_request(format!(
                "legacy evalExpr raw SQL was rejected by Postgres (SQLSTATE {code})"
            ))
        }
        None => RtDbError::from(err),
    }
}

/// Every computed field name on `table`, in declaration order — the re-stamp
/// set for a doc rewrite whose expression may feed any of them.
fn report(table: &str, ids: Vec<String>, fx: &mut MigrationEffects) -> DirectiveReport {
    let n = ids.len() as i64;
    fx.touched.insert(table.to_string());
    push_ops(&mut fx.ops, table, &ids, OpKind::Patch);
    DirectiveReport {
        op: "evalExpr".into(),
        affected_rows: n,
        ..Default::default()
    }
}

pub(super) fn table_def<'a>(schema: &'a SchemaDef, table: &str) -> Result<&'a TableDef, RtDbError> {
    schema
        .tables
        .get(table)
        .ok_or_else(|| RtDbError::internal(format!("table '{table}' missing from schema")))
}
