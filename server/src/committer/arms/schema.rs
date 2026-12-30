//! The schema arms: `RunPushSchema` and `RunRestoreSchema`.

use crate::committer::*;
use crate::schema::SchemaDefExt;

/// Restores the database's schema shape to a captured `schema_history`
/// snapshot, mirroring `handle_migrate`'s structure (load current → begin tx →
/// DDL → meta upsert → commit → cache refresh → capture → fan-out).
///
/// Single-writer invariant: like `handle_migrate`, this opens its own
/// `pool.begin()` inside the committer task's serialized turn (the only
/// writer) and never calls `execute_txn`. The destructive reconcile
/// (`ddl::reconcile_schema_destructive`) drops tables/columns/indexes present
/// in the live shape but absent from the target snapshot, then
/// `apply_schema_additive` creates the inverse — all in the one tx.
///
/// Two `schema_history` captures bracket the apply: the OUTGOING (current)
/// schema first, so the restore is itself a versioned, undoable operation; the
/// INCOMING (target) schema after, so "latest history row == live schema"
/// stays invariant. Both best-effort (warn, never propagate — the schema change
/// already committed by then), matching the audit/webhook tap discipline.
/// Restore does NOT write `audit_log`/`webhook` rows — it is DDL, not DocOps;
/// `schema_history` is its trail. The change feed is the exception: the
/// reconcile logs a delete per live row of each table it drops, in this tx.
///
/// Subscription re-evaluation: the reconcile returns the touched table set,
/// which feeds `fan_out` as a `WriteSet` (table-level re-run, the safe
/// over-approximation — no per-doc `doc_values` are captured for a shape
/// change, mirroring `handle_migrate`).
/// Schema push inside the serialized committer turn. The backfill UPDATEs a
/// push can run (ttl `defaultDurationMs`, computed entries) are document
/// writes, so they belong here rather than on the HTTP task; afterwards the
/// subscriptions of backfilled and changed tables re-run table-level (the
/// restore/migrate over-approximation — no per-doc `doc_values`, no DocOps,
/// so `publish_taps` runs with `docop_taps=false`: push backfills are
/// invisible to the op feed/audit/webhooks by the same discipline restore
/// has).
pub(in crate::committer) async fn handle_push_schema(
    ctx: &CommitterCtx,
    schema: crate::schema::SchemaDef,
) -> Result<crate::schema::SchemaDef, RtDbError> {
    let outcome =
        crate::ddl::push_schema_gated(&ctx.pool, &ctx.db, schema, &ctx.schema_gate).await?;
    let applied = outcome.schema;
    ctx.schemas.put(&ctx.db, applied.clone()).await;
    // 2026-11-05 incident: a no-op push (tables map already matched the
    // committed schema — no DDL executed) skips the per-push side effects.
    // Nothing changed, so peers' caches are already correct, and capturing a
    // history row per re-push both spams `schema_history` and masked whether
    // DDL actually ran during the re-push storm.
    if outcome.ddl_executed {
        // ARC-004: tell peer replicas to drop their cached schema for this db so
        // their next read reloads the new definition from Postgres.
        if ctx.multi_instance {
            crate::notify::publish_schema_changed(&ctx.read_pool, &ctx.instance_id, &ctx.db).await;
        }
        if let Err(err) =
            crate::schema_history::capture(&ctx.pool, &ctx.db, "push", None, &applied).await
        {
            tracing::warn!(db = %ctx.db, error = %err, "schema history capture failed");
        }
    }
    let write_set = WriteSet {
        tables: outcome.rerun,
        ..Default::default()
    };
    publish_taps(ctx, &applied, &write_set, None, "push", false, false).await;
    Ok(applied)
}

pub(in crate::committer) async fn handle_restore_schema(
    ctx: &CommitterCtx,
    target_version: i64,
) -> Result<i64, RtDbError> {
    let (quiesced, generation) = crate::db::quiesce_admission(&ctx.pool, &ctx.db).await?;
    if quiesced {
        return Err(RtDbError::read_only());
    }
    let current = crate::db::load_schema(&ctx.pool, &ctx.db)
        .await?
        .ok_or_else(|| RtDbError::not_found("database has no schema"))?;
    let entry = crate::schema_history::get(&ctx.pool, &ctx.db, target_version)
        .await?
        .ok_or_else(|| RtDbError::not_found("schema version not found"))?;
    let target: crate::schema::SchemaDef = serde_json::from_value(entry.schema).map_err(|e| {
        tracing::error!(db = %ctx.db, error = %e, "failed to decode schema snapshot");
        RtDbError::internal("failed to decode schema snapshot")
    })?;
    target.validate()?;
    // Absolute cap: `current = 0` disables check_table_quota's growth-only
    // exemption, so a target over the live cap is rejected even when it is no
    // larger than the live schema (restore may shrink; it must not land over cap).
    target
        .check_table_quota(ctx.hot.load().max_tables_per_db, 0)
        .inspect_err(|_e| {
            ctx.metrics
                .record_quota_rejection(&ctx.db, crate::metrics::QuotaKind::Tables);
        })?;

    // 2026-11-05 incident: the restore's DDL pass is admitted through the
    // schema gate (concurrency cap + backup deferral) and pinned to a
    // transaction-scoped lock_timeout, same as push/migrate.
    let _ddl_permit = ctx.schema_gate.begin_ddl().await?;
    let mut tx = ctx.pool.begin().await?;
    ctx.schema_gate.fence_ddl(&mut tx).await?;
    // Before the DDL timeout: the fence leaves `lock_timeout` at its default.
    crate::txn::lock_quiesce_fenced(&mut tx, &ctx.db, generation, true).await?;
    sqlx::query(sqlx::AssertSqlSafe(
        crate::schema_gate::set_local_lock_timeout_sql(),
    ))
    .execute(&mut *tx)
    .await?;
    // Safety net: capture the outgoing schema inside the restore's own
    // transaction, BEFORE the reconcile runs — a rejected restore rolls the
    // row back (no history row), a committed one keeps its undo row, and the
    // row never contends with the transaction from a second connection.
    if let Err(err) =
        crate::schema_history::capture_tx(&mut tx, &ctx.db, "restore", None, &current).await
    {
        tracing::warn!(db = %ctx.db, error = %err, "schema history capture (outgoing) failed");
    }
    let touched =
        crate::ddl::reconcile_schema_destructive(&mut tx, &ctx.db, &current, &target).await?;
    // Persist the target blob (same shape as push/migrate tails).
    let schema_json = serde_json::to_value(&target).map_err(|e| {
        tracing::error!(db = %ctx.db, error = %e, "failed to serialize schema");
        RtDbError::internal("failed to serialize schema")
    })?;
    let schema_name = crate::ddl::pg_schema(&ctx.db);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{schema_name}\".meta (key, value) VALUES ('schema', $1) \
         ON CONFLICT (key) DO UPDATE SET value = excluded.value"
    )))
    .bind(schema_json)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    ctx.schemas.put(&ctx.db, target.clone()).await;
    // ARC-004: cross-replica schema-cache invalidation (same as push).
    if ctx.multi_instance {
        crate::notify::publish_schema_changed(&ctx.read_pool, &ctx.instance_id, &ctx.db).await;
    }

    // Capture the incoming (target) state so the latest history row == live schema.
    if let Err(err) =
        crate::schema_history::capture(&ctx.pool, &ctx.db, "restore", None, &target).await
    {
        tracing::warn!(db = %ctx.db, error = %err, "schema history capture (incoming) failed");
    }

    // Re-evaluate subscriptions: dropped tables/columns invalidate their subs.
    // Table-level re-run (no per-doc `doc_values`) — the safe over-approximation
    // for a shape change, same as `handle_migrate`. Routed through `publish_taps`
    // with `docop_taps=false`: restore is pure DDL, no DocOps are produced, so
    // the op-feed/audit/webhook taps are skipped — but the exception is now
    // visible at the call site rather than hidden by a direct `fan_out` call,
    // and a future change to the tap sequence stays consistent across handlers.
    let write_set = WriteSet {
        tables: touched.into_iter().collect(),
        ..Default::default()
    };
    publish_taps(ctx, &target, &write_set, None, "restore", false, false).await;

    Ok(target_version)
}
