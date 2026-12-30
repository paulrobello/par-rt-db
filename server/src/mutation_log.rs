//! Per-database mutation log + idempotency store. Append-only rows back the
//! op-feed replay window and the `Mutation-Id` dedup table (`store`/`seen` with
//! a hot-config TTL — see `config::HotConfig::idempotency_ttl_ms`).
//! `run_cleanup` is the per-db background task that trims old rows; like the
//! scheduler and reaper it self-terminates when its database is deleted, and it
//! writes only this side table — never document tables.
//!
//! `mutation_cache_v2` starts a new transient-cache generation for structured
//! authorization identities. Never import old `mutations` raw keys: arbitrary
//! old keys could equal new encoded tuples. Deploy all replicas together and
//! quiesce retries across upgrade, or accept possible retry double-application
//! during the configured TTL window (five minutes by default). Old cache rows
//! are not read by this generation; the legacy table is left untouched.

use serde_json::Value;
use sqlx::{AssertSqlSafe, PgPool};

use crate::db::{now_ms, validate_db_name};
use crate::ddl::{ensure_module_table, pg_schema};
use crate::error::RtDbError;

/// Default dedup TTL (5 min) — the env-seed default for
/// `HotConfig::idempotency_ttl_ms` (`RTDB_IDEMPOTENCY_TTL_MS`). The live value
/// used at the `store()` call site is read from hot config
/// (`ctx.hot.load().idempotency_ttl_ms`), not this constant.
pub const DEFAULT_DEDUP_TTL_MS: i64 = 5 * 60 * 1000;

/// Ensures the per-db mutation dedup table exists. Idempotent — safe to call
/// once per committer task startup, covering databases created before this
/// table existed (new databases get it from `db::create_database` instead).
pub async fn ensure_table(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    let schema = pg_schema(db);
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE TABLE IF NOT EXISTS \"{schema}\".mutation_cache_v2 (
            mut_id text PRIMARY KEY,
            result jsonb NOT NULL,
            expires_at bigint NOT NULL,
            payload_hash text
        )"
        ),
    )
    .await?;
    // IMP-004: the request fingerprint column postdates the table, so existing
    // databases need the additive ALTER. NULL rows predate the fingerprint
    // and replay as before (documented tolerance).
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".mutation_cache_v2 ADD COLUMN IF NOT EXISTS payload_hash text"
        ),
    )
    .await?;
    Ok(())
}

/// Looks up `mut_id` in `db`'s dedup table. `Some` means this exact mutation
/// already ran (and is still within its TTL) and its results should be replayed
/// as-is, with no re-execution and no fan-out. `None` means it's safe to
/// execute. Pure SELECT — no `DELETE` write-acquire on the hot path: ARC-007
/// moved physical cleanup to `run_cleanup` (spawned once per db by the
/// committer, sweeping at 60s). Expired rows are still filtered at read time
/// (`expires_at > now`) so a stale entry is treated as absent even before the
/// next cleanup sweep reclaims its space.
///
/// ENH-048: the client-facing mutate no longer calls this before its
/// transaction — `execute_txn_with_side`'s combined preamble statement reads
/// the same row (same `expires_at > now` filter) inside the write transaction,
/// so replay and freeze cost one round trip instead of three. This standalone
/// form remains for the other callers: the dedup tests, and the ARC-003 race
/// path in the Mutate arm that re-reads the cached result after a
/// `is_idempotency_replay` error.
/// The verdict of an idempotency-cache read (IMP-004): `Hit` replays the
/// stored results (fingerprint equal, or a pre-fingerprint legacy row whose
/// stored hash is NULL), `Mismatch` means the key is live under a DIFFERENT
/// payload and answering it would replay the wrong mutation, `Absent` means
/// the key is free.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdemLookup {
    Hit(Vec<Value>),
    Mismatch,
    Absent,
}

pub async fn check(
    pool: &PgPool,
    db: &str,
    mut_id: &str,
    payload_hash: &str,
) -> Result<IdemLookup, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);

    let row: Option<(Value, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT result, payload_hash FROM \"{schema}\".mutation_cache_v2 \
         WHERE mut_id = $1 AND expires_at > $2"
    )))
    .bind(mut_id)
    .bind(now_ms())
    .fetch_optional(pool)
    .await?;

    match row {
        Some((value, stored_hash)) => {
            // IMP-004: a stored NULL hash predates the fingerprint column —
            // replay it (the first post-upgrade reuse under that key keeps
            // the pre-upgrade semantics rather than manufacturing a
            // mismatch).
            if stored_hash.is_some() && stored_hash.as_deref() != Some(payload_hash) {
                return Ok(IdemLookup::Mismatch);
            }
            let results: Vec<Value> = serde_json::from_value(value).map_err(|err| {
                tracing::error!(error = %err, db, mut_id, "failed to deserialize cached mutation result");
                RtDbError::internal("failed to read cached mutation result")
            })?;
            Ok(IdemLookup::Hit(results))
        }
        None => Ok(IdemLookup::Absent),
    }
}

/// Deletes `db`'s expired dedup entries. Called only by the per-db background
/// cleanup task spawned in `committer::Committers::channel_for` (ARC-007) —
/// not on the mutation hot path. At-least-once semantics: a row may briefly
/// outlive its `expires_at` until the next cleanup tick, which is harmless
/// (a replay after TTL merely re-reads a slightly-still-cached result).
/// Returns the number of rows deleted so the caller can back off when idle.
pub async fn cleanup_expired(pool: &PgPool, db: &str) -> Result<u64, RtDbError> {
    validate_db_name(db)?;
    // A quiesced database is a cutover barrier: maintenance deletions pause
    // alongside document writes (change-log trimming rides this sweep too).
    // `Ok(0)` reads as idle to the caller, so the loop just backs off.
    if crate::db::is_quiesced(pool, db).await? {
        return Ok(0);
    }
    let schema = pg_schema(db);
    let now = now_ms();
    let res = sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".mutation_cache_v2 WHERE expires_at < $1"
    )))
    .bind(now)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Periodic background loop that drains expired dedup rows for one database.
/// Spawns alongside `scheduler::run_scheduler` per db (see
/// `committer::Committers::channel_for`). Exits when the committer channel
/// closes — same lifecycle signal the scheduler uses (`committer_tx.closed()`
/// resolves when the per-db committer task, the sole `Receiver` owner, dies)
/// — so a dying committer task takes its cleanup task with it and the next
/// request respawns both.
///
/// ARC-102: after a sweep that deletes zero rows, backs off to
/// `CLEANUP_INTERVAL_IDLE` (5 min). On an idle db the dedup table is empty and
/// a DELETE every 60s is pure overhead. Any sweep that deletes rows resets the
/// cadence to `CLEANUP_INTERVAL` (60s). Expired rows are still filtered at
/// read time (`check` adds `expires_at > now`), so delaying physical cleanup
/// does not affect correctness.
pub async fn run_cleanup(
    pool: PgPool,
    db: String,
    hot: std::sync::Arc<arc_swap::ArcSwap<crate::config::HotConfig>>,
    committer_tx: tokio::sync::mpsc::Sender<crate::committer::CommitterRequest>,
) {
    // Re-use the table-ensure idempotently so a database created before this
    // table existed (or a schema where the table was dropped) is covered.
    if let Err(err) = ensure_table(&pool, &db).await {
        tracing::error!(db = %db, error = %err, "mutation_log cleanup: ensure_table failed");
    }
    let mut interval = CLEANUP_INTERVAL;
    loop {
        tokio::select! {
            _ = tokio::time::sleep(interval) => {
                // The change-feed trim rides this loop (same lifecycle, same
                // idle-backoff economics); the max-rows value is read live so
                // a `PATCH /admin/config` takes effect on the next sweep.
                let max_rows = retention_rows(hot.load().change_log_max_rows);
                let trimmed = match crate::change_log::trim_expired(&pool, &db, max_rows).await {
                    Ok(n) => n,
                    Err(err) => {
                        if matches!(crate::db::database_exists(&pool, &db).await, Ok(false)) {
                            tracing::info!(db = %db, "mutation_log cleanup: database removed, exiting");
                            return;
                        }
                        tracing::warn!(db = %db, error = %err, "change_log trim failed");
                        0
                    }
                };
                match cleanup_expired(&pool, &db).await {
                    Ok(deleted) => {
                        // ARC-102: back off when nothing was deleted; reset when
                        // rows were reclaimed (the db is actively deduping or
                        // trimming). Both sweeps feed the backoff — the old
                        // shape ignored the trim, so a busy db without
                        // idempotency keys would have trimmed only every 5 min.
                        interval = if deleted == 0 && trimmed == 0 {
                            CLEANUP_INTERVAL_IDLE
                        } else {
                            CLEANUP_INTERVAL
                        };
                    }
                    Err(err) => {
                        if matches!(crate::db::database_exists(&pool, &db).await, Ok(false)) {
                            tracing::info!(db = %db, "mutation_log cleanup: database removed, exiting");
                            return;
                        }
                        tracing::warn!(db = %db, error = %err, "mutation_log cleanup failed");
                    }
                }
            }
            _ = committer_tx.closed() => {
                tracing::debug!(db = %db, "mutation_log cleanup: committer channel closed, exiting");
                return;
            }
        }
    }
}

/// The change-log row cap as the trim's `bigint`, saturating: a wrapped
/// negative cap would delete the whole log.
pub fn retention_rows(rows: usize) -> i64 {
    i64::try_from(rows).unwrap_or(i64::MAX)
}

/// How often `run_cleanup` sweeps expired dedup rows for one database.
const CLEANUP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Backoff interval after a sweep that deleted zero rows (ARC-102). An idle
/// db's dedup table is empty; sweeping every 60s wastes one query per minute
/// per idle db. Expired rows are filtered at read time regardless, so a 5-min
/// cleanup cadence does not affect correctness.
const CLEANUP_INTERVAL_IDLE: std::time::Duration = std::time::Duration::from_secs(300);

/// Transaction-scoped variant of [`store`] (ARC-003): inserts the dedup row on
/// the SAME connection/transaction as the document writes, so "committed" and
/// "deduplicated" become atomic — a crash between the two can no longer leave a
/// committed write that a takeover resubmit re-applies. An expired row for the
/// key is deleted first, matching `check`'s read-time `expires_at > now` filter
/// (an expired entry is treated as absent). Returns `true` when the row was
/// inserted (first execution), `false` when a still-live row for `mut_id`
/// exists (`ON CONFLICT DO NOTHING` skipped the insert — a concurrent or
/// previous execution committed under this key and the caller must roll back
/// and replay instead of double-applying).
pub async fn store_on(
    conn: &mut sqlx::PgConnection,
    db: &str,
    mut_id: &str,
    payload_hash: &str,
    results: &[Value],
    ttl_ms: i64,
) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let now = now_ms();
    let expires_at = now.saturating_add(ttl_ms);
    let value = serde_json::to_value(results).map_err(|err| {
        tracing::error!(error = %err, db, mut_id, "failed to serialize mutation result for caching");
        RtDbError::internal("failed to cache mutation result")
    })?;

    // An expired row is semantically absent to `check`; clear it so the insert
    // below is not blocked by a stale key. Same transaction — atomic.
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".mutation_cache_v2 WHERE mut_id = $1 AND expires_at <= $2"
    )))
    .bind(mut_id)
    .bind(now)
    .execute(&mut *conn)
    .await?;

    let row: Option<(String,)> = sqlx::query_as(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".mutation_cache_v2 (mut_id, result, expires_at, payload_hash) VALUES ($1, $2, $3, $4)
         ON CONFLICT (mut_id) DO NOTHING
         RETURNING mut_id"
    )))
    .bind(mut_id)
    .bind(value)
    .bind(expires_at)
    .bind(payload_hash)
    .fetch_optional(conn)
    .await?;
    Ok(row.is_some())
}

/// Caches `results` under `mut_id` for `ttl_ms`. Uses `ON CONFLICT DO NOTHING`
/// as a safety net only — the per-db committer already serializes every
/// mutation for `db`, so two concurrent stores of the same `mut_id` cannot
/// actually happen.
#[allow(clippy::too_many_arguments)]
pub async fn store(
    pool: &PgPool,
    db: &str,
    mut_id: &str,
    payload_hash: &str,
    results: &[Value],
    ttl_ms: i64,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let expires_at = now_ms().saturating_add(ttl_ms);
    let value = serde_json::to_value(results).map_err(|err| {
        tracing::error!(error = %err, db, mut_id, "failed to serialize mutation result for caching");
        RtDbError::internal("failed to cache mutation result")
    })?;

    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".mutation_cache_v2 (mut_id, result, expires_at, payload_hash) VALUES ($1, $2, $3, $4)
         ON CONFLICT (mut_id) DO NOTHING"
    )))
    .bind(mut_id)
    .bind(value)
    .bind(expires_at)
    .bind(payload_hash)
    .execute(pool)
    .await?;
    Ok(())
}
