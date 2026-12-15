//! Per-database resource-quota infrastructure (ENH-011).
//!
//! `UsageCache` is the storage-measurement + cache foundation that the
//! transport-layer enforcement points (Tasks 6 and 7) call into. It mirrors
//! the Arc-shared-state pattern of `image::TransformCache` / `HotConfig`:
//! cheap to clone (one `Arc`), lock-free over the async size query, and kept
//! current three ways: a per-db background warmer (`committer::run_quota_warmer`,
//! ARC-004), a stale-read on the hot path (`enforce`), and an eager post-commit
//! refresh.
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::db::now_ms;
use crate::error::RtDbError;

#[derive(Clone, Copy, Debug)]
pub struct StorageUsage {
    pub bytes: u64,
    pub computed_at_ms: i64,
}

/// Per-db storage-usage cache. Read on every growing write; kept current by a
/// per-db background warmer + a post-commit refresh, and stale-read by `enforce`
/// on the committer hot path so the serialized write turn never blocks on a
/// `pg_total_relation_size` scan (ARC-004). Mirrors the Arc-shared-state pattern
/// of `image::TransformCache` / `HotConfig`.
#[derive(Clone)]
pub struct UsageCache {
    // RwLock: read-lock for the hot lookup, write-lock only for the brief
    // insert after the async size query completes (never held across .await).
    inner: Arc<RwLock<HashMap<String, StorageUsage>>>,
    // RT-005: per-db upload serialization. An upload's quota check reads a
    // baseline sampled at handler start plus its own running bytes — two
    // overlapping uploads each sample the same pre-commit baseline and
    // neither sees the other's bytes (the in-flight counter idea fails
    // because a fast upload can complete and release before another's
    // checks), so quota-tracked uploads serialize on this per-db lock
    // instead. Arc<tokio Mutex>: the lock is HELD across the streamed body
    // (needs async), and entries live for the process like the usage cache.
    upload_locks: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
}

impl Default for UsageCache {
    fn default() -> Self {
        Self::new()
    }
}

impl UsageCache {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            upload_locks: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// The per-db upload lock for `db`: quota-tracked uploads hold it across
    /// the whole streamed body, so a baseline sampled after acquisition
    /// includes every byte any quota-tracked upload committed before it.
    pub fn upload_lock(&self, db: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.upload_locks.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(db.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Cached bytes if an entry exists and is younger than `ttl_secs`, else None.
    pub fn fresh(&self, db: &str, ttl_secs: u64) -> Option<u64> {
        let now = now_ms();
        // unwrap_or_else(into_inner) over .unwrap(): the only way this lock can
        // be poisoned is if a panic occurred inside the (tiny, panic-free)
        // critical section in store/evict. Recovering the inner value preserves
        // the cache across a panic elsewhere in the program instead of
        // propagating a second panic on the next read (QA-007). The data is
        // plain HashMap entries — never an inconsistent half-update.
        let map = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let u = map.get(db)?;
        if (now - u.computed_at_ms) < (ttl_secs as i64) {
            Some(u.bytes)
        } else {
            None
        }
    }

    /// Live on-disk size of one db's user data — schema-defined document tables
    /// plus blob tables (`storage` + `storage_chunks`; heap + indexes + TOAST) —
    /// all engine bookkeeping excluded. The excluded set is every engine-created
    /// ordinary relation: `meta`, `mutations`, `mutation_cache_v2`,
    /// `scheduled_txns`, `schema_history`, `workflows`, and the change log
    /// (`changes` + `change_head`). The change log is bounded by its own
    /// row-count retention (`change_log::DEFAULT_MAX_ROWS`), so excluding it
    /// from the byte quota does not unbound disk; charging it here would
    /// double-charge document data against a UI figure that excludes it
    /// (the-cube b8d4af5: HTTP 507 at 2 GiB while admin stats reported 1 GiB).
    /// Reads `pg_total_relation_size` — sub-millisecond. Schema name is
    /// `$1`-bound (no interpolation).
    pub async fn measure(pool: &PgPool, db: &str) -> Result<u64, RtDbError> {
        let mut conn = pool.acquire().await?;
        Self::measure_on(&mut conn, db).await
    }

    /// [`Self::measure`] on a caller's open transaction. Relation sizes are
    /// physical, so only the connection that wrote the rows sees them before
    /// commit — a pool measurement would miss the transaction's own work.
    pub async fn measure_in(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        db: &str,
    ) -> Result<u64, RtDbError> {
        Self::measure_on(tx, db).await
    }

    async fn measure_on(conn: &mut sqlx::PgConnection, db: &str) -> Result<u64, RtDbError> {
        let schema = crate::ddl::pg_schema(db);
        // RT-005: blobs count LOGICAL bytes (`SUM(size)` — the same basis the
        // file listing reports), not `pg_total_relation_size`. The disk-size
        // proxy undercounts TOAST-compressed chunks (a compressible 400 KB
        // blob occupies ~140 KB on disk), so an upload stream whose checks
        // read the cached baseline saw ~3x too little and let sequential
        // uploads blow past the cap. Doc tables keep the disk-size basis
        // (no per-row logical size column; `changes`/`change_head` are
        // engine bookkeeping, excluded below either way).
        let blob_bytes: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COALESCE(SUM(size), 0)::bigint FROM \"{schema}\".storage"
        )))
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| {
            tracing::error!(db = %db, error = %e, "measure db blob bytes failed");
            RtDbError::internal("failed to measure storage")
        })?;
        let doc_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind = 'r' \
               AND c.relname NOT IN ('meta','mutations','mutation_cache_v2','scheduled_txns','schema_history',\
                                     'workflows','changes','change_head','storage','storage_chunks')",
        )
        .bind(&schema)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| {
            // SEC-002: the sqlx error text can name schemas/roles/relations.
            // Log it; return a fixed message to the caller.
            tracing::error!(db = %db, error = %e, "measure db storage failed");
            RtDbError::internal("failed to measure storage")
        })?;
        // The `storage` table itself (metadata rows, ~150 B each) stays in the
        // doc-side disk sum's place; counting its relation size would
        // double-count nothing but keeps small overhead — excluded above,
        // its metadata rows are negligible against SUM(size).
        Ok((blob_bytes.max(0) + doc_bytes.max(0)) as u64)
    }

    pub fn store(&self, db: &str, bytes: u64) {
        // See `fresh` for the unwrap_or_else(into_inner) rationale (QA-007).
        let mut map = self.inner.write().unwrap_or_else(|e| e.into_inner());
        map.insert(
            db.to_string(),
            StorageUsage {
                bytes,
                computed_at_ms: now_ms(),
            },
        );
    }

    pub fn evict(&self, db: &str) {
        // See `fresh` for the unwrap_or_else(into_inner) rationale (QA-007).
        let mut map = self.inner.write().unwrap_or_else(|e| e.into_inner());
        map.remove(db);
    }

    /// Current usage: fresh cache hit, else a live measure (then cached).
    pub async fn current_usage(
        &self,
        pool: &PgPool,
        db: &str,
        ttl_secs: u64,
    ) -> Result<u64, RtDbError> {
        if let Some(b) = self.fresh(db, ttl_secs) {
            return Ok(b);
        }
        let b = Self::measure(pool, db).await?;
        self.store(db, b);
        Ok(b)
    }

    /// Pure in-memory read of the last cached reading for `db`, regardless of
    /// age (no TTL check, no DB query). `None` only on a true cold start —
    /// before any reading has been taken. This is the hot-path primitive
    /// `enforce` stale-reads so the serialized committer turn never blocks on
    /// `pg_total_relation_size` (ARC-004). Contrast `fresh`, which returns
    /// `None` once a reading is older than the TTL and is what the
    /// measure-on-miss paths (`current_usage` / the upload route) key on.
    pub fn cached_usage(&self, db: &str) -> Option<u64> {
        // See `fresh` for the unwrap_or_else(into_inner) rationale (QA-007).
        let map = self.inner.read().unwrap_or_else(|e| e.into_inner());
        map.get(db).map(|u| u.bytes)
    }

    /// Enforce a storage cap (0 = unlimited) on the committer critical path.
    ///
    /// **Best-effort stale-read (ARC-004):** when any cached reading exists —
    /// fresh *or* stale — it is used directly and no DB query runs, so a warm
    /// db's serialized write turn never stalls on `pg_total_relation_size`. A
    /// per-db background warmer (`committer::run_quota_warmer`) plus the
    /// post-commit refresh keep the reading current, so a stale read is
    /// bounded-stale, never unbounded. The upload route calls `current_usage`
    /// (TTL-bounded, measure-on-miss) directly when it needs the exact figure.
    ///
    /// The single remaining inline `measure` is the true cold start: the first
    /// enforce on a db that has no reading yet (server boot / db create, before
    /// the warmer has ticked). That is a one-time warmup, not the recurring
    /// per-TTL-window stall ARC-004 removed. Returns the usage so a caller can
    /// reason about headroom (the committer arms ignore it).
    pub async fn enforce(&self, pool: &PgPool, db: &str, cap: u64) -> Result<u64, RtDbError> {
        if cap == 0 {
            return Ok(0);
        }
        // Stale-read: any entry, regardless of age, avoids a hot-path measure.
        if let Some(usage) = self.cached_usage(db) {
            if usage >= cap {
                return Err(RtDbError::quota_exceeded(format!(
                    "storage for db '{db}' is {usage} bytes, limit is {cap}"
                )));
            }
            return Ok(usage);
        }
        // Cold start: no reading yet — measure once to seed + enforce accurately.
        let usage = Self::measure(pool, db).await?;
        self.store(db, usage);
        if usage >= cap {
            return Err(RtDbError::quota_exceeded(format!(
                "storage for db '{db}' is {usage} bytes, limit is {cap}"
            )));
        }
        Ok(usage)
    }

    /// Best-effort post-commit refresh (re-measure + cache).
    pub async fn refresh(&self, pool: &PgPool, db: &str) -> Result<(), RtDbError> {
        self.store(db, Self::measure(pool, db).await?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_returns_none_when_empty() {
        assert!(UsageCache::new().fresh("db1", 60).is_none());
    }

    #[test]
    fn store_then_fresh_within_ttl() {
        let c = UsageCache::new();
        c.store("db1", 12345);
        assert_eq!(c.fresh("db1", 60), Some(12345));
    }

    #[test]
    fn fresh_returns_none_when_stale() {
        let c = UsageCache::new();
        c.inner.write().unwrap().insert(
            "db1".to_string(),
            StorageUsage {
                bytes: 999,
                computed_at_ms: now_ms() - 120_000,
            },
        );
        assert!(c.fresh("db1", 60).is_none());
    }

    #[test]
    fn evict_drops_entry() {
        let c = UsageCache::new();
        c.store("db1", 1);
        c.evict("db1");
        assert!(c.fresh("db1", 60).is_none());
    }

    #[test]
    fn cached_usage_none_when_empty() {
        assert!(UsageCache::new().cached_usage("db1").is_none());
    }

    #[test]
    fn cached_usage_returns_fresh_entry() {
        let c = UsageCache::new();
        c.store("db1", 12345);
        assert_eq!(c.cached_usage("db1"), Some(12345));
    }

    // ARC-004: the hot-path stale-read primitive. An entry older than the TTL
    // must still be returned by `cached_usage` (so `enforce` uses it and does
    // NOT re-measure), even though `fresh` returns `None` for the same entry —
    // that `None` is exactly what the old inline-measure path keyed on. This
    // contrast is the behavior delta ARC-004 introduced.
    #[test]
    fn cached_usage_returns_stale_entry_that_fresh_evicts() {
        let c = UsageCache::new();
        c.inner.write().unwrap().insert(
            "db1".to_string(),
            StorageUsage {
                bytes: 9999,
                computed_at_ms: now_ms() - 120_000,
            },
        );
        assert_eq!(c.fresh("db1", 60), None); // older than TTL
        assert_eq!(c.cached_usage("db1"), Some(9999)); // but enforce still uses it
    }
}
