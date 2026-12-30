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
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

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
    // only for the brief insert after the async size query completes (never
    // held across .await).
    inner: Arc<RwLock<HashMap<String, StorageUsage>>>,
    // RT-125: the cross-replica subscription-count registry. Owned here so
    // the committer arms and the per-process `SubHeartbeat` task both reach it
    // through the `Arc<UsageCache>`.
    sub_registry: Arc<SubRegistry>,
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
            sub_registry: Arc::new(SubRegistry::new()),
        }
    }

    /// The cross-replica per-db subscription registry (RT-125). Shared by the
    /// subscribe arm (check + publish) and the per-process [`SubHeartbeat`] task.
    pub fn sub_registry(&self) -> &Arc<SubRegistry> {
        &self.sub_registry
    }

    /// Baseline "bytes already stored" for the upload route's incremental
    /// quota check (`baseline + running > cap`). Single-instance: the
    /// TTL-cached `current_usage` (unchanged). Multi-instance (RT-126): the
    /// per-process cache cannot see another replica's committed uploads, so
    /// the baseline is always a fresh `SUM(size)` measure; the reading is
    /// still stored so sibling readers (stats, committer `enforce`) benefit.
    /// This figure only rejects early: the upload's finalize transaction
    /// re-measures under the exclusive quiesce key before it commits.
    pub async fn upload_baseline(
        &self,
        pool: &PgPool,
        db: &str,
        ttl_secs: u64,
        multi_instance: bool,
    ) -> Result<u64, RtDbError> {
        if multi_instance {
            // RT-126: a sibling replica's committed bytes are invisible to
            // this process's cache, so the baseline is always a fresh
            // SUM(size) measure (stored for sibling readers; see the method
            // doc).
            let b = Self::measure(pool, db).await?;
            self.store(db, b);
            Ok(b)
        } else {
            self.current_usage(pool, db, ttl_secs).await
        }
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

/// Window after which another instance's registry row stops counting toward
/// the global subscription cap. [`SubHeartbeat::run`] beats at least every
/// 60 s on every replica, owner or not, so a healthy replica refreshes well
/// inside this window. A clean stop deletes its rows; a killed replica's row
/// ages out of the sums, so its successor counts it for up to this long.
const SUB_REGISTRY_STALE_MS: i64 = 180_000;

/// Rows this much older than the stale window are garbage (a dead instance's
/// leftovers); the heartbeat's beat opportunistically deletes them.
const SUB_REGISTRY_GC_MS: i64 = 24 * 60 * 60 * 1000;

/// Cross-replica per-db subscription-count registry (RT-125). Under
/// `RTDB_MULTI_INSTANCE` the `maxSubsPerDb` cap must be db-global, but
/// subscriptions are registered on whichever replica holds the socket and
/// never aggregated — so each replica publishes its own local count into one
/// shared Postgres table, and every cap check sums the other instances'
/// fresh rows. Rows for `db` live in the instance-global `rtdb` schema (same
/// home as `storage_index`); the table is created lazily on first use and
/// the writes are two small indexed statements, not document-table work.
#[derive(Clone)]
pub struct SubRegistry {
    // Arc so `UsageCache` stays `Clone`; set once the CREATE TABLE has run in
    // this process.
    ensured: Arc<OnceLock<()>>,
}

impl Default for SubRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SubRegistry {
    pub fn new() -> Self {
        Self {
            ensured: Arc::new(OnceLock::new()),
        }
    }

    /// One `CREATE TABLE IF NOT EXISTS` per process (the schema `rtdb` itself
    /// is bootstrapped at server start; this only adds the registry table).
    async fn ensure_table(&self, pool: &PgPool) -> Result<(), RtDbError> {
        if self.ensured.get().is_some() {
            return Ok(());
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS rtdb.sub_registry (\
             instance_id text NOT NULL, \
             db_name text NOT NULL, \
             subs integer NOT NULL, \
             heartbeat_ms bigint NOT NULL, \
             PRIMARY KEY (instance_id, db_name))",
        )
        .execute(pool)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "sub_registry: create table failed");
            RtDbError::internal("failed to ensure sub_registry table")
        })?;
        let _ = self.ensured.set(());
        Ok(())
    }

    /// Upsert this instance's row for `db` with the current local count and a
    /// fresh heartbeat. Called from the subscribe arm (before the cap check
    /// with the unchanged local count, and after a successful register with
    /// the new one) and from the per-process [`SubHeartbeat`] task.
    pub async fn publish(
        &self,
        pool: &PgPool,
        instance_id: &str,
        db: &str,
        subs: usize,
    ) -> Result<(), RtDbError> {
        self.ensure_table(pool).await?;
        sqlx::query(
            "INSERT INTO rtdb.sub_registry (instance_id, db_name, subs, heartbeat_ms) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (instance_id, db_name) DO UPDATE \
             SET subs = EXCLUDED.subs, heartbeat_ms = EXCLUDED.heartbeat_ms",
        )
        .bind(instance_id)
        .bind(db)
        .bind(subs as i32)
        .bind(now_ms())
        .execute(pool)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "sub_registry: publish failed");
            RtDbError::internal("failed to publish subscription count")
        })?;
        Ok(())
    }

    /// Sum of the OTHER instances' fresh rows for `db`. Our own row is
    /// excluded by `instance_id <> $1` (the caller counts its local
    /// subscriptions in memory, which is always more current than the row);
    /// rows past the stale window are ignored so a dead replica's count does
    /// not pin the cap.
    pub async fn others_count(
        &self,
        pool: &PgPool,
        instance_id: &str,
        db: &str,
    ) -> Result<i64, RtDbError> {
        self.ensure_table(pool).await?;
        let cutoff = now_ms() - SUB_REGISTRY_STALE_MS;
        let n: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(subs), 0)::bigint FROM rtdb.sub_registry \
             WHERE db_name = $1 AND instance_id <> $2 AND heartbeat_ms > $3",
        )
        .bind(db)
        .bind(instance_id)
        .bind(cutoff)
        .fetch_one(pool)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "sub_registry: others_count failed");
            RtDbError::internal("failed to read subscription registry")
        })?;
        Ok(n)
    }

    /// Deletes every row of `instance_id`: a stopping process's counts are
    /// gone with its sockets.
    pub async fn remove_instance(&self, pool: &PgPool, instance_id: &str) -> Result<(), RtDbError> {
        self.ensure_table(pool).await?;
        sqlx::query("DELETE FROM rtdb.sub_registry WHERE instance_id = $1")
            .bind(instance_id)
            .execute(pool)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "sub_registry: remove instance failed");
                RtDbError::internal("failed to remove subscription counts")
            })?;
        Ok(())
    }

    /// Opportunistic garbage collection of rows whose heartbeat died more
    /// than the 24 h registry GC window. Called once per pass of the
    /// per-process [`SubHeartbeat`] task so the tiny table never accumulates
    /// dead instances' rows.
    /// Delete-stale-by-heartbeat only: a live instance's row is never old
    /// enough to match, so no coordination is needed.
    pub async fn gc(&self, pool: &PgPool) -> Result<(), RtDbError> {
        self.ensure_table(pool).await?;
        sqlx::query("DELETE FROM rtdb.sub_registry WHERE heartbeat_ms < $1")
            .bind(now_ms() - SUB_REGISTRY_GC_MS)
            .execute(pool)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "sub_registry: gc failed");
                RtDbError::internal("failed to gc subscription registry")
            })?;
        Ok(())
    }
}

/// How long a stopping process waits to delete its registry rows.
const SUB_REGISTRY_REMOVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Rewrites this replica's registry rows from the in-memory local counts.
/// Multi-instance only: one task per process ([`SubHeartbeat::run`]), because
/// a replica holds subscriptions for databases it runs no pollers for.
pub struct SubHeartbeat {
    registry: Arc<SubRegistry>,
    subs: Arc<crate::subs::SubscriptionManager>,
    instance_id: String,
}

impl SubHeartbeat {
    pub fn new(
        registry: Arc<SubRegistry>,
        subs: Arc<crate::subs::SubscriptionManager>,
        instance_id: String,
    ) -> Self {
        Self {
            registry,
            subs,
            instance_id,
        }
    }

    /// Refresh this instance's row for `db` from the live local count, then
    /// GC dead rows. Best-effort: a failed beat logs and leaves the previous
    /// row (which ages out of other replicas' sums via the stale window
    /// rather than pinning a wrong count).
    pub async fn beat(&self, pool: &PgPool, db: &str) {
        self.publish_local(pool, db).await;
        self.gc(pool).await;
    }

    async fn publish_local(&self, pool: &PgPool, db: &str) {
        let local = self.subs.count_for_db(db).await;
        if let Err(e) = self
            .registry
            .publish(pool, &self.instance_id, db, local)
            .await
        {
            tracing::warn!(db = %db, error = %e, "sub_registry: heartbeat publish failed");
        }
    }

    async fn gc(&self, pool: &PgPool) {
        if let Err(e) = self.registry.gc(pool).await {
            tracing::warn!(error = %e, "sub_registry: heartbeat gc failed");
        }
    }

    /// Beats every `interval` for each database with a subscription shard,
    /// empty shards included so that a count that fell to 0 is published.
    /// When `token` is cancelled it stops beating and then deletes this
    /// instance's rows, so no later beat can write one again.
    pub(crate) async fn run(self, pool: PgPool, interval: Duration, token: CancellationToken) {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = token.cancelled() => break,
                _ = tick.tick() => {}
            }
            let dbs = match crate::db::list_databases(&pool).await {
                Ok(dbs) => dbs,
                Err(e) => {
                    tracing::warn!(error = %e, "sub_registry: heartbeat could not list databases");
                    continue;
                }
            };
            for db in dbs {
                if token.is_cancelled() {
                    break;
                }
                if self.subs.has_db(&db).await {
                    self.publish_local(&pool, &db).await;
                }
            }
            self.gc(&pool).await;
        }
        let remove = self.registry.remove_instance(&pool, &self.instance_id);
        match tokio::time::timeout(SUB_REGISTRY_REMOVE_TIMEOUT, remove).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(error = %e, "sub_registry: rows left behind on stop"),
            Err(_) => tracing::warn!("sub_registry: timed out removing rows on stop"),
        }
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
