use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use rtdb_server::config::HotConfig;
use rtdb_server::merge::MergeScope;
use rtdb_server::schema::SchemaDef;
use rtdb_server::{
    AppState,
    config::{Config, OAuthConfig},
    db, ddl,
};

use sqlx::postgres::PgPoolOptions;
use tokio::sync::Semaphore;

const TEST_POOL_MAX_CONNECTIONS: u32 = 1;
const TEST_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(1);
/// ARC-008: sqlx's 30s default acquire timeout is too tight for the shared dev
/// Postgres under a full-suite run (the known `oauth_test` PoolTimedOut flake:
/// a test-state pool holds one connection, and under host+DB contention a
/// single checkout can outlive 30s). 60s turns that spurious hard failure into
/// a slow-but-green acquire; a genuinely stuck query still fails, just later.
pub(crate) const TEST_POOL_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(60);
/// ARC-008: per-binary ceiling on concurrent test-state setups (pool connect +
/// `db::bootstrap`). Every `test_state*` call opens a fresh pool and runs
/// bootstrap DDL; with the default test-thread parallelism that is a burst of
/// simultaneous connections against the Postgres this binary shares with other
/// worktrees and agents. Serializing the setup phase past this many in flight
/// smooths that burst without serializing the tests themselves (assertions
/// still run full-parallel; only construction waits).
const TEST_SETUP_CEILING: usize = 8;

static SETUP_SEMAPHORE: Semaphore = Semaphore::const_new(TEST_SETUP_CEILING);

/// Build a fresh, deliberately bounded pool for a single test `AppState`.
///
/// Each call creates an independent pool: test runtimes must never share a
/// pool because its background tasks are runtime-bound. A one-connection
/// ceiling and short idle timeout limit detached test-state pools in the
/// consolidated integration binary without changing the Postgres server
/// limit.
pub async fn test_pool(database_url: &str) -> sqlx::Result<sqlx::PgPool> {
    connect_pool(database_url, TEST_POOL_MAX_CONNECTIONS).await
}

async fn connect_pool(database_url: &str, max_connections: u32) -> sqlx::Result<sqlx::PgPool> {
    let build = || {
        PgPoolOptions::new()
            .max_connections(max_connections)
            .idle_timeout(TEST_POOL_IDLE_TIMEOUT)
            .acquire_timeout(TEST_POOL_ACQUIRE_TIMEOUT)
    };
    match build().connect(database_url).await {
        Err(sqlx::Error::PoolTimedOut) => build().connect(database_url).await,
        result => result,
    }
}

/// Build a fresh pool for multiple `multi_instance` states sharing it.
///
/// Callers provide the smallest bound required by their listener topology.
pub async fn test_shared_pool(
    database_url: &str,
    max_connections: u32,
) -> sqlx::Result<sqlx::PgPool> {
    connect_pool(database_url, max_connections).await
}

/// Limit simultaneous setup against the Postgres shared by all test runtimes.
/// Bootstrap errors are not retried: its public error envelope deliberately
/// hides the underlying sqlx error, so retrying it would mask unrelated faults.
pub async fn connect_and_bootstrap(
    database_url: &str,
) -> Result<sqlx::PgPool, rtdb_server::error::RtDbError> {
    let _permit = SETUP_SEMAPHORE
        .acquire()
        .await
        .expect("setup semaphore open");
    let pool = test_pool(database_url).await?;
    db::bootstrap(&pool).await?;
    Ok(pool)
}

/// Like [`connect_and_bootstrap`] but with an explicit connection ceiling, for
/// tests whose scenario needs more than the single-connection default (e.g.
/// `schema_collision_test`: the pool must survive 2 DDL-held connections while
/// ordinary traffic flows). Honors the same setup semaphore.
pub async fn connect_and_bootstrap_pooled(
    database_url: &str,
    max_connections: u32,
) -> Result<sqlx::PgPool, rtdb_server::error::RtDbError> {
    let _permit = SETUP_SEMAPHORE
        .acquire()
        .await
        .expect("setup semaphore open");
    let pool = connect_pool(database_url, max_connections).await?;
    db::bootstrap(&pool).await?;
    Ok(pool)
}
#[allow(dead_code)]
pub mod cluster;
#[allow(dead_code)]
pub mod routes;
#[allow(unused_imports)]
pub use cluster::{Cluster, Replica, ReplicaId};
use tokio::sync::mpsc::{self, UnboundedSender};

/// Cluster-wide advisory-lock key serializing every test process that
/// touches the global single-row `rtdb_config` table (id = 1). Arbitrary but
/// stable.
pub const RTDB_CONFIG_ADVISORY_KEY: i64 = 0x5254_4442_0000_0001;

/// Serializes tests that touch the global single-row `rtdb_config` table
/// (id = 1): every multi-instance replica boot wipes it
/// (`cluster::replica_state`), and the hot-config tests patch and poll it.
/// That row is shared across the whole dev Postgres, so without this guard
/// two such tests running in parallel race — one test's `DELETE` lands in
/// another's window between its `PATCH` and the peer replica's reload, or
/// between the `DELETE` and a following `load_hot` assertion. Per-db test
/// isolation doesn't help here because `rtdb_config` is global (not per test
/// db).
///
/// The guard is a cluster-wide advisory lock held on a dedicated connection,
/// not a process-local `tokio::sync::Mutex`: nextest runs each test in its
/// own process, where a process-local mutex serializes nothing. Nor is the
/// lock taken on the shared test pool — `test_pool` allows ONE connection
/// (`TEST_POOL_MAX_CONNECTIONS`), so a transaction held for the whole body
/// starves the test's own queries. Dropping the dedicated connection closes
/// it, which releases the lock; a crashed test process releases it the same
/// way.
pub async fn rtdb_config_guard() -> anyhow::Result<sqlx::PgConnection> {
    use sqlx::Connection as _;
    let mut conn = sqlx::postgres::PgConnection::connect(&test_config().database_url).await?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(RTDB_CONFIG_ADVISORY_KEY)
        .execute(&mut conn)
        .await?;
    Ok(conn)
}

/// ARC-009: RAII guard that stops an `AppState`'s background tasks (the
/// PgListener loops, rate-limit sweep, forward listener/sweeper, and —
/// via `abort` — the presence flush task; see `BackgroundTasks` in `lib.rs`)
/// when it drops.
///
/// `spawn_app` below detaches the router's server task via `tokio::spawn`
/// without ever joining it, so a bare `Arc<AppState>` returned from
/// `test_state()` et al. is kept alive by that detached task for the rest of
/// the TEST BINARY's life — `AppState`'s own fields never see their last
/// reference drop at test end, so a `Drop` impl on `AppState` itself would
/// not fire until the binary exits. This guard sidesteps that: it holds an
/// `Arc<BackgroundTasks>` clone (obtained via `background_guard`, `Arc`-
/// independent of `AppState`), so dropping it stops the listener loops (and
/// their Postgres connections) at test end regardless of how long the
/// detached server task lives.
///
/// Not wired into `test_state()`/`spawn_app` automatically: doing so would
/// require changing their return type, which would ripple across the ~54
/// files under `tests/*.rs` (consolidated into ONE binary — see
/// `tests/main.rs`) that already call `test_state_with_*(...).await` and
/// `spawn_app(state)` expecting a plain `Arc<AppState>`. A test that wants
/// deterministic background-task teardown opts in:
/// ```ignore
/// let state = test_state_with_presence().await;
/// let _bg = common::background_guard(&state);
/// let addr = spawn_app(state.clone()).await;
/// ```
pub struct BackgroundGuard(Arc<rtdb_server::BackgroundTasks>);

impl Drop for BackgroundGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Build a [`BackgroundGuard`] for `state`. See its docs for why this is an
/// opt-in helper rather than automatic.
pub fn background_guard(state: &AppState) -> BackgroundGuard {
    BackgroundGuard(state.background.clone())
}

/// A replica id for a multi-instance test, unique to THIS process.
///
/// The Stage 2/3/4 NOTIFY channels (`rtdb_ops`, `rtdb_write_sets`,
/// `rtdb_presence`, `rtdb_write_fwd`, `rtdb_write_replies`) are fleet-global:
/// every replica sharing a Postgres receives every payload and filters it by
/// instance id alone. Tests share one Postgres across concurrent `cargo test`
/// processes and across worktrees, so a hardcoded literal makes a second
/// process's replica answer to the first's identity — and both filters then
/// misfire. The op-feed/presence listeners self-dedupe by id, so a peer's
/// notification is discarded as "our own"; worse, `forward::spool_claim_reply`
/// claims a reply with `WHERE … target = $2` on the id, so the wrong process
/// can win the atomic `DELETE … RETURNING` for a forwarded write's reply. The
/// rightful origin never resolves its oneshot, times out into a lease takeover
/// it should not have attempted, and surfaces CONFLICT for a write the owner
/// already committed (the ambiguity documented in
/// `docs/superpowers/specs/2026-08-22-multi-instance-stage4-design.md`).
///
/// The suffix is minted once per process, not per call: a replica's identity
/// must stay stable for its whole life, since the ownership lease and the
/// forwarder's pending-request map are keyed by it. `label` is preserved as a
/// prefix so failures still name the replica the test meant.
pub fn unique_instance_id(label: &str) -> String {
    static SUFFIX: OnceLock<String> = OnceLock::new();
    let suffix = SUFFIX.get_or_init(|| uuid::Uuid::now_v7().simple().to_string());
    format!("{label}-{suffix}")
}

thread_local! {
    /// The databases this test thread created. `merge_users` from a state built
    /// on this thread walks only these.
    static OWN_DBS: Arc<Mutex<BTreeSet<String>>> = Arc::default();
}

/// Lets this test's merges walk `name`. `fresh_db` and `wrap_test_db` already
/// call it; only a database registered without them needs it.
pub fn include_in_merges(name: &str) {
    OWN_DBS.with(|dbs| {
        dbs.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_string());
    });
}

pub fn test_config() -> Config {
    Config {
        merge_scope: OWN_DBS.with(|dbs| MergeScope::limited_to(dbs.clone())),
        port: 0,
        admin_key: "test-admin-key".into(),
        public_url: "http://localhost:0".into(),
        oauth: OAuthConfig::default(),
        max_affected_docs: 100,
        static_dir: None,
        pool_max_connections: 75,
        schema_cache_max_entries: 1024,
        slow_query_ms: 0,
        slow_query_capacity: 200,
        slow_query_log_params: false,
        audit_log_enabled: false,
        audit_log_retention_days: 0,
        oauth_login_csrf: true,
        webhooks_enabled: false,
        webhook_allow_http: false,
        subs_verify_skip_every: 0,
        ttl_sweep_interval_secs: 60,
        ttl_batch: 5000,
        presence_enabled: false,
        presence_max_state_bytes: 1024,
        presence_max_room_size: 100,
        presence_max_rooms_per_conn: 32,
        presence_max_room_bytes: 256,
        presence_broadcast_interval_ms: 50,
        presence_update_limit_per_sec: 20,
        presence_max_ttl_ms: 300_000,
        presence_beat_interval_ms: 5000,
        presence_beat_timeout_ms: 15000,
        auth_anonymous_enabled: false,
        anonymous_session_ttl_days: 1,
        quota_cache_ttl_secs: 60,
        db_idle_reclaim_secs: 0,
        wake_sweep_interval_secs: 0,
        cookie_secure: false,
        trusted_proxy: false,
        shutdown_drain_ms: 30_000,
        otel_enabled: false,
        otel_endpoint: String::new(),
        otel_service_name: String::new(),
        otel_sample_ratio: 0.0,
        limits: rtdb_server::config::LimitsConfig {
            exact: false,
            sync_ms: 1000,
            storage_per_ip_rpm: 0,
            anonymous_per_ip_rpm: 0,
            admin_per_ip_rpm: 0,
            oauth_begin_per_ip_rpm: 0,
            rate_limit_exempt_dbs: Vec::new(),
        },
        storage: rtdb_server::config::StorageConfig {
            require_signed_urls: rtdb_server::config::SignedUrlsScope::Off,
            share_grants_enabled: false,
            image: rtdb_server::config::ImageTransformConfig {
                enabled: true,
                max_dim: 2048,
                max_pixels: 25_000_000,
                cache_bytes: 256 * 1024 * 1024,
                concurrency: 4,
                default_quality: 80,
            },
        },
        backup: rtdb_server::config::BackupConfig {
            enabled: false,
            cron: "0 3 * * *".into(),
            dir: "./backups".into(),
            retention: 7,
        },
        multi_instance: rtdb_server::config::MultiInstanceConfig {
            enabled: false,
            instance_id: None,
            forward_timeout_ms: 5000,
            forward_concurrency: 64,
        },
        database_url: std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into()),
        ..Default::default()
    }
}

/// Hot-config seed for tests: mirrors the pre-split `test_config` defaults, so
/// the existing CORS/origin tests (which rely on `http://localhost:5173` being
/// allowed) keep passing now that origins live behind `state.runtime.hot`.
pub fn test_hot() -> HotConfig {
    HotConfig {
        allowed_origins: vec!["http://localhost:5173".into()],
        session_ttl_days: 30,
        max_file_size: 50 * 1024 * 1024,
        idempotency_ttl_ms: rtdb_server::mutation_log::DEFAULT_DEDUP_TTL_MS,
        max_tables_per_db: 0,
        max_storage_bytes_per_db: 0,
        max_subs_per_db: 0,
        change_log_max_rows: rtdb_server::change_log::DEFAULT_MAX_ROWS,
        per_token_rpm: 0,
        per_db_rpm: 0,
    }
}

pub async fn test_state() -> Arc<AppState> {
    let pool = connect_and_bootstrap(&test_config().database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, test_config(), test_hot())
}

/// Like `test_state` but with non-zero HTTP rate-limit ceilings. Used by
/// `tests/rate_limit_test.rs` to exercise the per-token and per-db fixed-window
/// limiter without touching env vars: the limiter reads `state.runtime.hot`,
/// so the ceilings are set on the hot seed before constructing AppState.
///
/// The limiter counts per wall-clock minute, so a test whose calls straddle a
/// minute gets a fresh allowance. Near the end of one, this waits for the next.
pub async fn test_state_with_rate_limits(per_token_rpm: u32, per_db_rpm: u32) -> Arc<AppState> {
    const HEADROOM_MS: i64 = 5_000;
    let left = 60_000 - rtdb_server::db::now_ms() % 60_000;
    if left < HEADROOM_MS {
        tokio::time::sleep(std::time::Duration::from_millis(left as u64)).await;
    }
    let config = test_config();
    let mut hot = test_hot();
    hot.per_token_rpm = per_token_rpm;
    hot.per_db_rpm = per_db_rpm;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, hot)
}

/// Like `test_state_with_rate_limits` but also names `exempt_dbs` on the
/// boot-pinned `LimitsConfig` — the per-db capacity exemption
/// (`RTDB_RATE_LIMIT_EXEMPT_DBS`) reads `state.config.limits`, not hot
/// config, so it must be set before AppState is built.
pub async fn test_state_with_rate_limit_exemptions(
    per_token_rpm: u32,
    per_db_rpm: u32,
    exempt_dbs: Vec<String>,
) -> Arc<AppState> {
    let mut config = test_config();
    config.limits.rate_limit_exempt_dbs = exempt_dbs;
    let mut hot = test_hot();
    hot.per_token_rpm = per_token_rpm;
    hot.per_db_rpm = per_db_rpm;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, hot)
}

/// Like `test_state` but with `audit_log_enabled = true` and the
/// `rtdb.audit_log` table ensured. Used by `tests/audit_test.rs` to exercise
/// the durable audit log end-to-end without touching env vars. Mirrors the
/// `test_state_with_rate_limits` override pattern.
pub async fn test_state_with_audit() -> Arc<AppState> {
    let mut config = test_config();
    config.audit_log_enabled = true;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    db::ensure_audit_table(&pool)
        .await
        .expect("ensure rtdb.audit_log");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with the slow-query log enabled: `slow_query_ms` set
/// to `ms` (so a query slower than that lands in the log) and
/// `slow_query_log_params` set to `log_params`. Used by
/// `tests/query_introspect_test.rs` to exercise the slow-query log end-to-end
/// without touching env vars. Mirrors the `test_state_with_*` pattern.
pub async fn test_state_with_slow_queries(ms: u64, log_params: bool) -> Arc<AppState> {
    let mut config = test_config();
    config.slow_query_ms = ms;
    config.slow_query_log_params = log_params;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state_with_require_signed_urls` but scoped to `dbs` only.
pub async fn test_state_with_signed_only_dbs(dbs: &[&str]) -> Arc<AppState> {
    let mut config = test_config();
    config.storage.require_signed_urls = rtdb_server::config::SignedUrlsScope::Databases(
        dbs.iter().map(|d| d.to_string()).collect(),
    );
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with `storage.require_signed_urls = true`. Used by
/// `tests/storage_signed_url_test.rs` (SEC-113) to exercise require-signature
/// mode without touching env vars. Mirrors the `test_state_with_*` pattern.
pub async fn test_state_with_require_signed_urls() -> Arc<AppState> {
    let mut config = test_config();
    config.storage.require_signed_urls = rtdb_server::config::SignedUrlsScope::All;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with the image-transform kill switch off
/// (`RTDB_IMAGE_TRANSFORMS_ENABLED=false`). Used by
/// `tests/storage_signed_url_test.rs` to prove a signature minted for a render
/// does not widen into a full-resolution serve once transforms are disabled.
pub async fn test_state_with_transforms_disabled() -> Arc<AppState> {
    let mut config = test_config();
    config.storage.image.enabled = false;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with `storage.share_grants_enabled = true`. Used by
/// `tests/share_grants_test.rs` to exercise the per-row public share grants
/// end-to-end without touching env vars. Mirrors the `test_state_with_*`
/// pattern.
pub async fn test_state_with_share_grants() -> Arc<AppState> {
    let mut config = test_config();
    config.storage.share_grants_enabled = true;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with `webhooks_enabled = true` and the
/// `rtdb.webhooks` / `rtdb.webhook_deliveries` tables ensured. Used by
/// `tests/webhook_test.rs` to exercise the registry end-to-end without touching
/// env vars. Mirrors the `test_state_with_audit` override pattern.
pub async fn test_state_with_webhooks() -> Arc<AppState> {
    let mut config = test_config();
    config.webhooks_enabled = true;
    // The webhook SSRF dev-escape hatch (SEC-001) is on in tests so the
    // registration validator lets the e2e test point at a local 127.0.0.1
    // axum receiver over http. Production keeps the default (false).
    config.webhook_allow_http = true;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    db::ensure_webhooks_tables(&pool)
        .await
        .expect("ensure rtdb.webhooks tables");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with subscription skip-verification on at `every`
/// (1 = verify EVERY skip). Used by `tests/sub_invalidation_test.rs` to run the
/// invalidation soundness matrix in verified mode: every skip is shadow-checked
/// against a real re-run, so `subsMissedPushesTotal` must stay 0. Mirrors the
/// `test_state_with_audit` override pattern.
pub async fn test_state_with_skip_verification(every: u64) -> Arc<AppState> {
    let mut config = test_config();
    config.subs_verify_skip_every = every;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with the TTL reaper's per-db sweep interval overridden
/// to `secs` (default is 60s). Used by `tests/ttl_test.rs` reaper tests so a
/// sweep lands within the test's poll window. The reaper only acts on tables
/// that declare `ttl`, so the shorter cadence is harmless for other tables.
/// Mirrors the `test_state_with_rate_limits` override pattern.
pub async fn test_state_with_ttl_sweep(secs: u64) -> Arc<AppState> {
    let mut config = test_config();
    config.ttl_sweep_interval_secs = secs;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with idle-database reclamation enabled at `secs`
/// (default is 0 = disabled). Used by `tests/idle_reclaim_test.rs` so the
/// reclamation sweep + `Committers::reclaim_idle_once` act within the test's
/// window. Mirrors the `test_state_with_ttl_sweep` override pattern.
pub async fn test_state_with_idle_reclaim(secs: u64) -> Arc<AppState> {
    let mut config = test_config();
    config.db_idle_reclaim_secs = secs;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with `backup.dir` overridden. Used by ENH-002 Task 3's
/// `/admin/backup` trigger test to point at a tempdir — so the spawned `pg_dump`
/// (which calls `tokio::fs::create_dir_all` on `backup.dir` before running) does
/// not pollute the default `./backups` and break the parallel
/// `admin_list_backups_returns_empty_when_dir_missing` test, which asserts that
/// dir does not exist. Mirrors the `test_state_with_*` override pattern.
pub async fn test_state_with_backup_dir(dir: String) -> Arc<AppState> {
    let mut config = test_config();
    config.backup.dir = dir;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state_with_ttl_sweep` but ALSO enables the durable audit log and
/// webhook registry (ensuring their tables), so a reaper delete can be asserted
/// to publish through all four tap sites with `source = "ttl"`. Combines
/// `test_state_with_audit` + `test_state_with_webhooks` + the sweep override.
/// Used by `tests/ttl_test.rs`'s audit/webhook coverage test.
pub async fn test_state_with_ttl_audit_webhooks(secs: u64) -> Arc<AppState> {
    let mut config = test_config();
    config.ttl_sweep_interval_secs = secs;
    config.audit_log_enabled = true;
    config.webhooks_enabled = true;
    // Match `test_state_with_webhooks`: SSRF dev-escape hatch on so the test
    // can register an http webhook pointing at example.com (SEC-001).
    config.webhook_allow_http = true;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    db::ensure_audit_table(&pool)
        .await
        .expect("ensure rtdb.audit_log");
    db::ensure_webhooks_tables(&pool)
        .await
        .expect("ensure rtdb.webhooks tables");
    AppState::new(pool, config, test_hot())
}

/// Like `test_state` but with `presence_enabled = true` and
/// `presence_broadcast_interval_ms = 0` so the flush task spins continuously
/// (broadcasts dirty rooms as fast as possible). Tests can ALSO call
/// `state.realtime.presence.flush_once().await` directly to force a
/// deterministic snapshot between actions. Mirrors the
/// `test_state_with_audit` override pattern.
pub async fn test_state_with_presence() -> Arc<AppState> {
    let mut config = test_config();
    config.presence_enabled = true;
    config.presence_broadcast_interval_ms = 0;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    AppState::new(pool, config, test_hot())
}

/// A DELETE helper, mirroring `admin_get`/`admin_post`. Used by webhook CRUD
/// tests.
pub async fn admin_delete(addr: SocketAddr, path: &str) -> reqwest::Response {
    reqwest::Client::new()
        .delete(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await
        .expect("send admin request")
}

/// A PUT helper, mirroring `admin_post`/`admin_delete`. Used by webhook edit
/// tests.
pub async fn admin_put(addr: SocketAddr, path: &str, body: serde_json::Value) -> reqwest::Response {
    reqwest::Client::new()
        .put(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&body)
        .send()
        .await
        .expect("send admin request")
}

pub async fn spawn_app(state: Arc<AppState>) -> SocketAddr {
    spawn_app_with_timeouts(
        state,
        rtdb_server::serve::HEADER_READ_TIMEOUT,
        rtdb_server::serve::BODY_IDLE_TIMEOUT,
    )
    .await
}

/// [`spawn_app`] with the header-read and body-idle bounds a test chooses.
pub async fn spawn_app_with_timeouts(
    state: Arc<AppState>,
    header_read: Duration,
    body_idle: Duration,
) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("read local addr");
    // ARC-009: this server task is never joined and outlives the test's own
    // `state` variable (it holds the last `Arc<AppState>` clone for the rest
    // of the test binary's life), so it is what actually leaks the state's
    // background listeners in tests that don't call `background_guard`.
    // Tracking its handle here at least lets `background_guard`/`cancel`/
    // `shutdown` stop the HTTP server itself, not just the listener loops.
    let background = state.background.clone();
    // The same loop `main.rs` runs; it provides `ConnectInfo<SocketAddr>`,
    // which `serve_public_handler` needs (per-IP storage rate limit).
    let serve = rtdb_server::serve::serve(
        listener,
        rtdb_server::build_router_with_body_timeout(state, body_idle),
        header_read,
        std::future::pending(),
    );
    background.track(tokio::spawn(async move {
        let _ = serve.await;
    }));
    addr
}

pub fn kanban_schema_json() -> serde_json::Value {
    serde_json::json!({"tables":{
      "projects":{
        "fields":{
          "name":{"type":"string"},
          "description":{"type":"optional","inner":{"type":"string"}},
          "status":{"type":"union","variants":[
            {"type":"literal","value":"active"},{"type":"literal","value":"paused"},
            {"type":"literal","value":"dormant"},{"type":"literal","value":"archived"}]},
          "tags":{"type":"array","element":{"type":"string"}},
          "updatedAt":{"type":"number"}},
        "indexes":[{"name":"by_name","fields":["name"]},{"name":"by_status","fields":["status"]}]},
      "workItems":{
        "fields":{
          "projectId":{"type":"id","table":"projects"},
          "title":{"type":"string"},
          "status":{"type":"union","variants":[
            {"type":"literal","value":"backlog"},{"type":"literal","value":"in_progress"},
            {"type":"literal","value":"blocked"},{"type":"literal","value":"done"}]},
          "order":{"type":"number"},
          "completedAt":{"type":"optional","inner":{"type":"number"}}},
        "indexes":[{"name":"by_project","fields":["projectId"]},
                   {"name":"by_status","fields":["status"]},
                   {"name":"by_project_and_status","fields":["projectId","status"]},
                   {"name":"by_project_and_order","fields":["projectId","order"]},
                   {"name":"by_project_status_order","fields":["projectId","status","order"]}]}
    }})
}

pub async fn fresh_db(state: &Arc<AppState>) -> TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create fresh database");

    let schema: SchemaDef =
        serde_json::from_value(kanban_schema_json()).expect("parse kanban schema fixture");
    ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("push kanban schema");

    ensure_cleanup_worker(&state.config.database_url);
    include_in_merges(&name);
    TestDb(name)
}

/// A queued teardown: the database name plus the counter of the thread that
/// dropped the `TestDb`, which the worker decrements once the drop finished.
type DropJob = (String, Arc<AtomicUsize>);

/// Queue handle minted once per process by `ensure_cleanup_worker`; `TestDb`'s
/// `Drop` sends its job here. The worker lives for the whole process, so a
/// thread that exits never stops another thread's drops from being cleaned up
/// (plain `cargo test` runs many test threads in one process).
static CLEANUP_TX: OnceLock<UnboundedSender<DropJob>> = OnceLock::new();

/// How long a thread waits at exit for its own queued drops. A database that
/// stopped answering must not hang the test process; what is left stays leaked
/// for `make dev-db-clean`.
const CLEANUP_DRAIN_WAIT: Duration = Duration::from_secs(30);

thread_local! {
    /// Drops this thread queued and the worker has not finished yet. The
    /// destructor waits for it to reach zero when the thread exits, which
    /// under nextest (one process per test) is just before the process ends.
    /// The wait belongs there, not in `TestDb::drop`: blocking inside the
    /// drop would freeze the test's runtime while its server tasks still hold
    /// locks on the database, and the worker's drop takes the instance-wide
    /// bootstrap lock, so one stuck drop would stall every other test's
    /// database creation.
    static PENDING_DROPS: PendingDrops = PendingDrops(Arc::new(AtomicUsize::new(0)));
}

struct PendingDrops(Arc<AtomicUsize>);

impl Drop for PendingDrops {
    fn drop(&mut self) {
        let deadline = Instant::now() + CLEANUP_DRAIN_WAIT;
        while self.0.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let left = self.0.load(Ordering::Acquire);
        if left > 0 {
            eprintln!(
                "test-db cleanup: {left} drop(s) unfinished after {CLEANUP_DRAIN_WAIT:?}; they stay leaked for make dev-db-clean"
            );
        }
    }
}

/// A par-rt-db database created for a test. `Drop` queues teardown (DROP
/// SCHEMA + registry deletes via `db::drop_database`) on a dedicated worker
/// thread that owns its own runtime + pool, independent of the test's
/// current-thread runtime. The queueing thread waits for its own drops when it
/// exits (`PENDING_DROPS`), so the teardown finishes even though nextest ends
/// the test's process as soon as the test returns.
/// Behaves like a string via `Deref`/`AsRef`/`Display`.
#[derive(Debug)]
pub struct TestDb(pub String);

impl TestDb {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Serialize as a string so `serde_json::json!({"db": db, ...})` works without
/// an explicit `.as_str()` at every call site — consistent with "behaves like a
/// string". RAII is unaffected: the `TestDb` retains its name and still drops.
impl serde::Serialize for TestDb {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0)
    }
}

impl std::ops::Deref for TestDb {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for TestDb {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for TestDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl Clone for TestDb {
    fn clone(&self) -> Self {
        TestDb(self.0.clone())
    }
}

impl From<TestDb> for String {
    fn from(mut t: TestDb) -> String {
        std::mem::take(&mut t.0)
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let name = std::mem::take(&mut self.0);
        // Skip when the name was already extracted (e.g. via `String::from`):
        // sending "" would queue a pointless `drop_database("")` that logs an error.
        if name.is_empty() {
            return;
        }
        let Some(tx) = CLEANUP_TX.get() else {
            eprintln!("test-db cleanup: no worker running, {name} stays leaked");
            return;
        };
        // `try_with` fails only while this thread's locals are being torn
        // down; that drop is then queued without a wait.
        let pending = PENDING_DROPS
            .try_with(|p| Arc::clone(&p.0))
            .unwrap_or_else(|_| Arc::new(AtomicUsize::new(0)));
        pending.fetch_add(1, Ordering::AcqRel);
        if tx.send((name, Arc::clone(&pending))).is_err() {
            pending.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Wrap a database name created outside `fresh_db` (e.g. an inline
/// `db::create_database` call that pushes a custom schema instead of the kanban
/// fixture) in a `TestDb` so its `Drop` schedules cleanup. Ensures the worker
/// is running first — idempotent, so safe to call even if `fresh_db` or
/// `test_state` already initialized it. Use when a test cannot use `fresh_db`
/// because it needs a non-kanban schema or a bare (schema-less) database.
pub fn wrap_test_db(name: String) -> TestDb {
    ensure_cleanup_worker(&test_config().database_url);
    include_in_merges(&name);
    TestDb(name)
}

/// Lazily spawn the cleanup worker once per process on its own OS thread, with
/// its own runtime + pool built from `database_url`. Idempotent: the second and
/// later calls are no-ops. The worker owns its own `tokio::runtime::Runtime`
/// and `PgPool` so it survives the test's current-thread runtime shutting down
/// at return; each queueing thread then waits for its own drops at exit
/// (`PENDING_DROPS`).
pub fn ensure_cleanup_worker(database_url: &str) {
    CLEANUP_TX.get_or_init(|| {
        let (tx, mut rx) = mpsc::unbounded_channel::<DropJob>();
        let url = database_url.to_string();
        std::thread::spawn(move || {
            let rt = match tokio::runtime::Runtime::new() {
                Ok(rt) => rt,
                Err(e) => {
                    eprintln!("test-db cleanup worker: runtime build failed: {e}");
                    return;
                }
            };
            rt.block_on(async move {
                let pool = match sqlx::postgres::PgPoolOptions::new()
                    .max_connections(4)
                    .connect(&url)
                    .await
                {
                    Ok(p) => p,
                    Err(e) => {
                        eprintln!("test-db cleanup worker: connect failed: {e}");
                        return;
                    }
                };
                while let Some((name, pending)) = rx.recv().await {
                    let pool = pool.clone();
                    tokio::spawn(async move {
                        if let Err(e) = db::drop_database(&pool, &name).await {
                            eprintln!("test-db cleanup: drop {name} failed: {e}");
                        }
                        pending.fetch_sub(1, Ordering::AcqRel);
                    });
                }
            });
        });
        tx
    });
}

pub async fn admin_post(
    addr: SocketAddr,
    path: &str,
    body: serde_json::Value,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&body)
        .send()
        .await
        .expect("send admin request")
}

pub async fn admin_get(addr: SocketAddr, path: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await
        .expect("send admin request")
}

pub async fn admin_post_raw(addr: SocketAddr, path: &str, body: String) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .body(body)
        .send()
        .await
        .expect("send admin request")
}

/// Seeds a real `rtdb_auth.users` + `rtdb_auth.sessions` row for `user_id` /
/// `email` and returns a bearer session token that `resolve_bearer` maps to
/// `Principal::User { user_id, .. }`. Caller must allowlist `email` for the
/// target db separately. Distinct `user_id`s produce distinct `github_id`s
/// (the `users` table enforces uniqueness) via a stable hash of the id, so two
/// calls with different ids never collide. Mirrors `oauth_test.rs`'s direct
/// seed (column names / `sha256_hex` / `now_ms` / `random_token`).
pub async fn mint_user_session(pool: &sqlx::PgPool, user_id: &str, email: &str) -> String {
    // Stable distinct github_id per user_id: sha256 of the id gives distinct
    // bytes; 15 hex nibbles = 60 bits, always non-negative and under i64::MAX
    // (same approach oauth_test uses with random_token, but deterministic).
    let github_id: i64 =
        i64::from_str_radix(&db::sha256_hex(user_id)[..15], 16).expect("parse hex as i64");
    let now = db::now_ms();
    // ON CONFLICT (id) DO NOTHING so a second call with the same `user_id`
    // (e.g. to seed a second session for the same user) reuses the existing
    // row instead of colliding on users_pkey. Existing callers use distinct
    // ids per call, so the conflict branch never fires for them.
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, github_id, login, email, created_at) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(user_id)
    .bind(github_id)
    .bind(email)
    .bind(email)
    .bind(now)
    .execute(pool)
    .await
    .expect("insert rtdb_auth.users row");

    let token = db::random_token();
    let hash = db::sha256_hex(&token);
    sqlx::query(
        "INSERT INTO rtdb_auth.sessions (token_hash, user_id, expires_at, created_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&hash)
    .bind(user_id)
    .bind(now + 31 * 86_400 * 1_000)
    .bind(now)
    .execute(pool)
    .await
    .expect("insert rtdb_auth.sessions row");

    token
}

/// Poll `pred` every 25ms until it returns `true` or `timeout` elapses.
/// Returns `true` if the condition was observed, `false` on timeout.
///
/// Prefer this over `sleep(N)` + assert whenever a test is waiting on an
/// asynchronous condition (a background task landing a write, a scheduled
/// job firing) rather than deliberately advancing a TTL/interval.
pub async fn wait_until<F, Fut>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    const POLL_INTERVAL: Duration = Duration::from_millis(25);
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}
