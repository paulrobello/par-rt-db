//! In-memory fixed-window HTTP rate limiter. One noisy app on a multi-db
//! instance can otherwise starve the others by saturating the committer /
//! connection pool with one-shot HTTP requests. Boot-configurable RPM ceilings
//! (0 = unlimited, the default) cap requests per machine token and per database;
//! OAuth sessions, which carry no machine-token identity, are rate-limited per-db
//! only.
//!
//! Shared by HTTP (`check_http_rate_limits`) and the reactive WS handler: the
//! `Mutate` and `Subscribe` arms call `evaluate` after re-authorizing and, on a
//! denial, reply with a typed `RATE_LIMITED` error (`MutateErr`/`SubscribeErr`)
//! carrying `retryAfter` — the connection stays open. The WS handler's separate
//! per-connection frame cap (`ws.rs::ConnRateLimiter`, 200 msgs/10s) is a coarse
//! flood valve that closes the socket and is independent of this limiter.
//!
//! Algorithm: a fixed window per `RateKey` keyed by the wall-clock minute
//! (`secs_since_epoch / 60`). A burst at the minute boundary can momentarily
//! exceed the limit by up to one window's worth (the boundary case is
//! acceptable for v1 — predictable and cheap). The map is hard-bounded at
//! `MAX_BUCKETS` entries: on insert at the cap, expired buckets (older than the
//! current minute) are reclaimed first; if still at the cap, an arbitrary entry
//! is evicted so the new key can be tracked (SEC-112). This bounds memory in
//! the face of a varying-key flood, which the per-IP public route is exposed
//! to — `client_ip_key` (CF-Connecting-IP preferred, rightmost XFF fallback)
//! makes spoofing hard, but a real distributed flood can still surface many
//! distinct legitimate-looking keys.
//!
//! ARC-007: in multi-instance mode (`RateLimiter::new_pg`), the default is
//! *approximate* — each replica counts locally and reconciles with
//! `rtdb_auth.rate_counters` every `RTDB_RATE_LIMIT_SYNC_MS` (default 1000ms)
//! instead of paying a synchronous UPSERT on every request (`check_pg`, still
//! available via `RTDB_RATE_LIMIT_EXACT=true`). Overshoot is bounded by
//! roughly `(number of replicas) x (one sync window)` of extra allowance: in
//! the worst case, every replica can independently admit up to the full
//! configured limit before its next flush reconciles the shared count, so a
//! `limit_rpm` ceiling can transiently be exceeded by close to
//! `(replica_count - 1) x limit_rpm` within one sync window, converging back
//! to the exact ceiling within two sync windows (one to report, one to
//! propagate). The failure mode is always over-admission, never
//! under-admission: a request is never denied below the configured limit.
use std::collections::HashMap;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

/// Test-only pinned clock (`test-support` feature): when non-zero,
/// [`now_secs`] returns this value instead of the wall clock, so the fixed
/// minute buckets stay put no matter where a test run crosses a wall-clock
/// minute boundary (the flake that hit `rate_limit_test` twice in CI). 0
/// means the wall clock.
#[cfg(any(test, feature = "test-support"))]
static TEST_NOW_SECS: AtomicU64 = AtomicU64::new(0);

/// Pins the limiter's clock at `secs` (seconds since the epoch). Integration
/// tests pin to a mid-minute second and hold the returned guard, whose Drop
/// restores the wall clock.
#[cfg(any(test, feature = "test-support"))]
pub fn pin_rate_limit_clock(secs: u64) {
    TEST_NOW_SECS.store(secs, Ordering::Relaxed);
}

/// Restores the wall clock. Prefer a Drop guard over calling this directly.
#[cfg(any(test, feature = "test-support"))]
pub fn unpin_rate_limit_clock() {
    TEST_NOW_SECS.store(0, Ordering::Relaxed);
}

/// The limiter's time source: the pinned test clock when set, else the wall
/// clock. Feeds the admission/decision paths (`check`, `check_approx`,
/// `check_pg`, `mark_idempotent`); the counter-sweep retention task keeps its
/// own wall-clock cutoff so a pinned admission clock never freezes cleanup.
fn now_secs() -> u64 {
    #[cfg(any(test, feature = "test-support"))]
    {
        let pinned = TEST_NOW_SECS.load(Ordering::Relaxed);
        if pinned != 0 {
            return pinned;
        }
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

use crate::AppState;
use crate::auth::Principal;
use crate::error::RtDbError;

/// Hard cap on the number of distinct keys the limiter tracks at once. At
/// ~24 bytes per entry this is roughly 2.4 MB; large enough that legitimate
/// per-token / per-db / per-IP working sets never notice, small enough that a
/// varying-key flood can't grow memory unboundedly. Reached only under attack
/// or a misconfigured client spraying tokens; on insert past the cap the limter
/// first sweeps stale (last-minute) entries, then evicts an arbitrary entry.
pub const MAX_BUCKETS: usize = 100_000;

/// Cadence of `run_counter_sweep`'s cross-replica `rate_counters` cleanup
/// (multi-instance mode only) — deletes minute buckets older than the
/// previous minute so the table stays bounded.
const RATE_SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// What the limiter is bucketing: a single machine token (per-token ceiling),
/// every request against one database (per-db ceiling shared across all
/// principals), or an unauthenticated caller's client IP. `String` is the
/// token id or db name respectively.
///
/// `Ip` carries a `route` alongside the address: without it, every per-IP
/// route (public storage serve, admin login, anonymous token mint) shares one
/// minute bucket, so cheap traffic on one route can exhaust the budget that
/// protects another — or, worse, mask a credential-stuffing burst behind
/// ordinary storage reads. The route is a `&'static str` chosen at the call
/// site, never caller-controlled.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub enum RateKey {
    Token(String),
    Db(String),
    Ip {
        route: &'static str,
        ip: String,
    },
    /// A machine token's budget on one named route, separate from the shared
    /// per-token data-plane ceiling (`Token`) so a capability route's own
    /// limit never draws down, or is drawn down by, the token's `/api/*`
    /// traffic. The route is a `&'static str` chosen at the call site.
    TokenRoute {
        route: &'static str,
        token_id: String,
    },
}

/// Outcome of a `RateLimiter::check`. `Denied` carries a `retry_after_secs`
/// hint for the `Retry-After` HTTP header: the seconds remaining in the current
/// minute bucket, so the client knows when one request's worth of budget frees
/// up. Always in `[1, 60]` since the bucket is minute-granular.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateDecision {
    Allowed,
    Denied { retry_after_secs: u32 },
}

/// Per-key state for the approximate multi-instance limiter (ARC-007).
/// Requests accumulate in `local_delta` between flushes; `last_seen_shared`
/// is the shared Postgres count as of the last successful flush for the
/// current minute `bucket`. `check_approx` denies once their sum reaches the
/// limit, so between flushes the local view can only ever *undercount* the
/// true shared total — it never denies a request the shared count would have
/// allowed, only (bounded-ly) admits some it would have denied.
#[derive(Debug, Clone, Copy, Default)]
struct ApproxEntry {
    bucket: u64,
    local_delta: u32,
    last_seen_shared: u32,
}

#[derive(Debug, Default)]
pub struct RateLimiter {
    /// `(minute_bucket, count_so_far)` per key. Guarded by a tokio Mutex — the
    /// critical section is a HashMap get/insert with no `.await` inside, but
    /// tokio matches the rest of this codebase's locking convention.
    inner: Mutex<HashMap<RateKey, (u64, u32)>>,
    /// ENH-022 Stage 4: when set (multi-instance only), checks go to
    /// `rtdb_auth.rate_counters` instead of the local map, so every replica
    /// shares one budget per key. `None` (single-instance, the default)
    /// never touches Postgres.
    pg: Option<sqlx::PgPool>,
    /// ARC-007: when `pg` is set, `true` keeps the pre-ARC-007 exact path
    /// (one synchronous UPSERT per checked request via `check_pg`); `false`
    /// (the default) uses the approximate local-counter path (`check_approx`)
    /// reconciled periodically by [`run_approx_flush`]. Meaningless when `pg`
    /// is `None`.
    exact: bool,
    /// ARC-007: per-key delta state for the approximate path. A
    /// `std::sync::Mutex`, not the async `inner` above — every use is
    /// synchronous, including the flush, which drains this under the lock
    /// into a `Vec` and releases it *before* the Postgres round trip so the
    /// lock is never held across an `.await`.
    approx: StdMutex<HashMap<RateKey, ApproxEntry>>,
    /// `(token id, idempotency key) -> minute bucket` of the current window's
    /// already-submitted mutates, backing [`RateLimiter::mark_idempotent`] /
    /// [`evaluate_mutate`]. Synchronous uses only, like `approx`; same
    /// one-bucket lifetime and SEC-112 eviction discipline as the counters.
    seen_idem: StdMutex<HashMap<(String, String), u64>>,
}

impl RateLimiter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Cross-process mode: counters live in Postgres (ENH-022 Stage 4, option
    /// B1 of docs/superpowers/specs/2026-08-22-multi-instance-stage4-design.md).
    /// `exact` selects `check_pg` (synchronous UPSERT per request) vs. the
    /// ARC-007 approximate local-counter path — see the `exact` field doc.
    pub fn new_pg(pool: sqlx::PgPool, exact: bool) -> Arc<Self> {
        Arc::new(Self {
            pg: Some(pool),
            exact,
            ..Default::default()
        })
    }

    /// Records one request against `key` and returns whether it was allowed
    /// under `limit_rpm`. `limit_rpm == 0` is the disabled case (always
    /// allowed, no map mutation) — the default, preserving today's behavior.
    pub async fn check(&self, key: RateKey, limit_rpm: u32) -> RateDecision {
        if limit_rpm == 0 {
            return RateDecision::Allowed;
        }
        if let Some(pool) = &self.pg {
            if self.exact {
                return check_pg(pool, &key, limit_rpm).await;
            }
            return self.check_approx(key, limit_rpm);
        }
        let now_secs = now_secs();
        let current_bucket = now_secs / 60;
        let mut map = self.inner.lock().await;
        match map.get_mut(&key) {
            Some((bucket, count)) if *bucket == current_bucket => {
                if *count < limit_rpm {
                    *count += 1;
                    RateDecision::Allowed
                } else {
                    // Seconds remaining in the current minute window — the
                    // earliest the next slot opens. `now_secs % 60` is in
                    // `[0, 59]`, so the subtraction lands in `[1, 60]`.
                    let retry_after_secs = 60 - (now_secs % 60) as u32;
                    RateDecision::Denied { retry_after_secs }
                }
            }
            _ => {
                // Different minute bucket, or first time we've seen this key:
                // reset/open with count = 1 for this request.
                if map.len() >= MAX_BUCKETS {
                    // SEC-112: cap map growth. First reclaim expired buckets
                    // (older minute than current — they'd be overwritten on
                    // next hit anyway). If still at the cap, evict an arbitrary
                    // entry so this new key can be tracked — favor strict
                    // accounting over allowing an untracked request, since the
                    // only way to hit the cap is a varying-key flood and we
                    // want every active attacker key to remain rate-limited.
                    map.retain(|_, (bucket, _)| *bucket >= current_bucket);
                    if map.len() >= MAX_BUCKETS
                        && let Some(stale_key) = map.keys().next().cloned()
                    {
                        map.remove(&stale_key);
                    }
                }
                map.insert(key, (current_bucket, 1));
                RateDecision::Allowed
            }
        }
    }

    /// Marks `(token id, idempotency key)` as submitted within the current
    /// wall-clock minute and returns whether it was already submitted this
    /// minute — i.e. this mutate is a replay of something this token recently
    /// sent (see [`evaluate_mutate`]). Entries live for one bucket like the
    /// counters; on insert at `MAX_BUCKETS`, expired entries are reclaimed
    /// first and an arbitrary entry is evicted if still at the cap (same
    /// SEC-112 reasoning as `check`: the key space is caller-controlled, so
    /// memory must stay bounded under a varying-key flood).
    pub fn mark_idempotent(&self, token_id: &str, idem_key: &str) -> bool {
        let now_secs = now_secs();
        let current_bucket = now_secs / 60;
        let pair = (token_id.to_string(), idem_key.to_string());
        let mut map = self.seen_idem.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(map.get(&pair), Some(bucket) if *bucket == current_bucket) {
            return true;
        }
        if !map.contains_key(&pair) && map.len() >= MAX_BUCKETS {
            map.retain(|_, bucket| *bucket >= current_bucket);
            if map.len() >= MAX_BUCKETS
                && let Some(stale_key) = map.keys().next().cloned()
            {
                map.remove(&stale_key);
            }
        }
        map.insert(pair, current_bucket);
        false
    }

    /// ARC-007 approximate path: deny once `local_delta + last_seen_shared`
    /// reaches `limit_rpm`, otherwise admit and bump `local_delta`. Purely
    /// local (no `.await`) — the shared count only moves via
    /// [`RateLimiter::flush_approx`]. Same `MAX_BUCKETS` eviction policy as
    /// the in-memory exact map (SEC-112): this map is exposed to the same
    /// varying-key-flood threat model.
    fn check_approx(&self, key: RateKey, limit_rpm: u32) -> RateDecision {
        let now_secs = now_secs();
        let current_bucket = now_secs / 60;
        let mut map = self.approx.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&key) && map.len() >= MAX_BUCKETS {
            // SEC-112-style bound: same eviction policy as the in-memory
            // exact map (see its doc for the threat model) — reclaim expired
            // buckets first, then drop an arbitrary entry if still at the cap.
            map.retain(|_, e: &mut ApproxEntry| e.bucket >= current_bucket);
            if map.len() >= MAX_BUCKETS
                && let Some(stale_key) = map.keys().next().cloned()
            {
                map.remove(&stale_key);
            }
        }
        let entry = map.entry(key).or_default();
        if entry.bucket != current_bucket {
            *entry = ApproxEntry {
                bucket: current_bucket,
                local_delta: 0,
                last_seen_shared: 0,
            };
        }
        let retry_after_secs = 60 - (now_secs % 60) as u32;
        let decision = approx_decision(
            entry.last_seen_shared,
            entry.local_delta,
            limit_rpm,
            retry_after_secs,
        );
        if decision == RateDecision::Allowed {
            entry.local_delta += 1;
        }
        decision
    }

    /// Drains every currently-tracked key into a `Vec`, zeroing its
    /// `local_delta` in place, then releases the lock before the Postgres
    /// round trip.
    /// One batched `INSERT ... SELECT FROM UNNEST(...) ON CONFLICT DO UPDATE
    /// SET count = count + EXCLUDED.count RETURNING key_type, key, count`
    /// applies every drained delta atomically per row; the `RETURNING` rows
    /// are then folded back into `last_seen_shared` (only for keys still on
    /// the same `bucket` as when they were drained — a key that rolled over
    /// to a new minute mid-flush must not have its fresh window contaminated
    /// by a stale count). A failed flush logs and drops the drained deltas:
    /// the local `check_approx` view undercounts the shared total until the
    /// next successful flush, which can only ever over-admit within the
    /// documented bound, never deny below the configured limit.
    async fn flush_approx(&self) {
        let Some(pool) = &self.pg else { return };
        // Every currently-tracked key is flushed each window, not only ones
        // with a nonzero `local_delta`: a replica that is quiet for one
        // window (delta 0) still needs its `last_seen_shared` refreshed from
        // any *other* replica's admissions on the same key, or its view of
        // that key would stay stale indefinitely instead of bounded to one
        // sync window. A zero-delta row is a no-op UPSERT (`count = count +
        // 0`) that still returns the current shared count via `RETURNING`.
        let drained: Vec<(RateKey, u64, u32)> = {
            let mut map = self.approx.lock().unwrap_or_else(|e| e.into_inner());
            map.iter_mut()
                .map(|(k, e)| {
                    let out = (k.clone(), e.bucket, e.local_delta);
                    e.local_delta = 0;
                    out
                })
                .collect()
        };
        if drained.is_empty() {
            return;
        }
        let mut key_types: Vec<String> = Vec::with_capacity(drained.len());
        let mut key_texts: Vec<String> = Vec::with_capacity(drained.len());
        let mut buckets: Vec<i64> = Vec::with_capacity(drained.len());
        let mut deltas: Vec<i32> = Vec::with_capacity(drained.len());
        let mut lookup: HashMap<(String, String), (RateKey, u64)> =
            HashMap::with_capacity(drained.len());
        for (key, bucket, delta) in &drained {
            let (kt, ktext) = key_type_text(key);
            lookup.insert((kt.clone(), ktext.clone()), (key.clone(), *bucket));
            key_types.push(kt);
            key_texts.push(ktext);
            buckets.push(*bucket as i64);
            deltas.push(*delta as i32);
        }
        let rows: Vec<(String, String, i64)> = match sqlx::query_as(
            "INSERT INTO rtdb_auth.rate_counters (key_type, key, minute_bucket, count) \
             SELECT * FROM UNNEST($1::text[], $2::text[], $3::bigint[], $4::int[]) \
             ON CONFLICT (key_type, key, minute_bucket) \
             DO UPDATE SET count = rtdb_auth.rate_counters.count + EXCLUDED.count \
             RETURNING key_type, key, count",
        )
        .bind(&key_types)
        .bind(&key_texts)
        .bind(&buckets)
        .bind(&deltas)
        .fetch_all(pool)
        .await
        {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!(error = %err, "rate limiter approx flush failed; deltas dropped");
                return;
            }
        };
        let mut map = self.approx.lock().unwrap_or_else(|e| e.into_inner());
        for (key_type, key_text, count) in rows {
            let Some((rate_key, flushed_bucket)) = lookup.get(&(key_type, key_text)) else {
                continue;
            };
            if let Some(entry) = map.get_mut(rate_key)
                && entry.bucket == *flushed_bucket
            {
                entry.last_seen_shared = u32::try_from(count).unwrap_or(u32::MAX);
            }
        }
    }
}

/// Pure ARC-007 deny/admit decision: allowed while
/// `last_seen_shared + local_delta < limit_rpm`, denied (with `retry_after_secs`,
/// computed by the caller from the wall clock) once their sum reaches the
/// limit. Factored out of `RateLimiter::check_approx` so the merge math is
/// unit-testable without the lock/clock plumbing.
fn approx_decision(
    last_seen_shared: u32,
    local_delta: u32,
    limit_rpm: u32,
    retry_after_secs: u32,
) -> RateDecision {
    let total = u64::from(last_seen_shared) + u64::from(local_delta);
    if total >= u64::from(limit_rpm) {
        RateDecision::Denied { retry_after_secs }
    } else {
        RateDecision::Allowed
    }
}

/// `(key_type, key_text)` for a `RateKey`, matching the
/// `rtdb_auth.rate_counters(key_type, key, ...)` schema. Shared by
/// `check_pg` and `RateLimiter::flush_approx` so both write the same
/// route-namespaced `Ip` text (SEC-005).
fn key_type_text(key: &RateKey) -> (String, String) {
    match key {
        RateKey::Token(t) => ("token".to_string(), t.clone()),
        RateKey::Db(d) => ("db".to_string(), d.clone()),
        RateKey::Ip { route, ip } => ("ip".to_string(), format!("{route}:{ip}")),
        RateKey::TokenRoute { route, token_id } => {
            ("token_route".to_string(), format!("{route}:{token_id}"))
        }
    }
}

/// ARC-007: background flush loop for the approximate multi-instance
/// limiter. Spawned only when `config.multi_instance && !config.rate_limit_exact`
/// (`lib.rs`), through `BackgroundTasks::spawn` like every other per-db loop,
/// so it is cancelled on shutdown along with the rest.
pub async fn run_approx_flush(limiter: Arc<RateLimiter>, sync_every: std::time::Duration) {
    loop {
        tokio::time::sleep(sync_every).await;
        limiter.flush_approx().await;
    }
}

/// Per-request HTTP rate-limit gate. Runs after `authorize` so an unauthorized
/// request never consumes rate-limit budget (a revoked token / wrong-db attempt
/// fails at `authorize` and never reaches this). Per-token applies only to
/// `Machine` principals — OAuth sessions have no machine-token identity and are
/// rate-limited per-db only, by design. Order is per-token then per-db: a
/// request that would blow either budget is denied with `RateLimited`.
/// Runs the per-token then per-db fixed-window checks in order, returning the
/// first denial (with its `retry_after_secs` hint) or `Allowed`. The per-token
/// check applies only to `Principal::Machine` (OAuth sessions have no
/// machine-token identity and skip straight to per-db). Shared by the HTTP
/// gate (`check_http_rate_limits`) and the WS `Mutate`/`Subscribe` arms.
/// ENH-022 Stage 4: periodic `rtdb_auth.rate_counters` cleanup — drops
/// minute buckets older than the previous minute, so the table stays bounded
/// at (active keys × 2) rows regardless of how long the instance runs.
/// Spawns only in multi-instance mode (`lib.rs`); errors log and retry on the
/// next tick rather than killing the task.
pub async fn run_counter_sweep(pool: sqlx::PgPool) {
    loop {
        let cutoff = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() / 60)
            .unwrap_or(0) as i64
            - 1;
        if let Err(err) =
            sqlx::query("DELETE FROM rtdb_auth.rate_counters WHERE minute_bucket < $1")
                .bind(cutoff)
                .execute(&pool)
                .await
        {
            tracing::warn!(error = %err, "rate counter sweep failed");
        }
        tokio::time::sleep(RATE_SWEEP_INTERVAL).await;
    }
}

/// The Postgres-backed `check` (multi-instance): one atomic UPSERT per request
/// — the increment, the comparison, and the window all live in one row of
/// `rtdb_auth.rate_counters`, which is what makes the configured ceiling exact
/// across every replica sharing the Postgres. A denied request still lands its
/// increment (the decision — `count <= limit` — is identical either way; the
/// row resets with the next minute bucket). Fail-open on a counter error: a
/// limiter outage must not take writes down with it (the flood valve the
/// limiter is would become its own outage).
async fn check_pg(pool: &sqlx::PgPool, key: &RateKey, limit_rpm: u32) -> RateDecision {
    let now_secs = now_secs();
    let current_bucket = now_secs / 60;
    let (key_type, key_text) = key_type_text(key);
    let count: i64 = match sqlx::query_scalar(
        "INSERT INTO rtdb_auth.rate_counters (key_type, key, minute_bucket, count) \
         VALUES ($1, $2, $3, 1) \
         ON CONFLICT (key_type, key, minute_bucket) \
         DO UPDATE SET count = rtdb_auth.rate_counters.count + 1 \
         RETURNING count",
    )
    .bind(key_type)
    .bind(&key_text)
    .bind(current_bucket as i64)
    .fetch_one(pool)
    .await
    {
        Ok(n) => n,
        Err(err) => {
            tracing::warn!(error = %err, "rate counter upsert failed; allowing");
            return RateDecision::Allowed;
        }
    };
    if count <= i64::from(limit_rpm) {
        RateDecision::Allowed
    } else {
        let retry_after_secs = 60 - (now_secs % 60) as u32;
        RateDecision::Denied { retry_after_secs }
    }
}

/// True when `db` is on the boot-pinned exemption list
/// (`LimitsConfig::rate_limit_exempt_dbs`, `RTDB_RATE_LIMIT_EXEMPT_DBS`):
/// every request against an exempt db skips both the per-token and the
/// per-db bucket. The per-IP abuse guards and the WS per-connection frame
/// cap never consult this — those protect the instance, not capacity budgets.
fn db_is_exempt(state: &AppState, db: &str) -> bool {
    state
        .config
        .limits
        .rate_limit_exempt_dbs
        .iter()
        .any(|exempt| exempt == db)
}

pub async fn evaluate(state: &AppState, principal: &Principal, db: &str) -> RateDecision {
    if db_is_exempt(state, db) {
        return RateDecision::Allowed;
    }
    let token_limit = state.runtime.hot.load().per_token_rpm;
    if token_limit > 0
        && let Principal::Machine { token_id, .. } = principal
        && let RateDecision::Denied { retry_after_secs } = state
            .limits
            .rate_limiter
            .check(RateKey::Token(token_id.clone()), token_limit)
            .await
    {
        return RateDecision::Denied { retry_after_secs };
    }
    evaluate_db(state, db).await
}

/// The per-db aggregate bucket alone — the ceiling shared by every principal
/// against one database. The mutate-arm replay exemption in
/// [`evaluate_mutate`] skips only the per-token bucket, never this one; a db
/// named in `RTDB_RATE_LIMIT_EXEMPT_DBS` skips it entirely
/// ([`db_is_exempt`], checked here directly because the replay path calls
/// this without going through [`evaluate`]).
async fn evaluate_db(state: &AppState, db: &str) -> RateDecision {
    if db_is_exempt(state, db) {
        return RateDecision::Allowed;
    }
    let db_limit = state.runtime.hot.load().per_db_rpm;
    if db_limit > 0
        && let RateDecision::Denied { retry_after_secs } = state
            .limits
            .rate_limiter
            .check(RateKey::Db(db.to_string()), db_limit)
            .await
    {
        return RateDecision::Denied { retry_after_secs };
    }
    RateDecision::Allowed
}

/// Mutate-arm gate: a replay of an idempotency key this machine token already
/// submitted within the current minute skips the per-token bucket — the
/// committer dedups it to a no-op, so charging it again only punishes a
/// recovering client for retrying (the measured co-op-journal recovery burst
/// peaks near 600/min, half the 1200/min per-token default; see docs/ARCHITECTURE.md). The per-db
/// aggregate still charges every replay, so a replay flood stays bounded by
/// the shared ceiling. Marking happens before the checks: even a denied fresh
/// submit marks its key, so the client's Retry-After-conformant retry of that
/// same key converges instead of re-denying — that is the bounded loosening
/// this gate adds (one extra admission per key per window, and only when the
/// client actually retries with the same key). Multi-instance note: the
/// seen-key map is per-replica like the local counters — a replay landing on
/// another replica is charged, never exempted (over-charge, never
/// under-protect).
pub async fn evaluate_mutate(
    state: &AppState,
    principal: &Principal,
    db: &str,
    idem_key: Option<&str>,
) -> RateDecision {
    let replay = match (principal, idem_key) {
        (Principal::Machine { token_id, .. }, Some(key)) if !key.is_empty() => {
            state.limits.rate_limiter.mark_idempotent(token_id, key)
        }
        _ => false,
    };
    if replay {
        evaluate_db(state, db).await
    } else {
        evaluate(state, principal, db).await
    }
}

/// Per-request HTTP rate-limit gate. Runs after `authorize` so an unauthorized
/// request never consumes rate-limit budget (a revoked token / wrong-db attempt
/// fails at `authorize` and never reaches this). Per-token applies only to
/// `Machine` principals — OAuth sessions have no machine-token identity and are
/// rate-limited per-db only, by design. Order is per-token then per-db: a
/// request that would blow either budget is denied with `RateLimited`.
pub async fn check_http_rate_limits(
    state: &AppState,
    principal: &Principal,
    db: &str,
) -> Result<(), RtDbError> {
    match evaluate(state, principal, db).await {
        RateDecision::Denied { retry_after_secs } => Err(RtDbError::rate_limited(retry_after_secs)),
        RateDecision::Allowed => Ok(()),
    }
}

/// The mutate-arm HTTP gate: same envelope as [`check_http_rate_limits`] but
/// with the replay exemption (see [`evaluate_mutate`]). Only the single
/// `/api/mutate` route uses this today — a retried `/api/mutate-batch`
/// re-pays one token slot per request (the batch gates once per request, not
/// per entry), which is bounded and left unchanged.
pub async fn check_http_rate_limits_mutate(
    state: &AppState,
    principal: &Principal,
    db: &str,
    idem_key: Option<&str>,
) -> Result<(), RtDbError> {
    match evaluate_mutate(state, principal, db, idem_key).await {
        RateDecision::Denied { retry_after_secs } => Err(RtDbError::rate_limited(retry_after_secs)),
        RateDecision::Allowed => Ok(()),
    }
}

/// Per-IP gate for the unauthenticated public storage serve route
/// (`GET /storage/{id}`, SEC-004 / SEC-112). The opaque blob id is not
/// enumerable, but a holder of one valid id can otherwise hammer the route
/// without bound — the on-the-fly image-transform path (`?w=&h=&...`)
/// amplifies cost per request, and an unauth route has no principal to key on,
/// so the caller's IP is the only available identity. `ip_key` is the textual
/// client IP already canonicalized by `client_ip_key` (CF-Connecting-IP
/// preferred, rightmost XFF fallback, then the connection peer). Disabled when
/// `Config::limits.storage_per_ip_rpm == 0` (the code default; the shipped
/// `docker-compose.yml` and `.env.example` set a non-zero default so the
/// mitigation is on out-of-the-box).
pub async fn check_storage_public_rate_limit(
    state: &AppState,
    ip_key: &str,
) -> Result<(), RtDbError> {
    let limit = state.config.limits.storage_per_ip_rpm;
    if limit == 0 {
        return Ok(());
    }
    match state
        .limits
        .rate_limiter
        .check(
            RateKey::Ip {
                route: "storage",
                ip: ip_key.to_string(),
            },
            limit,
        )
        .await
    {
        RateDecision::Denied { retry_after_secs } => Err(RtDbError::rate_limited(retry_after_secs)),
        RateDecision::Allowed => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // mark_idempotent backs the mutate-arm replay exemption: the FIRST submit
    // of a (token, key) pair in a window returns false (fresh, fully charged),
    // repeats return true (replay, per-token exempt), and the scoping is
    // per-token and per-key. Minute rollover re-arms — not directly assertable
    // without waiting a wall-clock minute, so the bucket test below pins the
    // stored bucket instead.
    #[test]
    fn mark_idempotent_first_submit_fresh_then_replay_scoped_to_token_and_key() {
        let limiter = RateLimiter::default();
        assert!(!limiter.mark_idempotent("tok", "k"));
        assert!(limiter.mark_idempotent("tok", "k"));
        // A second key from the same token, and the same key from a second
        // token, are both fresh: the exemption is scoped to the pair.
        assert!(!limiter.mark_idempotent("tok", "k2"));
        assert!(!limiter.mark_idempotent("other", "k"));
        // The entry is stored under the current wall-clock minute bucket, so
        // it expires exactly like a counter bucket on rollover.
        let now_bucket = now_secs() / 60;
        let map = limiter.seen_idem.lock().unwrap();
        assert_eq!(
            map.get(&("tok".to_string(), "k".to_string())),
            Some(&now_bucket)
        );
    }

    // ARC-007: the approximate merge/deny math, isolated from the lock and
    // wall-clock plumbing in `check_approx`.
    #[test]
    fn approx_decision_admits_strictly_under_limit() {
        assert_eq!(approx_decision(0, 0, 5, 30), RateDecision::Allowed);
        assert_eq!(approx_decision(2, 2, 5, 30), RateDecision::Allowed);
    }

    #[test]
    fn approx_decision_denies_once_sum_reaches_limit() {
        // last_seen_shared alone at the limit denies, even with local_delta
        // still zero — a stale-but-current-window flush already saturated
        // the shared budget.
        assert_eq!(
            approx_decision(5, 0, 5, 12),
            RateDecision::Denied {
                retry_after_secs: 12
            }
        );
        // local_delta alone at the limit denies the same way.
        assert_eq!(
            approx_decision(0, 5, 5, 12),
            RateDecision::Denied {
                retry_after_secs: 12
            }
        );
        // Split across both, summing to the limit, still denies.
        assert_eq!(
            approx_decision(3, 2, 5, 12),
            RateDecision::Denied {
                retry_after_secs: 12
            }
        );
    }

    #[test]
    fn approx_decision_never_denies_below_the_configured_limit() {
        // Deny-side correctness: the sum must reach the limit, not merely
        // approach it — a request must never be denied below the configured
        // ceiling (see the ARC-007 task's CAREFUL note).
        assert_eq!(approx_decision(4, 0, 5, 5), RateDecision::Allowed);
        assert_eq!(approx_decision(0, 4, 5, 5), RateDecision::Allowed);
    }

    #[test]
    fn approx_decision_limit_zero_denies_immediately() {
        // `RateLimiter::check` short-circuits limit_rpm == 0 before reaching
        // this function, but the pure function itself is still total: any
        // nonnegative sum denies against a zero limit.
        assert_eq!(
            approx_decision(0, 0, 0, 7),
            RateDecision::Denied {
                retry_after_secs: 7
            }
        );
    }

    fn ip_key(route: &'static str, ip: &str) -> RateKey {
        RateKey::Ip {
            route,
            ip: ip.to_string(),
        }
    }

    fn deny_secs(d: RateDecision) -> Option<u32> {
        match d {
            RateDecision::Allowed => None,
            RateDecision::Denied { retry_after_secs } => Some(retry_after_secs),
        }
    }

    #[tokio::test]
    async fn limit_zero_always_allows_without_mutating_state() {
        let limiter = RateLimiter::new();
        for _ in 0..10 {
            assert_eq!(
                limiter.check(RateKey::Token("t".into()), 0).await,
                RateDecision::Allowed
            );
        }
        // Map stays empty: disabled limits never insert.
        assert!(limiter.inner.lock().await.is_empty());
    }

    #[tokio::test]
    async fn under_limit_allows_then_denies_within_same_minute() {
        let limiter = RateLimiter::new();
        let key = RateKey::Db("d".into());
        for i in 1..=3 {
            assert_eq!(
                limiter.check(key.clone(), 3).await,
                RateDecision::Allowed,
                "request {i} under the limit should be allowed"
            );
        }
        // 4th request in the same minute is denied with a positive retry hint.
        match deny_secs(limiter.check(key.clone(), 3).await) {
            Some(secs) => assert!((1..=60).contains(&secs)),
            other => panic!("4th request should be denied, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn distinct_keys_have_independent_budgets() {
        let limiter = RateLimiter::new();
        // Token A exhausts its 1/min budget.
        assert_eq!(
            limiter.check(RateKey::Token("a".into()), 1).await,
            RateDecision::Allowed
        );
        assert!(deny_secs(limiter.check(RateKey::Token("a".into()), 1).await).is_some());
        // Token B still has its full budget — limits are per-key.
        assert_eq!(
            limiter.check(RateKey::Token("b".into()), 1).await,
            RateDecision::Allowed
        );
        // And a db-key budget is independent of both token budgets.
        assert_eq!(
            limiter.check(RateKey::Db("d".into()), 1).await,
            RateDecision::Allowed
        );
    }

    #[tokio::test]
    async fn ip_key_buckets_independently_per_route() {
        // SEC-005: one IP exhausting the public storage budget must not spend
        // the admin-login or anonymous-mint budget for the same address — those
        // protect a credential-guessing surface, not a read surface.
        let limiter = RateLimiter::new();
        for _ in 0..11 {
            let _ = limiter.check(ip_key("storage", "203.0.113.7"), 10).await;
        }
        assert!(deny_secs(limiter.check(ip_key("storage", "203.0.113.7"), 10).await).is_some());
        assert_eq!(
            limiter
                .check(ip_key("admin_login", "203.0.113.7"), 10)
                .await,
            RateDecision::Allowed
        );
        assert_eq!(
            limiter.check(ip_key("anon_mint", "203.0.113.7"), 10).await,
            RateDecision::Allowed
        );
    }

    #[tokio::test]
    async fn ip_key_buckets_independently_of_token_and_db() {
        // SEC-004: per-IP budget is a separate axis from per-token / per-db so
        // an unauthenticated public-storage flood can be capped without
        // affecting authenticated traffic budgets on the same limiter.
        let limiter = RateLimiter::new();
        assert_eq!(
            limiter.check(ip_key("storage", "203.0.113.9"), 2).await,
            RateDecision::Allowed
        );
        assert_eq!(
            limiter.check(ip_key("storage", "203.0.113.9"), 2).await,
            RateDecision::Allowed
        );
        // Third hit same minute is denied; a different IP is unaffected, and
        // the token/db budgets remain untouched.
        assert!(deny_secs(limiter.check(ip_key("storage", "203.0.113.9"), 2).await).is_some());
        assert_eq!(
            limiter.check(ip_key("storage", "198.51.100.42"), 2).await,
            RateDecision::Allowed
        );
        assert_eq!(
            limiter.check(RateKey::Token("t".into()), 1).await,
            RateDecision::Allowed
        );
        assert_eq!(
            limiter.check(RateKey::Db("d".into()), 1).await,
            RateDecision::Allowed
        );
    }

    // SEC-112: the map is hard-bounded. Inserting MAX_BUCKETS+1 distinct keys
    // must not grow beyond the cap. After the flood, the limiter must still
    // behave deterministically for a brand-new key (one outside the flood
    // range) — first hit allowed, second hit at limit=1 denied — proving the
    // cap-eviction path didn't leave the limiter in a degraded state.
    #[tokio::test]
    async fn sec112_map_is_hard_bounded_under_distinct_key_flood() {
        let limiter = RateLimiter::new();
        for i in 0..(MAX_BUCKETS + 50) {
            let _ = limiter
                .check(ip_key("storage", &format!("10.0.0.{i}")), 5)
                .await;
        }
        let len = limiter.inner.lock().await.len();
        assert!(
            len <= MAX_BUCKETS,
            "map must stay at or under MAX_BUCKETS, got {len}"
        );
        // A key never seen before is still tracked correctly: first call opens
        // the bucket, second exceeds the 1/min limit.
        let fresh = ip_key("storage", "203.0.113.42");
        assert_eq!(
            limiter.check(fresh.clone(), 1).await,
            RateDecision::Allowed,
            "first hit on a brand-new key after the cap flood should still be allowed"
        );
        assert!(
            deny_secs(limiter.check(fresh, 1).await).is_some(),
            "second hit on the new key should be denied"
        );
    }
}
