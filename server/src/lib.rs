//! par-rt-db server crate — a self-hosted, Convex-inspired realtime document
//! database (axum/tokio + Postgres 17).
//!
//! Clients send a declarative JSON DSL — typed queries and atomic multi-step
//! transactions — over WebSocket (`/sync`) or one-shot HTTP; one generic server
//! hosts many named databases. This crate root wires the runtime together:
//! [`AppState`] (shared DB pool, hot config, caches, rate limiters), the axum
//! [`build_router`] mounting every route, and static-SPA hosting via
//! `RTDB_STATIC_DIR`. The committer (`committer`) is the correctness core; the
//! authoritative design lives in
//! `docs/superpowers/specs/2026-07-21-par-rt-db-design.md`.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod admin;
pub mod audit;
pub mod auth;
pub mod backup;
pub mod bulk;
pub mod change_log;
pub mod committer;
pub mod config;
pub mod db;
pub mod ddl;
pub mod dsl;
pub mod error;
pub mod forward;
pub mod health;
pub mod http_api;
pub mod image_transform;
pub mod merge;
pub mod metrics;
pub mod migrate;
pub mod mutation_log;
pub mod notify;
pub mod op_feed;
pub mod openapi;
pub mod pagination;
pub mod pool_watch;
pub mod presence;
pub mod privacy;
pub mod protocol;
pub mod query;
pub mod quota;
pub mod rate_limit;
pub mod reaper;
pub mod scheduler;
pub mod schema;
pub mod schema_diff;
pub mod schema_gate;
pub mod schema_history;
pub mod serve;
pub mod shutdown;
pub mod signed_url;
pub mod single_instance;
pub mod snapshot;
pub mod spec_corpus;
mod state;
pub mod storage;
pub mod subs;
#[cfg(any(test, feature = "test-support"))]
pub mod test_databases;
pub mod tracing_setup;
pub mod txn;
mod util;
pub mod value_expr;
pub mod watchdog;
pub mod webhook;
pub mod workflows;
pub mod ws;
pub mod ws_feed;
pub mod ws_liveness;

use std::convert::Infallible;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use arc_swap::ArcSwap;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::{Router, routing::get};
use committer::Committers;
use config::{Config, HotConfig};
use db::SchemaCache;
use error::RtDbError;
use subs::SubscriptionManager;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower::{ServiceBuilder, service_fn};
use tower_http::compression::{
    CompressionLayer,
    predicate::{DefaultPredicate, Predicate, SizeAbove},
};
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::timeout::RequestBodyTimeoutLayer;
use tower_http::trace::TraceLayer;

/// ARC-009: handle to every fire-and-forget task `AppState::new` spawns (the
/// idle reclaimer, presence flush, the `PgListener` loops, the rate-limit
/// sweep, and the forward listener/sweeper), plus the [`CancellationToken`]
/// that stops them. Nothing joined or cancelled these before this type
/// existed — a graceful shutdown in `main.rs` only stopped the axum server,
/// and each of the ~15 `test_state_*` helpers in `tests/common/mod.rs` leaked
/// a fresh set of listeners (and their Postgres connections) for the whole
/// test-binary lifetime.
///
/// Most of the spawned loops live in `notify.rs`/`forward.rs`/`rate_limit.rs`/
/// `presence.rs`/`committer/` and are not written to poll a token themselves,
/// so `BackgroundTasks::spawn` races each future against
/// `token.cancelled()` from the outside: cancellation drops the inner future
/// at its current await point (closing sockets/listeners via their own `Drop`
/// impls) without requiring the task body to cooperate. [`BackgroundTasks::track`]
/// is for a handle obtained elsewhere (`PresenceManager::run_flush_task`
/// already returns its own `JoinHandle`) — those rely on `abort` instead of a
/// wrapping `select!`.
pub struct BackgroundTasks {
    pub token: CancellationToken,
    handles: Mutex<Vec<JoinHandle<()>>>,
    graceful: Mutex<Vec<JoinHandle<()>>>,
}

impl BackgroundTasks {
    fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            handles: Mutex::new(Vec::new()),
            graceful: Mutex::new(Vec::new()),
        }
    }

    /// Spawn `fut`, racing it against `token.cancelled()`. Cancellation drops
    /// `fut` immediately rather than waiting for it to notice — the intended
    /// shape for the existing listener/sweep loops, none of which currently
    /// poll a token themselves.
    fn spawn<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let token = self.token.clone();
        let handle = tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = fut => {}
            }
        });
        self.push(handle);
    }

    /// Track a `JoinHandle` obtained elsewhere. Shutdown relies on `abort`
    /// for these rather than cooperative polling. `pub` so callers outside
    /// this crate that spawn their own task against `AppState` (the test
    /// harness's `spawn_app` tracks its detached server task this way) can
    /// still have it stopped by `cancel`/`shutdown`.
    pub fn track(&self, handle: JoinHandle<()>) {
        self.push(handle);
    }

    /// Track a task that watches `token` itself and still has work to do once
    /// it is cancelled. [`Self::cancel`] does not abort it; [`Self::shutdown`]
    /// waits for it like the others.
    pub fn track_graceful(&self, handle: JoinHandle<()>) {
        self.graceful
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(handle);
    }

    fn push(&self, handle: JoinHandle<()>) {
        self.handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(handle);
    }

    /// Synchronous shutdown signal: cancel the token and abort every tracked
    /// handle. Safe to call from `Drop` (no `.await`) — this is what the test
    /// harness's wrapper type uses so a test's listeners die with the test
    /// even though `Drop` cannot await the join.
    pub fn cancel(&self) {
        self.token.cancel();
        for h in self
            .handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            h.abort();
        }
    }

    /// `main.rs` graceful shutdown: `cancel()`, then wait up to `timeout` for
    /// every task to actually finish, logging what did or did not exit in
    /// time. Aborted tasks resolve quickly, so `timeout` only guards against
    /// one wedged in a non-cancellable await (e.g. a stuck Postgres call).
    pub async fn shutdown(&self, timeout: Duration) {
        self.cancel();
        let mut handles: Vec<_> = self
            .handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        handles.append(&mut self.graceful.lock().unwrap_or_else(|e| e.into_inner()));
        let n = handles.len();
        if n == 0 {
            return;
        }
        match tokio::time::timeout(timeout, futures::future::join_all(handles)).await {
            Ok(_) => tracing::info!(count = n, "background tasks exited on shutdown"),
            Err(_) => tracing::warn!(
                count = n,
                timeout_ms = timeout.as_millis() as u64,
                "background tasks did not all exit within the shutdown timeout"
            ),
        }
    }
}

/// Realtime execution core: subscription state, the per-db committer tasks,
/// and the live op-feed tap they publish to. Grouped so handlers that only
/// need the reactive surface can reach for `state.realtime` as a unit.
///
/// **Op-feed is cross-instance under ENH-022 Stage 2** when
/// `RTDB_MULTI_INSTANCE=true`: durable writes emit one `pg_notify` per DocOp
/// and a per-process LISTEN task mirrors peer replicas' notifications into the
/// local ring. Self-notifications are deduped by `instance_id`, so the
/// single-publish contract still holds. Presence remains instance-local
/// (ARC-126, Stage 3): a second replica still sees neither the other's
/// presence sessions, so a browser's live roster reflects only its own
/// replica. Rate-limit counters (on `AppState`) remain instance-local too.
pub struct Realtime {
    pub subs: Arc<SubscriptionManager>,
    pub committers: Committers,
    pub op_feed: Arc<op_feed::OpFeed>,
    /// Transient in-memory presence (ENH-015). Sibling to the committer —
    /// presence does NOT route through the committer or any `handle_*` tap
    /// site; the flush task is spawned only when `presence_enabled`.
    pub presence: Arc<presence::PresenceManager>,
}

/// Runtime-wide mutable/process state: hot-reloaded config, metrics, the
/// server's boot timestamp, the manual-backup in-progress flag, and this
/// process's replica id. Grouped so the `/admin/*` and health surfaces can
/// reach for `state.runtime` as a unit.
pub struct Runtime {
    pub hot: Arc<ArcSwap<HotConfig>>,
    pub metrics: Arc<metrics::Metrics>,
    pub started_at: SystemTime,
    /// In-progress flag for the manual `/admin/backup` trigger. Set
    /// synchronously in the handler before the spawned `pg_dump` task and
    /// cleared on completion (success or failure). Read by `GET /admin/backups`
    /// to populate `running`, and checked-and-set by the trigger to enforce
    /// "one manual backup at a time" (409 on conflict). Atomic because the
    /// trigger handler, the spawned dump task, and the listing handler all
    /// touch it without serialization — the same way the cron backup task
    /// (which never touches this flag) runs alongside them.
    pub backup_running: Arc<AtomicBool>,
    /// This process's replica id (ENH-022 Stage 2). Tags NOTIFY payloads for
    /// cross-instance op-feed fan-out; auto-generated when `RTDB_INSTANCE_ID`
    /// is unset. Surfaced for diagnostics + tests.
    pub instance_id: String,
    /// Schema-DDL admission gate (2026-11-05 incident): caps concurrent
    /// schema-DDL passes so lock waits cannot exhaust the query pool, and
    /// serializes them against `pg_dump` backups in both directions. Shared
    /// with the per-db committers (via `CommitterConfig`), the managed backup
    /// task, and the manual `/admin/backup` trigger. See `schema_gate`.
    pub schema_gate: Arc<schema_gate::SchemaGate>,
    /// ARC-201: serializes `PATCH /admin/config` load-apply-save turns so
    /// concurrent patches cannot last-store-win within this process (ARC-203).
    /// The patch path re-reads the authoritative `rtdb_config` row while
    /// holding it; cross-replica convergence rides the `rtdb_config` NOTIFY
    /// plus `notify::run_config_listener`. Two replicas patching in the same
    /// instant is a documented residual — each patch reloads first, so a
    /// sequenced patch chain never reverts an earlier one.
    pub config_lock: tokio::sync::Mutex<()>,
}

/// Per-instance auth bookkeeping that is neither a config value nor a realtime
/// concern. Grouped so `state.auth` is the only OAuth-session seam.
///
/// **Cross-replica safe (ENH-022 Stage 1):** the single-use OAuth `state`
/// token minted at `/auth/{provider}/begin` and consumed at `/auth/callback`
/// now lives in the `rtdb_auth.oauth_states` table, not an in-process map. A
/// callback load-balanced to a different replica finds the same row, so a
/// login begun on one replica completes on another. The op-feed and presence
/// maps remain instance-local (see `Realtime`) until later ENH-022 stages.
pub struct Auth {
    /// Shared HTTP client for all OAuth providers' outbound calls (token
    /// exchange, userinfo fetch, JWKS fetch). One client for the process keeps
    /// a warm connection pool + TLS session across logins instead of paying the
    /// handshake per login as `reqwest::Client::new()` did (ARC-114). The 10s
    /// timeout matches the in-tree convention Microsoft's provider already used
    /// via its former module-level `HTTP_CLIENT`; for the other providers it is
    /// a sensible upper bound where previously there was none (a hung exchange
    /// now fails at 10s instead of hanging indefinitely). Redirects are not
    /// followed: a 3xx from a token or userinfo URL is a failed exchange
    /// (`auth::provider::idp_http_client_builder`).
    pub http: reqwest::Client,
}

/// Request-path limiters, caches, and derived keys, built once at boot: the
/// fixed-window rate limiter, the image-transform cache, the per-db
/// storage-usage cache, and the HMAC key for signed storage URLs. Grouped so
/// the HTTP surfaces that enforce caps and serve derived content can reach
/// for `state.limits` as a unit.
pub struct Limits {
    /// Instance-local (ARC-126): an in-process counter map in the default
    /// single-instance mode — a second replica would see none of the first's
    /// requests, so a client's effective budget becomes `N × replicas` per
    /// window, silently weakening the cap. Under `RTDB_MULTI_INSTANCE` the
    /// constructor swaps in the Postgres-backed `RateLimiter::new_pg` (counters
    /// in `rtdb_auth.rate_counters`, one shared budget per token/db/ip — see
    /// the construction in `AppState::new`).
    pub rate_limiter: Arc<rate_limit::RateLimiter>,
    /// On-the-fly image transform cache (ENH-014). `Arc` because every storage
    /// serve request shares the one moka cache + concurrency semaphore.
    pub image: Arc<image_transform::TransformCache>,
    /// Per-db storage-usage cache (ENH-011). `Arc` — read on every growing
    /// write, refreshed lazily + eagerly.
    pub quotas: Arc<quota::UsageCache>,
    /// HMAC key for signing time-limited storage URLs (derived once at boot from
    /// `config.admin_key`). Shared by every request via `Arc`.
    pub signed_url_key: Arc<ring::hmac::Key>,
}

/// OpFeed sizing, boot-pinned with no config surface (ARC-007). The ring
/// replays the last [`OP_FEED_RING_CAP`] events on (re)connect — the value
/// ARCHITECTURE.md's "Op-feed ring" note documents as "the last 500 events" —
/// and [`OP_FEED_BROADCAST_CAP`] bounds each lagging receiver's broadcast
/// buffer. Update the docs in the same change as these consts, or the
/// documented numbers drift.
const OP_FEED_BROADCAST_CAP: usize = 1024;
const OP_FEED_RING_CAP: usize = 500;

/// Server-wide shared state: the Postgres pool, boot config, schema cache, and
/// the grouped realtime/runtime/auth/limits handles, built once by
/// [`AppState::new`].
pub struct AppState {
    pub pool: sqlx::PgPool,
    pub config: Config,
    pub schemas: SchemaCache,
    pub realtime: Realtime,
    pub runtime: Runtime,
    pub auth: Auth,
    pub limits: Limits,
    /// ARC-005 background bulk-op registry (in-memory, per-instance — see
    /// `bulk`'s module docs for the restart semantics).
    pub bulk: Arc<bulk::BulkRegistry>,
    /// ARC-009: cancellation + join handles for every task `AppState::new`
    /// spawns. `main.rs` drains this on graceful shutdown; tests cancel it
    /// via a `Drop` guard (`tests/common/mod.rs`'s `background_guard`) so
    /// listeners die with the test instead of leaking for the whole
    /// test-binary lifetime. `Arc`-wrapped so that guard can hold its own
    /// clone independent of the (often leaked — see `spawn_app`) `AppState`
    /// itself.
    pub background: Arc<BackgroundTasks>,
    /// RT-038: canceled when a graceful shutdown begins — BEFORE the axum
    /// drain, which cannot complete while open WebSocket handlers keep their
    /// connections in flight (`BackgroundTasks::shutdown` runs only after
    /// the drain, so it cannot be the signal the sockets watch). Each
    /// `/sync` loop selects on it and answers with a `1001 Going Away`
    /// close frame instead of letting the drain-bound abort produce an
    /// abnormal `1006` drop.
    pub ws_shutdown: tokio_util::sync::CancellationToken,
}

impl AppState {
    /// Builds the shared [`AppState`] — caches, rate limiter, op feed,
    /// committers — and spawns every background task it owns; returns it
    /// `Arc`-wrapped for sharing across the HTTP and WS surfaces.
    pub fn new(pool: sqlx::PgPool, config: Config, hot: HotConfig) -> Arc<Self> {
        let schemas = SchemaCache::with_capacity(config.schema_cache_max_entries);
        let dependencies = state::build_dependencies(&pool, &config, hot);
        let committers = state::build_committers(&pool, &config, &schemas, &dependencies);
        let background = state::build_background(&committers);
        let limits = state::build_limits(&config, &dependencies);
        let realtime = state::build_realtime(
            &pool,
            &config,
            &schemas,
            &dependencies,
            committers,
            &background,
        );
        let auth = state::build_auth();
        let bulk = Arc::new(bulk::BulkRegistry::new());
        let runtime = state::build_runtime(dependencies);
        Arc::new(Self {
            pool,
            config,
            schemas,
            bulk,
            realtime,
            runtime,
            auth,
            limits,
            background,
            ws_shutdown: tokio_util::sync::CancellationToken::new(),
        })
    }
}

/// Origin allowlist check for the WebSocket upgrade handlers (SEC-105). CORS
/// does not apply to the WS handshake, so a cookie-authenticated `/sync` or
/// `/admin/stream` upgrade would otherwise admit any same-site origin (and the
/// `SameSite=Lax` session cookie is scoped to the registrable domain, so every
/// `*.example.com` host shares it). Browsers always send `Origin` on a WS
/// handshake; absent Origin = non-browser client (CLI/SDK/machine token), and
/// the existing auth gates — the post-upgrade `Auth` frame on `/sync`, the
/// `Authorization` header or `Sec-WebSocket-Protocol: rtdb-admin.<token>`
/// subprotocol on `/admin/stream` — still validate the credential. A present
/// `Origin` must therefore match `hot.allowed_origins` or `public_url`; an
/// absent `Origin` is admitted.
pub(crate) fn origin_allowed(
    headers: &HeaderMap,
    hot: &Arc<ArcSwap<HotConfig>>,
    public_url: &str,
) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return true;
    };
    if origin == public_url {
        return true;
    }
    hot.load()
        .allowed_origins
        .iter()
        .any(|allowed| allowed.as_str() == origin)
}

/// Origins are decided per request from live `HotConfig`, so `PATCH /admin/config`
/// can add an origin and have it take effect without a restart. The layer itself
/// is still constructed once at router build time; only the origin decision is
/// dynamic. WS is CORS-exempt (Origin is enforced at OAuth start, unchanged).
fn cors_layer(hot: Arc<ArcSwap<HotConfig>>) -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(move |origin, _parts| {
            let h = hot.load();
            match origin.to_str() {
                Ok(val) => h
                    .allowed_origins
                    .iter()
                    .any(|allowed| allowed.as_str() == val),
                Err(_) => false,
            }
        }))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        // ARC-013: `X-Rtdb-Protocol` rides every SDK HTTP call, so a
        // cross-origin browser caller's preflight lists it in
        // `Access-Control-Request-Headers` — omitting it here fails the
        // preflight and blocks the request before it reaches a handler.
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            HeaderName::from_static(http_api::PROTOCOL_HEADER),
        ])
        .allow_credentials(true)
}

/// Sets `Cache-Control` on static responses from their Content-Type: the SPA
/// shell (text/html — including the index served for unknown paths by the SPA
/// fallback), the `/version.json` update manifest and any error response are
/// `no-cache` so a new deploy's index.html and version are always fetched (and
/// the index then references the newest hashed assets); every other successful
/// static asset is `immutable`. Wraps only the static `ServeDir`, never the
/// API/admin/WS/auth routes.
async fn set_static_cache_headers(req: Request, next: Next) -> Response {
    let is_version_manifest = normalized_path(req.uri().path()) == "/version.json";
    let mut resp = next.run(req).await;
    let no_cache = is_version_manifest
        || !(resp.status().is_success() || resp.status().is_redirection())
        || resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("text/html"));
    let cc = if no_cache {
        "no-cache, no-store, must-revalidate"
    } else {
        "public, max-age=31536000, immutable"
    };
    if let Ok(value) = HeaderValue::from_str(cc) {
        resp.headers_mut().insert(header::CACHE_CONTROL, value);
    }
    resp
}

/// Router-wide security headers (SEC-111): applied to every response so the
/// admin SPA and the API surface both carry baseline defenses. Sets
/// `X-Content-Type-Options`, `Referrer-Policy`, and `X-Frame-Options`
/// unconditionally; `Content-Security-Policy` only on HTML responses (the
/// dashboard bundle is same-origin and self-contained, so `'self'` holds); and
/// `Strict-Transport-Security` only when the request arrived over HTTPS per
/// `auth::cookie::request_is_secure` — the Cloudflare tunnel sets
/// `X-Forwarded-Proto: https`, and SEC-201 gates that read on
/// `RTDB_TRUSTED_PROXY` so a spoofed header cannot inject HSTS on a
/// directly-reachable deploy (unconditional HSTS would also break plain-http
/// local dev).
///
/// A response that already carries a `Content-Security-Policy` header (the
/// OAuth callback page at `auth/provider/callback.rs` sets a stricter per-page one) is
/// left alone — one source of truth per route, never overwrite an existing
/// policy.
async fn security_headers(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let https = auth::cookie::request_is_secure(req.headers(), state.config.trusted_proxy);
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("strict-origin-when-cross-origin"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    // CSP is scoped to HTML (the SPA shell) so JSON/protobuf/Prometheus
    // responses stay unaffected. Skip when the response already carries one —
    // the OAuth callback's stricter per-page policy wins there.
    let is_html = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("text/html"));
    if is_html && !headers.contains_key("content-security-policy") {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(
                "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'self'",
            ),
        );
    }
    if https {
        headers.insert(
            header::STRICT_TRANSPORT_SECURITY,
            HeaderValue::from_static("max-age=31536000; includeSubDomains"),
        );
    }
    resp
}

/// SEC-129: best-effort admin check for the build fingerprint fields on the
/// otherwise-unauthenticated `/metrics` and `/healthz` routes. Returns the
/// `(version, git_commit)` tuple only when an admin bearer is present and
/// validates; returns `None` on absence or any auth failure so liveness is
/// never gated. The exact build version and commit sha are admin-only; the
/// unauthenticated response keeps aggregate metrics / status only.
async fn admin_fingerprint(
    state: &AppState,
    headers: &HeaderMap,
) -> Option<(&'static str, &'static str)> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))?;
    crate::admin::authenticate_admin(state, token)
        .await
        .ok()
        .map(|_| (env!("CARGO_PKG_VERSION"), env!("BUILD_GIT_COMMIT")))
}

/// `GET /metrics`: unauthenticated Prometheus text-exposition scrape endpoint.
///
/// Content-negotiates on `Accept` so the operator dashboard's browser route at
/// `/metrics` (SPA) still works: a browser (`Accept: text/html,...`) is served
/// the SPA's `index.html` when `RTDB_STATIC_DIR` is configured; everything else
/// (Prometheus's scraper sends `application/openmetrics-text;...,text/plain;...`,
/// curl, API-only deploys) gets Prometheus text. SEC-205: the Prometheus text
/// carries `rtdb_build_info`, which fingerprints the exact build, so the text
/// branch is admin-gated; the HTML branch stays public — it is the SPA fallback
/// and serves only static content. The admin JSON snapshot remains at
/// `/admin/metrics`.
async fn prometheus_metrics_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let wants_html = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/html"));

    if wants_html
        && let Some(dir) = state.config.static_dir.as_deref()
        && let Ok(index) = tokio::fs::read_to_string(format!("{dir}/index.html")).await
    {
        let mut h = HeaderMap::new();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        h.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache, no-store, must-revalidate"),
        );
        return (StatusCode::OK, h, index).into_response();
    }

    // SEC-205: the Prometheus export carries `rtdb_build_info` (exact build
    // identity), so it is gated like the admin JSON snapshot at /admin/metrics.
    // The HTML branch above stays public: it is the SPA fallback.
    if let Err(e) = crate::admin::require_admin(&state, &headers).await {
        return e.into_response();
    }

    let (presence_rooms, presence_sessions) = state.realtime.presence.counts().await;
    let snap = state
        .runtime
        .metrics
        .snapshot(
            &state.pool,
            &state.realtime.subs,
            state.runtime.started_at,
            presence_rooms,
            presence_sessions,
        )
        .await;
    let body = metrics::render_prometheus(
        &snap,
        &state.runtime.metrics,
        admin_fingerprint(&state, &headers).await,
        &state.runtime.instance_id,
    );
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    (StatusCode::OK, h, body).into_response()
}

/// Path roots that belong to the HTTP API and must never be answered by the
/// SPA shell, in their bare form or with anything after a slash.
const API_ROOTS: [&str; 4] = ["/api", "/admin", "/auth", "/share"];

/// The request path as a client could have meant it: percent-decoded once (so
/// `/api%2fquery` and `/%61pi/query` read as `/api/query`), lowercased (so
/// `/API/query` is not an escape hatch), and with empty and dot segments
/// resolved (so `//api/query` and `/./api/query` are not either). A trailing
/// slash survives.
fn normalized_path(path: &str) -> String {
    let decoded = percent_encoding::percent_decode_str(path)
        .decode_utf8_lossy()
        .to_lowercase();
    let mut segments: Vec<&str> = Vec::new();
    for segment in decoded.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            other => segments.push(other),
        }
    }
    let mut out = format!("/{}", segments.join("/"));
    if decoded.ends_with('/') && !segments.is_empty() {
        out.push('/');
    }
    out
}

/// True for a path under an API namespace, in any case and any percent-encoding
/// of the name. `/storage` is the one name the API shares with a dashboard
/// client route, so only `/storage/…` (the blob and transform routes) is an API
/// path — the bare form deep-links to the SPA.
fn is_api_path(path: &str) -> bool {
    let path = normalized_path(path);
    path.starts_with("/storage/")
        || API_ROOTS.iter().any(|root| {
            path.strip_prefix(root)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
}

/// The answer for an unknown route: the standard `NOT_FOUND` envelope, so an
/// SDK that typos a path or adds a trailing slash reads a JSON error instead
/// of parsing HTML — or an empty body — as a result.
async fn route_not_found() -> RtDbError {
    RtDbError::not_found("route not found")
}

/// The router's answer when a path matches a route but not with the request's
/// method. axum's default is an empty-bodied 405 — the one rejection that
/// never carried the envelope.
async fn method_not_allowed() -> RtDbError {
    RtDbError::method_not_allowed()
}

/// Outermost layer of the SPA fallback: an API namespace path that reached the
/// fallback is an unknown route and gets the envelope, never the HTML shell.
/// Outermost on purpose — the static cache-header layer below would otherwise
/// stamp the JSON 404 with the SPA's `immutable` asset caching.
///
/// The static service only reads, so any other method on a non-API path gets the
/// `METHOD_NOT_ALLOWED` envelope here instead of `ServeDir`'s empty-bodied 405.
async fn spa_excludes_api_namespaces(req: Request, next: Next) -> Response {
    if is_api_path(req.uri().path()) {
        return route_not_found().await.into_response();
    }
    if !matches!(*req.method(), Method::GET | Method::HEAD) {
        let mut resp = method_not_allowed().await.into_response();
        resp.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return resp;
    }
    next.run(req).await
}

/// The directory the operator console SPA is served from, or `None` for
/// API-only: `RTDB_STATIC_DIR` has to be set AND name an existing directory.
/// One definition for [`build_router`] and [`log_spa_mode`], so the router and
/// the boot log cannot disagree about which mode the server came up in.
pub(crate) fn spa_dir(static_dir: Option<&str>) -> Option<&str> {
    static_dir.filter(|dir| Path::new(dir).is_dir())
}

/// `ServeDir`, with the SPA shell for a path the filesystem cannot name (a
/// segment over `NAME_MAX`, or a whole path over `PATH_MAX`): `ServeDir` reports
/// that as an I/O error, which would answer an empty 500.
async fn serve_static(
    mut files: ServeDir<ServeFile>,
    mut shell: ServeFile,
    req: Request,
) -> Result<Response, Infallible> {
    let mut retry = Request::new(Body::empty());
    *retry.method_mut() = req.method().clone();
    *retry.uri_mut() = req.uri().clone();
    *retry.headers_mut() = req.headers().clone();
    let served = match files.try_call(req).await {
        Err(err) if err.kind() == ErrorKind::InvalidFilename => shell.try_call(retry).await,
        served => served,
    };
    Ok(match served {
        Ok(resp) => resp.map(Body::new),
        Err(err) => {
            tracing::error!(error = %err, "failed to serve a static file");
            RtDbError::internal("internal error").into_response()
        }
    })
}

/// States at boot which static mode the server came up in (RT-037): the
/// console served from `RTDB_STATIC_DIR`, or API-only — either because the
/// knob is unset/empty or because the configured directory is missing. The
/// last case used to be silent, leaving an operator who asked for the console
/// to find a 404 with nothing in the log to explain it.
pub fn log_spa_mode(static_dir: Option<&str>) {
    match (static_dir, spa_dir(static_dir)) {
        (_, Some(dir)) => {
            tracing::info!(dir, "serving the operator console SPA from RTDB_STATIC_DIR")
        }
        (Some(dir), None) => tracing::warn!(
            dir,
            "RTDB_STATIC_DIR is not a directory; serving API-only without the operator console"
        ),
        (None, None) => {
            tracing::info!("RTDB_STATIC_DIR is unset; API-only, no operator console served")
        }
    }
}

/// Assembles the complete axum [`Router`] — health/ops, client HTTP+WS, admin,
/// storage, and the SPA static fallback — onto `state`.
pub fn build_router(state: Arc<AppState>) -> Router {
    build_router_with_body_timeout(state, serve::BODY_IDLE_TIMEOUT)
}

/// [`build_router`] with a chosen request-body idle bound
/// ([`serve::BODY_IDLE_TIMEOUT`] in production).
pub fn build_router_with_body_timeout(state: Arc<AppState>, body_idle: Duration) -> Router {
    build_router_with_timeouts(state, body_idle, serve::WRITE_STALL_TIMEOUT)
}

/// [`build_router_with_body_timeout`] with a chosen write-stall bound for blob
/// downloads and for the answers buffered in memory ([`serve::WRITE_STALL_TIMEOUT`]
/// in production).
pub fn build_router_with_timeouts(
    state: Arc<AppState>,
    body_idle: Duration,
    write_stall: Duration,
) -> Router {
    let cors = cors_layer(state.runtime.hot.clone());

    let mut router = Router::new()
        .route("/healthz", get(health::handler))
        .route("/privacy", get(privacy::handler))
        .route("/metrics", get(prometheus_metrics_handler))
        // OPENAPI: machine-readable description of the HTTP surface; unauthenticated
        // (shapes, not secrets) and present even when RTDB_STATIC_DIR is unset.
        .route("/openapi.json", get(openapi::handler))
        .route_layer(from_fn_with_state(write_stall, serve::bound_writes))
        .merge(admin::admin_routes(state.clone(), write_stall))
        .merge(http_api::http_api_routes(state.clone(), write_stall))
        // Gzip only on the JSON API + admin surface (including the streaming
        // /admin/export-db JSONL and /admin/backups downloads): SizeAbove(1 KiB)
        // leaves tiny payloads uncompressed, and DefaultPredicate already skips
        // SSE. Applied before the /sync merge so the WS upgrade is untouched.
        .layer(
            CompressionLayer::new()
                .compress_when(DefaultPredicate::new().and(SizeAbove::new(1024))),
        )
        .merge(ws::ws_routes())
        .merge(auth::provider::auth_routes())
        // Blob byte-serving merges after the gzip layer: range requests and
        // the Accept-Ranges/Content-Length contract must survive content
        // negotiation, and blob bodies are usually already-compressed media.
        .merge(http_api::storage_serve_routes(state.clone(), write_stall));

    // Static SPA hosting, mounted LAST as the fallback so it can never shadow a
    // real route. Only when RTDB_STATIC_DIR names an existing directory;
    // otherwise the server is API-only (today's behavior). `static_dir` is
    // cloned out so `state` can still move into `with_state` below.
    if let Some(dir) = spa_dir(state.config.static_dir.as_deref()) {
        let shell = ServeFile::new(format!("{dir}/index.html"));
        let serve_dir = ServeDir::new(dir).fallback(shell.clone());
        let static_files =
            service_fn(move |req: Request| serve_static(serve_dir.clone(), shell.clone(), req));
        router = router.fallback_service(
            ServiceBuilder::new()
                .layer(from_fn(spa_excludes_api_namespaces))
                .layer(from_fn(set_static_cache_headers))
                .service(static_files),
        );
    } else {
        // API-only: there is no SPA, so every unknown path gets the envelope.
        router = router.fallback(route_not_found);
    }

    router
        .method_not_allowed_fallback(method_not_allowed)
        .layer(from_fn_with_state(state.clone(), security_headers))
        .layer(
            // SEC-121: the default `TraceLayer::new_for_http()` records the full
            // request URI (including query string) in the span. The OAuth `state`
            // and provider `code` transit `/auth/callback?…&state=…` and
            // `/auth/state?state=…` — those would otherwise land in this server's
            // trace logs and any OTel collector downstream. Override `make_span_with`
            // to record the PATH ONLY for those two routes (enough for correlation);
            // all other paths keep the full URI (default behavior).
            TraceLayer::new_for_http().make_span_with(|request: &Request<_>| {
                tracing::debug_span!(
                    "http.request",
                    method = %request.method(),
                    uri = %redacted_request_uri(request.uri())
                )
            }),
        )
        // Bounds the gap between request-body frames, not the whole upload.
        // Streamed uploads hit their shorter `UPLOAD_IDLE_TIMEOUT` first.
        .layer(RequestBodyTimeoutLayer::new(body_idle))
        .layer(cors)
        .with_state(state)
}

/// SEC-121: true for paths whose query string carries OAuth secrets (`state`,
/// `code`). Covers the generic callback (`/auth/callback`), every provider-
/// scoped callback (`/auth/{provider}/callback`), the state poll
/// (`/auth/state`), and the CLI login bootstrap (`/auth/login`). For these,
/// the TraceLayer records the PATH ONLY — never the query string. All other
/// paths record the full URI (the default behavior).
fn trace_should_redact_query(path: &str) -> bool {
    path == "/auth/state"
        || path == "/auth/callback"
        || path == "/auth/login"
        || (path.ends_with("/callback") && path.starts_with("/auth/"))
}

/// SEC-121: returns the URI string to record in the HTTP trace span. For paths
/// flagged by [`trace_should_redact_query`], the query string is stripped (the
/// `state` and `code` params are secrets-in-URL). For everything else, the full
/// URI is returned verbatim. Extracted as a pure function so it is unit-testable.
fn redacted_request_uri(uri: &axum::http::Uri) -> std::borrow::Cow<'_, str> {
    let path = uri.path();
    if trace_should_redact_query(path) {
        path.into()
    } else {
        uri.to_string().into()
    }
}

#[cfg(test)]
mod lib_tests {
    #[tokio::test]
    async fn shutdown_waits_for_a_graceful_task_without_aborting_it() {
        let tasks = super::BackgroundTasks::new();
        let token = tasks.token.clone();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = done.clone();
        tasks.track_graceful(tokio::spawn(async move {
            token.cancelled().await;
            tokio::task::yield_now().await;
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }));
        tasks.shutdown(std::time::Duration::from_secs(60)).await;
        assert!(done.load(std::sync::atomic::Ordering::SeqCst));
    }

    use super::*;
    use axum::http::Uri;

    #[test]
    fn redacts_query_on_oauth_callback_and_state_paths() {
        // SEC-121: /auth/callback?code=…&state=SECRET must record the path only.
        let uri: Uri = "/auth/callback?code=abc&state=SECRET".parse().unwrap();
        assert_eq!(redacted_request_uri(&uri), "/auth/callback");

        // /auth/state?state=SECRET likewise — path only.
        let uri: Uri = "/auth/state?state=SECRET".parse().unwrap();
        assert_eq!(redacted_request_uri(&uri), "/auth/state");

        // Provider-scoped callbacks (/auth/github/callback, /auth/google/callback,
        // etc.) also match the /auth/callback prefix.
        let uri: Uri = "/auth/github/callback?code=abc&state=SECRET"
            .parse()
            .unwrap();
        assert_eq!(redacted_request_uri(&uri), "/auth/github/callback");

        // /auth/login?state=SECRET (the CLI bootstrap) — path only.
        let uri: Uri = "/auth/login?state=SECRET".parse().unwrap();
        assert_eq!(redacted_request_uri(&uri), "/auth/login");
    }

    #[test]
    fn preserves_full_uri_on_non_sensitive_paths() {
        // Non-sensitive paths keep the full URI (query string included) — the
        // default behavior, so storage transforms (?w=&h=&format=) and admin
        // query params (?db=&limit=) remain visible for correlation.
        let uri: Uri = "/storage/abc?w=100&h=100&format=jpeg".parse().unwrap();
        assert_eq!(
            redacted_request_uri(&uri),
            "/storage/abc?w=100&h=100&format=jpeg"
        );

        let uri: Uri = "/admin/audit?db=mydb&limit=50".parse().unwrap();
        assert_eq!(redacted_request_uri(&uri), "/admin/audit?db=mydb&limit=50");
    }

    // RT-019: the SPA may answer anything except the API namespaces. `/storage`
    // is the one name shared with a dashboard client route, so only its
    // slash-suffixed forms are API paths.
    #[test]
    fn api_namespaces_are_recognized_by_prefix() {
        for path in [
            "/api",
            "/api/",
            "/api/nonexistent",
            "/api/query/",
            "/admin/nonexistent",
            "/auth/github/begin",
            "/share/token/signed-url",
            "/storage/",
            "/storage/blob-id",
            "/API/query",
            "/Api/nonexistent",
            "/api%2fquery",
            "/%61pi/query",
            "/admin%2fdbs",
            "/%41dmin",
            "/Storage/blob-id",
            "//api/query",
            "/./api/query",
            "/x/../api/query",
            "/%2e/admin",
            "/../api",
        ] {
            assert!(is_api_path(path), "{path}");
        }
        for path in [
            "/",
            "/storage",
            "/STORAGE",
            "/dbs/db/tables/t",
            "/apix",
            "/admins-page",
            "/healthz",
            "/HEALTHZ",
            "/api/../console",
        ] {
            assert!(!is_api_path(path), "{path}");
        }
    }

    #[test]
    fn redacts_even_when_query_is_absent_on_sensitive_paths() {
        // A sensitive path with no query still records just the path.
        let uri: Uri = "/auth/callback".parse().unwrap();
        assert_eq!(redacted_request_uri(&uri), "/auth/callback");
    }

    /// RT-037: only a set knob naming an existing directory mounts the SPA.
    /// Unset, empty, and a missing path are all API-only.
    #[test]
    fn spa_dir_requires_an_existing_directory() {
        let dir = std::env::temp_dir().join(format!("rtdb-spa-dir-{}", std::process::id()));
        let dir = dir.to_str().unwrap().to_string();
        assert_eq!(spa_dir(Some(&dir)), None, "a missing dir is API-only");
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(spa_dir(Some(&dir)), Some(dir.as_str()));
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(spa_dir(Some("")), None, "an empty knob is API-only");
        assert_eq!(spa_dir(None), None);
    }
}
