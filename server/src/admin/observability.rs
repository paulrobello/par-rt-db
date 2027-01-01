//! Admin observability routes: metrics snapshot, op-feed ring, durable audit
//! log, live-subscription inspector, and the `/admin/stream` WebSocket that
//! replays + streams filtered op events and periodic gauges.

use std::sync::Arc;
use std::time::Duration;

use crate::http_api::ApiPath;
use crate::http_api::{ApiJson, ApiQuery};
use crate::serve::ByteMeter;
use axum::Json;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, Request, State};

use axum::http::HeaderMap;
use axum::response::Response;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::AppState;
use crate::error::RtDbError;

use super::{authenticate_admin, bearer_from_subprotocol, bearer_value};

/// Cadence of the op-feed stream's periodic connection-alive gauge tick.
const GAUGE_TICK: Duration = Duration::from_secs(1);

pub(super) async fn metrics_handler(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
) -> Result<Json<crate::metrics::MetricsSnapshot>, RtDbError> {
    let (presence_rooms, presence_sessions) = state.realtime.presence.counts().await;
    let mut snap = state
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
    // Per-db workflow status counts are a live side-table read (one GROUP BY
    // per database), populated here rather than inside `snapshot` so the
    // periodic `/admin/stream` gauge ticks don't fan it out every second.
    snap.per_db_workflows = crate::metrics::per_db_workflows_rows(&state.pool).await;
    snap.presence_detail = state.realtime.presence.inspect().await;
    Ok(Json(snap))
}

#[derive(Serialize)]
pub(super) struct PresenceRoomsResponse {
    rooms: Vec<crate::presence::RoomInspect>,
}

/// `GET /admin/presence` — per-replica live room inspector: one row per room
/// with member count, state bytes, and oldest member age. In multi-instance
/// mode `PresenceManager::inspect` merges gossiped peer membership into the
/// counts (see `RoomInspect`'s doc comment); the row discloses this via
/// `merged_with_peers` rather than presenting a merged number as exact.
pub(super) async fn presence_handler(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
) -> Result<Json<PresenceRoomsResponse>, RtDbError> {
    Ok(Json(PresenceRoomsResponse {
        rooms: state.realtime.presence.inspect().await,
    }))
}

#[derive(Deserialize)]
pub(super) struct OpsRecentParams {
    db: Option<String>,
    table: Option<String>,
    #[serde(default = "default_ops_n")]
    n: usize,
}
fn default_ops_n() -> usize {
    100
}

#[derive(Deserialize)]
pub(super) struct AuditParams {
    db: Option<String>,
    #[serde(default)]
    table: Option<String>,
    #[serde(default)]
    op: Option<String>,
    #[serde(default)]
    principal: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default = "default_audit_limit")]
    limit: i64,
    #[serde(default = "default_audit_offset")]
    offset: i64,
}
fn default_audit_limit() -> i64 {
    100
}
fn default_audit_offset() -> i64 {
    0
}

#[derive(Serialize)]
pub(super) struct AuditResponse {
    entries: Vec<crate::audit::AuditEntry>,
}

/// `GET /admin/audit?db=<optional>&table=<optional>&op=<optional>&principal=<optional>&source=<optional>&limit=<n>&offset=<m>`
/// — durable audit log, newest-first. `table`/`op`/`principal`/`source` are
/// optional equality filters that combine with AND; an absent filter matches
/// all rows. `limit` defaults to 100 and is capped at 1000; `offset` defaults
/// to 0. When audit is disabled at boot (`!config.audit_log_enabled`) this
/// short-circuits to an empty list: an operator who turned audit off should not
/// see stale rows from a previous enabled run, and the purge rows written
/// meanwhile (RT-560) become readable once it is on.
pub(super) async fn audit_recent(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<AuditParams>,
) -> Result<Json<AuditResponse>, RtDbError> {
    if !state.config.audit_log_enabled {
        return Ok(Json(AuditResponse {
            entries: Vec::new(),
        }));
    }
    // Clamp to [1, 1000]; negative limits/offsets are nonsensical but
    // otherwise accepted by Postgres, so guard at the API edge.
    let limit = params.limit.clamp(1, 1000);
    let offset = params.offset.max(0);
    let entries = crate::audit::fetch_audit_rows(
        &state.pool,
        crate::audit::AuditRowFilter {
            db: params.db.as_deref(),
            table: params.table.as_deref(),
            op: params.op.as_deref(),
            principal: params.principal.as_deref(),
            source: params.source.as_deref(),
        },
        limit,
        offset,
    )
    .await?;
    Ok(Json(AuditResponse { entries }))
}

#[derive(Deserialize)]
pub(super) struct SubscriptionsParams {
    #[serde(default)]
    db: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SubscriptionsResponse {
    subscriptions: Vec<crate::subs::SubSnapshot>,
    /// Global subscription-invalidation counters (the same totals exposed on
    /// `/admin/metrics`), repeated here so an operator inspecting live queries
    /// sees the invalidation behavior in one place.
    subs_reruns_total: u64,
    subs_skips_point_total: u64,
    subs_skips_indexed_total: u64,
    subs_skips_ordered_total: u64,
    subs_missed_pushes_total: u64,
    /// Per-db breakdown of those counters (ENH-010); sorted by db.
    per_db: Vec<crate::metrics::DbSubCounterRow>,
}

/// `GET /admin/subscriptions?db=<optional>` — the live subscription inspector
/// (ENH-010). Snapshots the registry (read-only; same lock discipline as the
/// `active_subscriptions` gauge) so an operator can see WHAT is subscribed per
/// database — table, terminal, read-set class, principal — alongside the
/// per-db skip/re-run/missed counters that explain invalidation behavior. Does
/// not execute txns and does not touch the single-writer invariant.
pub(super) async fn list_subscriptions(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<SubscriptionsParams>,
) -> Result<Json<SubscriptionsResponse>, RtDbError> {
    // Reuse the metrics snapshot for the global + per-db counters (the inspector
    // is a low-frequency admin poll, so the extra pool/latency reads are
    // negligible) and the registry snapshot for the per-subscription rows.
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
    let subscriptions = state.realtime.subs.snapshot(params.db.as_deref()).await;
    Ok(Json(SubscriptionsResponse {
        subscriptions,
        subs_reruns_total: snap.subs_reruns_total,
        subs_skips_point_total: snap.subs_skips_point_total,
        subs_skips_indexed_total: snap.subs_skips_indexed_total,
        subs_skips_ordered_total: snap.subs_skips_ordered_total,
        subs_missed_pushes_total: snap.subs_missed_pushes_total,
        per_db: snap.per_db_subs,
    }))
}

#[derive(Serialize)]
pub(super) struct OpsRecentResponse {
    ops: Vec<crate::op_feed::OpEvent>,
}

/// Recent document-op events from the in-memory ring, filtered by optional
/// `db`/`table`, newest-first, capped at `n` (max 500).
pub(super) async fn ops_recent(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<OpsRecentParams>,
) -> Result<Json<OpsRecentResponse>, RtDbError> {
    let ops = state
        .realtime
        .op_feed
        .recent(
            params.db.as_deref(),
            params.table.as_deref(),
            params.n.min(500),
        )
        .await;
    Ok(Json(OpsRecentResponse { ops }))
}

#[derive(Deserialize)]
pub(super) struct StreamParams {
    db: Option<String>,
    table: Option<String>,
}

/// `/admin/stream` WebSocket: admin-gated at the HTTP upgrade (a missing/invalid
/// bearer is rejected before WS negotiation), then replays the filtered ring and
/// streams live op events plus a ~1s gauge snapshot. `db`/`table` filter both the
/// replay and the live broadcast.
///
/// The gate runs BEFORE `WebSocketUpgrade` is extracted from the request, so a
/// missing bearer on a plain GET (or a real upgrade attempt) yields 401/403 and
/// never reaches WS negotiation; the WS extractor is invoked by hand after the
/// gate clears. The bearer is taken from the `Authorization` header when present
/// (CLI/automation), otherwise from the `Sec-WebSocket-Protocol: rtdb-admin.<token>`
/// subprotocol — browsers cannot set request headers on a WS handshake, so the
/// dashboard authenticates through that subprotocol instead.
pub(super) async fn admin_stream(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<StreamParams>,
    req: Request,
) -> Result<Response, RtDbError> {
    // SEC-105: WS handshakes are CORS-exempt — reject a cookie-authenticated
    // upgrade from a disallowed Origin before WS negotiation begins. Browsers
    // always send `Origin`; absent Origin = non-browser (CLI/automation) and
    // the bearer/subprotocol gate still authenticates.
    if !crate::origin_allowed(&_headers, &state.runtime.hot, &state.config.public_url) {
        return Err(RtDbError::forbidden("websocket origin not allowed"));
    }
    // Bearer from the Authorization header (CLI/automation) or, failing that,
    // the `rtdb-admin.<token>` subprotocol (browser dashboard — browsers can't
    // set headers on a WS handshake). When the subprotocol path is used we echo
    // it back: a client that offered a subprotocol requires the server to
    // negotiate one (tokio-tungstenite errors otherwise; browsers are lenient
    // but the echo is the spec-correct 101 response).
    let (token, offered_subprotocol) = match bearer_value(&_headers) {
        Ok(t) => (t, None),
        Err(_) => {
            let t = bearer_from_subprotocol(&_headers)?;
            (t, Some(format!("rtdb-admin.{t}")))
        }
    };
    let _ = authenticate_admin(&state, token).await?;
    // SEC-006: an admin stream is long-lived, so the handshake check alone lets
    // a revoked session keep reading the op feed indefinitely. Carry the
    // credential into the loop and re-validate it on the gauge tick. The static
    // admin key is config, not revocable state, so it is exempted here rather
    // than costing a DB round-trip every second.
    let revocable_token = if bool::from(token.as_bytes().ct_eq(state.config.admin_key.as_bytes())) {
        None
    } else {
        Some(token.to_string())
    };
    let meter = req.extensions().get::<ByteMeter>().cloned();
    let mut ws = WebSocketUpgrade::from_request(req, &state)
        .await
        .map_err(|_| RtDbError::bad_request("expected websocket upgrade request"))?;
    if let Some(proto) = offered_subprotocol {
        ws = ws.protocols([proto]);
    }
    Ok(ws.on_upgrade(move |socket| {
        if let Some(meter) = &meter {
            crate::ws::arm_stream_meter(meter);
        }
        run_admin_stream(socket, state, params.db, params.table, revocable_token)
    }))
}

async fn run_admin_stream(
    mut socket: WebSocket,
    state: Arc<AppState>,
    db: Option<String>,
    table: Option<String>,
    revocable_token: Option<String>,
) {
    for ev in state
        .realtime
        .op_feed
        .recent(db.as_deref(), table.as_deref(), 200)
        .await
    {
        if send_stream_json(&mut socket, &serde_json::json!({"kind":"op","event":ev}))
            .await
            .is_err()
        {
            return;
        }
    }
    let mut rx = state.realtime.op_feed.subscribe();
    // Each inbound Ping queues a Pong, so input is rate limited like `/sync`.
    let mut rate_limiter = crate::ws::ConnRateLimiter::new();
    let mut gauge_tick = tokio::time::interval(GAUGE_TICK);
    gauge_tick.tick().await; // skip immediate
    loop {
        tokio::select! {
            // The protocol layer answers a Ping or a Close only while the
            // socket is read. The stream takes no input otherwise.
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Close(_))) => {
                    crate::ws::flush_close_reply(&mut socket).await;
                    break;
                }
                Some(Ok(_)) => {
                    if rate_limiter.hit(tokio::time::Instant::now()) {
                        let _ = socket
                            .send(Message::Close(Some(CloseFrame {
                                code: crate::ws::CLOSE_PROTOCOL_VIOLATION,
                                reason: "rate limit exceeded".into(),
                            })))
                            .await;
                        crate::ws::drain_after_close(&mut socket).await;
                        break;
                    }
                }
                Some(Err(_)) | None => break,
            },
            ev = rx.recv() => {
                match ev {
                    Ok(ev) => {
                        if db.as_deref().is_none_or(|d| ev.db == d)
                            && table.as_deref().is_none_or(|t| ev.table == t)
                            && send_stream_json(&mut socket, &serde_json::json!({"kind":"op","event":ev}))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    // RT-077: a reader that falls behind the broadcast ring
                    // (Lagged) must not read as an abnormal 1006 — announce
                    // the gap and keep streaming. Sends are deliberately not
                    // timeout-wrapped: cancelling a WebSocket send mid-frame
                    // corrupts the stream, and a stalled reader back-pressures
                    // here only until it drains, at which point this branch
                    // announces the gap.
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                        if send_stream_json(
                            &mut socket,
                            &serde_json::json!({"kind":"lagged","missed":missed}),
                        )
                        .await
                        .is_err()
                        {
                            break;
                        }
                    }
                    // The op feed dies only with the server; answer the same
                    // `1001 Going Away` the /sync and shutdown paths use so
                    // the consumer reconnects deliberately.
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        let _ = socket
                            .send(Message::Close(Some(CloseFrame {
                                code: crate::ws::CLOSE_SHUTDOWN,
                                reason: "op feed closed".into(),
                            })))
                            .await;
                        crate::ws::drain_after_close(&mut socket).await;
                        break;
                    }
                }
            }
            _ = gauge_tick.tick() => {
                // SEC-006: revocation, expiry, and admin-list removal take
                // effect on an already-open stream, mirroring the `/sync`
                // re-authorize invariant.
                if let Some(tok) = &revocable_token
                    && authenticate_admin(&state, tok).await.is_err()
                {
                    let _ = socket
                        .send(Message::Close(Some(CloseFrame {
                            code: 4401,
                            reason: "admin credential no longer valid".into(),
                        })))
                        .await;
                    crate::ws::drain_after_close(&mut socket).await;
                    break;
                }
                let (presence_rooms, presence_sessions) =
                    state.realtime.presence.counts().await;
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
                if send_stream_json(&mut socket, &serde_json::json!({"kind":"gauges","gauges":snap}))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            // RT-038: graceful shutdown closes the op-feed stream with the
            // same `1001 Going Away` close frame as `/sync`, so a dashboard
            // consumer reconnects deliberately instead of seeing an
            // abnormal drop when the drain bound aborts the socket.
            () = state.ws_shutdown.cancelled() => {
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: crate::ws::CLOSE_SHUTDOWN,
                        reason: "server shutting down".into(),
                    })))
                    .await;
                crate::ws::drain_after_close(&mut socket).await;
                break;
            }
        }
    }
}

async fn send_stream_json(
    socket: &mut WebSocket,
    value: &serde_json::Value,
) -> Result<(), axum::Error> {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "{}".into());
    socket.send(Message::Text(text.into())).await
}

/// Body for `POST /admin/db/{db}/explain`: a single Query DSL document
/// against the named database, identical in shape to `POST /api/query`. The
/// handler compiles it (no execution) and returns the SQL + ordered binds +
/// any warnings the compile produced.
#[derive(Deserialize)]
pub(super) struct ExplainBody {
    query: crate::query::Query,
    /// Opt-in runtime plan (ENH-019 follow-up): when true, the handler runs
    /// `EXPLAIN (ANALYZE, FORMAT JSON)` for the compiled statement through the
    /// server's own pool and returns it as `plan`. ANALYZE executes the read
    /// once — safe by construction (compile output is a capped, quoted,
    /// fully-bound SELECT) and the only way to see actual timings, which is
    /// exactly the planner-choice-vs-I/O question the compile-only default
    /// cannot answer. Absent/false keeps the historical compile-only behavior
    /// (no Postgres round-trip, no `plan` field in the response).
    #[serde(default)]
    analyze: bool,
}

/// One row of the `/explain` response. `binds` is the ordered list of typed
/// parameters the executor would pass to Postgres in `$1..$n` order; `params`
/// is the same list formatted as strings for at-a-glance reading (booleans as
/// `"true"`/`"false"`, numbers via `Display`). `sql` is the exact string the
/// real query path executes — never interpolated from `params`, never
/// re-rendered from a different code path.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ExplainResponse {
    sql: String,
    params: Vec<String>,
    terminal: String,
    warnings: Vec<String>,
    /// `EXPLAIN (ANALYZE, FORMAT JSON)` output when the request set
    /// `analyze: true` — the top-level array Postgres returns (one object
    /// per plan). Absent in the compile-only default.
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<serde_json::Value>,
}

/// `POST /admin/db/{db}/explain` — compile a Query DSL body for inspection
/// (ENH-019). The route runs the SAME `compile_query` the read path uses, so
/// the returned `sql` is byte-identical to what `POST /api/query` would
/// execute against that database. `params` is the ordered bind list (the
/// `$1..$n` values, formatted as strings — the wire does not carry typed
/// binds because clients display this, they do not re-execute it). No Postgres
/// round-trip — `compile_query` is pure. `warnings` surfaces compile-time
/// concerns (today: a filter on a declared-but-unindexed field).
///
/// Errors surface as the standard `RtDbError` envelope: `Forbidden` when the
/// caller is not an admin (the admin middleware rejects before we get here,
/// but `compile_query` also runs `authorize_table`), `BadRequest` for an
/// unknown table or peer-incompatible terminals, and `Internal` only for
/// genuinely unreachable states (e.g. a `schema.table()` lookup that the
/// schema-cache invariant says cannot miss).
pub(super) async fn admin_explain(
    State(state): State<Arc<AppState>>,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<ExplainBody>,
) -> Result<Json<ExplainResponse>, RtDbError> {
    let schema = state.schemas.get(&state.pool, &db).await?;
    // Admins bypass the per-db allowlist but `compile_query` still runs
    // `authorize_table` (machine-token tables allowlist gate). An admin
    // explaining a query against an allowlisted-only table that the admin
    // context can't reach would surface as `Forbidden` here — the desired
    // posture, since `/explain` is a read-style introspection route.
    // Construct a bypass `PrincipalCtx` (admin path; no user id) so the
    // compile sees the same row-auth posture the admin-mutate paths use.
    let principal_ctx = crate::auth::PrincipalCtx::bypass();
    let (cq, _warnings) =
        crate::query::compile_query(&db, &schema, &body.query, &principal_ctx, false)?;
    // Recompute warnings separately so the response can carry them even when
    // the caller is a bypass principal (compile_query's warning pass is
    // schema-only and independent of the principal).
    let warnings = crate::query::collect_filter_warnings(&schema, &body.query);
    let params = cq
        .binds
        .iter()
        .map(|bind| match bind {
            crate::txn::EqBind::Text(v) => v.clone(),
            crate::txn::EqBind::Num(v) => v.to_string(),
            crate::txn::EqBind::Bool(v) => v.to_string(),
            crate::txn::EqBind::I64(v) => v.to_string(),
        })
        .collect::<Vec<String>>();
    // Opt-in runtime plan (see the field doc on ExplainBody): the compiled
    // statement is a capped, quoted, fully-bound SELECT, so executing it once
    // under EXPLAIN ANALYZE is exactly one ordinary read's cost.
    let plan = if body.analyze {
        let mut explain_sql = String::from("EXPLAIN (ANALYZE, FORMAT JSON) ");
        explain_sql.push_str(&cq.sql);
        // Postgres cannot PREPARE an EXPLAIN and sqlx always prepares, so the
        // typed binds inline as literals via the unprepared raw_sql path.
        // Every literal renders from a typed EqBind the DSL decoder produced:
        // Num/Bool/I64 render by Display (a non-finite f64 is quoted), Text uses the standard '' escaping — the single
        // special character inside a string literal under
        // standard_conforming_strings. Placeholders replace highest-first so
        // $10 cannot clobber $1.
        for (i, bind) in cq.binds.iter().enumerate().rev() {
            let literal = match bind {
                crate::txn::EqBind::Text(v) => format!("'{}'", v.replace('\'', "''")),
                // A resumed ranked cursor can bind NaN or infinity, which SQL
                // accepts only as a quoted literal.
                crate::txn::EqBind::Num(v) if !v.is_finite() => format!("'{v}'"),
                crate::txn::EqBind::Num(v) => v.to_string(),
                crate::txn::EqBind::Bool(v) => v.to_string(),
                crate::txn::EqBind::I64(v) => v.to_string(),
            };
            let ph = format!("${}", i + 1);
            explain_sql = explain_sql.replacen(&ph, &literal, 1);
        }
        let mut tx = state.pool.begin().await?;
        // The plan must run under the scan settings the query itself gets.
        if let Some(vs) = &body.query.vector_search {
            crate::query::set_hnsw_scan(&mut tx, vs.limit).await?;
        }
        let row = sqlx::raw_sql(sqlx::AssertSqlSafe(explain_sql))
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "explain analyze failed");
                RtDbError::internal("explain analyze failed; see server logs")
            })?;
        // The plan column's SQL type is version-dependent: Postgres 16+
        // returns `json`, older returns `text` — decode either shape.
        let plan: serde_json::Value = match sqlx::Row::try_get::<serde_json::Value, _>(&row, 0) {
            Ok(v) => v,
            Err(_) => {
                let raw: String = sqlx::Row::try_get(&row, 0).map_err(|e| {
                    tracing::error!(error = %e, "explain plan column decode failed");
                    RtDbError::internal("explain plan decode failed; see server logs")
                })?;
                serde_json::from_str(&raw).map_err(|e| {
                    tracing::error!(error = %e, "explain analyze plan decode failed");
                    RtDbError::internal("explain plan decode failed; see server logs")
                })?
            }
        };
        Some(plan)
    } else {
        None
    };
    Ok(Json(ExplainResponse {
        sql: cq.sql,
        params,
        terminal: cq.terminal.to_string(),
        warnings,
        plan,
    }))
}

#[derive(Deserialize)]
pub(super) struct SlowQueriesParams {
    #[serde(default)]
    db: Option<String>,
    #[serde(default = "default_slow_queries_limit")]
    limit: usize,
}
fn default_slow_queries_limit() -> usize {
    100
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SlowQueriesResponse {
    queries: Vec<crate::metrics::SlowQueryRecord>,
    /// The configured threshold (`RTDB_SLOW_QUERY_MS`) echoed back so the
    /// dashboard can render "slow = > N ms" without a separate config call.
    threshold_ms: u64,
    /// The configured ring-buffer cap (`RTDB_SLOW_QUERY_CAPACITY`); the
    /// response never returns more than this many rows regardless of `limit`.
    capacity: usize,
}

/// `GET /admin/slow-queries?db=<optional>&limit=<n>` — the slow-query log
/// (ENH-019). Returns the bounded in-memory ring newest-first, optionally
/// filtered by database. `limit` defaults to 100 and is capped at the
/// configured capacity (so an operator requesting more than the buffer can
/// hold gets the buffer, not an error). When the log is off
/// (`RTDB_SLOW_QUERY_MS=0`, the default) the response is an empty list plus
/// the configured threshold so the dashboard can show "logging disabled".
pub(super) async fn list_slow_queries(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<SlowQueriesParams>,
) -> Result<Json<SlowQueriesResponse>, RtDbError> {
    let threshold_ms = state.config.slow_query_ms;
    let capacity = state.config.slow_query_capacity;
    let limit = if capacity == 0 {
        0
    } else {
        params.limit.min(capacity).max(1)
    };
    let mut rows = state.runtime.metrics.recent_slow_queries();
    if let Some(db) = params.db.as_deref()
        && !db.is_empty()
    {
        rows.retain(|r| r.db == db);
    }
    rows.truncate(limit);
    Ok(Json(SlowQueriesResponse {
        queries: rows,
        threshold_ms,
        capacity,
    }))
}
