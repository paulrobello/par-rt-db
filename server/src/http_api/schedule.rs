//! Schedule handlers: create, external claim, finalize (complete/retry/
//! fail), cancel/pause/resume, list (ARC-008 split; pure move from the
//! former single-file `http_api.rs`).

use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::http_api::ApiPath;
use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;

use crate::AppState;
use crate::db::now_ms;
use crate::error::RtDbError;
use crate::http_api::{ApiJson, authed};
use crate::protocol::{ClaimedSchedule, ScheduleInfo, ScheduleKind, ScheduleWhen};
use crate::rate_limit::check_http_rate_limits;
use crate::scheduler::{self, ManageOp};
use crate::txn::Transaction;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScheduleRequest {
    pub(crate) db: String,
    when: ScheduleWhen,
    txn: Transaction,
    /// External-claim job mode: never internally executed — an application
    /// worker claims the job via `POST /api/schedule/claim` and finalizes it
    /// with the returned `leaseGeneration` fencing token.
    #[serde(default)]
    external: bool,
}

#[derive(Serialize)]
pub(crate) struct ScheduleResponse {
    id: String,
}

pub(crate) async fn schedule_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<ScheduleRequest>,
) -> Result<Json<ScheduleResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    // ARC-006: the single enqueue path — read-only rejection, freeze gate,
    // FM-28 table-scope check, scheduler warm-up, resolve_when, insert with
    // the SEC-001 enqueuer capture all live in `scheduler::enqueue`.
    let id = scheduler::enqueue(
        &state,
        Some(&principal),
        &body.db,
        body.when,
        &body.txn,
        body.external,
        scheduler::FreezePolicy::Enforce,
    )
    .await?;
    Ok(Json(ScheduleResponse { id }))
}

/// `POST /api/schedule/claim` — atomically claim due external jobs for an
/// application worker. Each claim assigns the per-job monotonic
/// `leaseGeneration` fencing token and stamps the lease deadline; the
/// finalize surface rejects any transition whose token is no longer current.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ClaimSchedulesRequest {
    db: String,
    /// Max jobs to claim (default [`scheduler::CLAIM_DEFAULT`], capped at
    /// [`scheduler::CLAIM_BATCH`]).
    #[serde(default)]
    limit: Option<i64>,
    /// Lease length in ms (default [`scheduler::LEASE_DEFAULT_MS`], bounded by
    /// [`scheduler::LEASE_MIN_MS`] / [`scheduler::LEASE_MAX_MS`]).
    #[serde(default)]
    lease_ms: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ClaimSchedulesResponse {
    pub(crate) jobs: Vec<ClaimedSchedule>,
}

pub(crate) async fn claim_schedules_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<ClaimSchedulesRequest>,
) -> Result<Json<ClaimSchedulesResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    if principal.is_read_only() {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    // SEC-002: the external worker is a machine token by design — a user
    // session cannot claim (or later finalize) external jobs.
    if matches!(principal, crate::auth::Principal::User { .. }) {
        return Err(RtDbError::forbidden(
            "external schedule claims require a machine token",
        ));
    }
    // PA-008 (RT-310): an owner-scoped token is refused on the external-claim
    // surface — the claimed job's complete txn fires as bypass and its body
    // would leak foreign owners' rows. Refuse unconditionally (the token has
    // tables=None, so the per-op tables gate below never catches it).
    crate::auth::refuse_owner_scope_control_flow(&principal.row_ctx())?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    // Cold-db guard (claim is direct table access; no scheduler task needed —
    // external jobs are never internally executed).
    scheduler::ensure_table_cached(&state.pool, &body.db).await?;

    let limit = body
        .limit
        .unwrap_or(scheduler::CLAIM_DEFAULT)
        .clamp(1, scheduler::CLAIM_BATCH);
    let lease_ms = body
        .lease_ms
        .unwrap_or(scheduler::LEASE_DEFAULT_MS)
        .clamp(scheduler::LEASE_MIN_MS, scheduler::LEASE_MAX_MS);
    let now = now_ms();
    let ctx = principal.row_ctx();
    let schema = match ctx.insert_values {
        Some(_) => Some(state.schemas.get(&state.pool, &body.db).await?),
        None => None,
    };
    let claimed = scheduler::claim_external(
        &state.pool,
        &body.db,
        now,
        limit,
        lease_ms,
        Some((&ctx, schema.as_deref())),
    )
    .await?;
    let jobs = claimed
        .into_iter()
        .map(|job| {
            Ok::<ClaimedSchedule, RtDbError>(ClaimedSchedule {
                id: job.id,
                kind: job.kind.parse::<ScheduleKind>().map_err(|err| {
                    tracing::error!(error = %err, "scheduled txn kind parse failed");
                    RtDbError::internal("internal error")
                })?,
                due_at: job.due_at,
                txn: job.txn,
                cron: job.cron,
                tz: job.tz,
                every_ms: job.every_ms,
                lease_generation: job.lease_generation,
                lease_deadline_ms: job.lease_deadline_ms,
            })
        })
        .collect::<Result<Vec<_>, RtDbError>>()?;
    Ok(Json(ClaimSchedulesResponse { jobs }))
}

/// Shared authorize-then-finalize body for the three external transitions.
/// `outcome` and `error_text` come from the concrete handler; the fence
/// (external + running + token) is enforced inside `finalize_external`.
pub(crate) async fn run_finalize_op(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    db: &str,
    id: &str,
    lease: i64,
    outcome: scheduler::ExternalOutcome,
    error_text: Option<&str>,
) -> Result<Json<ManageResponse>, RtDbError> {
    let principal = authed(state, headers, db).await?;
    if principal.is_read_only() {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    // SEC-002: the external worker is a machine token by design — a user
    // session cannot finalize (complete/retry/fail) external jobs.
    if matches!(principal, crate::auth::Principal::User { .. }) {
        return Err(RtDbError::forbidden(
            "external schedule claims require a machine token",
        ));
    }
    // PA-008 (RT-310): an owner-scoped token is refused on finalize
    // (complete/retry/fail) — the job fires as bypass and its txn body would
    // leak foreign owners' rows. Refuse unconditionally, before the tables-gated
    // block below (an owner-scoped token has tables=None, so that block is dead
    // for it).
    crate::auth::refuse_owner_scope_control_flow(&principal.row_ctx())?;
    check_http_rate_limits(state, &principal, db, 1).await?;
    scheduler::ensure_table_cached(&state.pool, db).await?;
    // RT-018: a table-scoped token may not finalize a job whose txn targets
    // tables outside its allowlist, even though the fence check below would
    // accept its lease. Unknown id falls through to finalize_external's 404.
    if let Some(tables) = principal.row_ctx().tables.as_ref()
        && !tables.is_empty()
        && let Some(txn_json) = scheduler::job_txn(&state.pool, db, id).await?
    {
        let txn: crate::dsl::Transaction = serde_json::from_value(txn_json).map_err(|err| {
            tracing::error!(error = %err, db, %id, "failed to deserialize scheduled txn");
            RtDbError::internal("failed to read scheduled txn")
        })?;
        let ctx = principal.row_ctx();
        crate::txn::authorize_txn_tables(&ctx, &txn)?;
        crate::txn::authorize_deferred_inserts(&ctx, &state.pool, &state.schemas, db, &txn).await?;
    }
    let missed =
        scheduler::finalize_external(&state.pool, db, id, lease, outcome, error_text).await?;
    if missed > 0 {
        state
            .runtime
            .metrics
            .record_scheduled_missed(missed as u64);
    }
    Ok(Json(ManageResponse { ok: true }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FinalizeScheduleRequest {
    db: String,
    /// The per-job fencing token returned by the claim.
    lease: i64,
    /// `retry` only: re-arm delay in ms (default 60_000, max MAX_EVERY_MS).
    #[serde(default)]
    delay_ms: Option<i64>,
    /// `retry`/`fail`: recorded on the job as `last_error`.
    #[serde(default)]
    error: Option<String>,
}

pub(crate) async fn complete_schedule_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<FinalizeScheduleRequest>,
) -> Result<Json<ManageResponse>, RtDbError> {
    run_finalize_op(
        &state,
        &headers,
        &body.db,
        &id,
        body.lease,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
}

pub(crate) async fn retry_schedule_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<FinalizeScheduleRequest>,
) -> Result<Json<ManageResponse>, RtDbError> {
    let delay_ms = body
        .delay_ms
        .unwrap_or(scheduler::RETRY_DEFAULT_MS)
        .clamp(1, scheduler::MAX_EVERY_MS);
    run_finalize_op(
        &state,
        &headers,
        &body.db,
        &id,
        body.lease,
        scheduler::ExternalOutcome::Retry { delay_ms },
        body.error.as_deref(),
    )
    .await
}

pub(crate) async fn fail_schedule_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<FinalizeScheduleRequest>,
) -> Result<Json<ManageResponse>, RtDbError> {
    if body.error.is_none() {
        return Err(RtDbError::bad_request("`error` is required to fail a job"));
    }
    run_finalize_op(
        &state,
        &headers,
        &body.db,
        &id,
        body.lease,
        scheduler::ExternalOutcome::Fail,
        body.error.as_deref(),
    )
    .await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ManageRequest {
    pub(crate) db: String,
}

#[derive(Serialize)]
pub(crate) struct ManageResponse {
    ok: bool,
}

/// RT-061: a tables-restricted machine token may not manage (cancel, pause,
/// resume) a job whose txn targets a table outside its allowlist. The
/// allowlist is read live so a token PATCH governs the very next call. An
/// unknown id falls through to the manage op's own no-op/404, and a stored
/// txn that no longer parses fails closed.
pub(crate) async fn authorize_job_scope(
    state: &AppState,
    principal: &crate::auth::Principal,
    db: &str,
    id: &str,
) -> Result<(), RtDbError> {
    let ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
    // PA-008 (RT-312): an owner-scoped token is refused on the standalone
    // schedule manage surface (cancel/pause/resume, HTTP and WS), exactly as on
    // POST /api/schedule and in-txn schedule steps. Refuse before the early
    // tables-return below (an owner-scoped token has tables=None, so it would
    // otherwise slip past as unrestricted).
    crate::auth::refuse_owner_scope_control_flow(&ctx)?;
    if !ctx.tables.as_ref().is_some_and(|tables| !tables.is_empty()) {
        return Ok(());
    }
    scheduler::ensure_table_cached(&state.pool, db).await?;
    if let Some(txn_json) = scheduler::job_txn(&state.pool, db, id).await? {
        let txn: crate::dsl::Transaction = serde_json::from_value(txn_json).map_err(|err| {
            tracing::error!(error = %err, db, %id, "failed to deserialize scheduled txn");
            RtDbError::internal("failed to read scheduled txn")
        })?;
        crate::txn::authorize_txn_tables(&ctx, &txn)?;
        crate::txn::authorize_deferred_inserts(&ctx, &state.pool, &state.schemas, db, &txn).await?;
    }
    Ok(())
}

/// The schedules a principal may see. An owner-scoped token is refused: a job
/// carries its whole txn and no owner, so every row would be a foreign one
/// (RT-440). RT-061: a tables-restricted machine token sees only jobs whose every step targets a table on its allowlist;
/// every other principal sees them all. A stored txn that no longer parses is
/// hidden from a restricted token (fail closed).
pub(crate) async fn list_schedules_scoped(
    state: &AppState,
    principal: &crate::auth::Principal,
    db: &str,
) -> Result<Vec<ScheduleInfo>, RtDbError> {
    let ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
    crate::auth::refuse_owner_scope_control_flow(&ctx)?;
    let mut schedules = scheduler::list_guarded(state, db).await?;
    if !ctx.tables.as_ref().is_some_and(|tables| !tables.is_empty()) {
        return Ok(schedules);
    }
    crate::db::validate_db_name(db)?;
    let schema = crate::ddl::pg_schema(db);
    let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, txn FROM \"{schema}\".scheduled_txns"
    )))
    .fetch_all(&state.pool)
    .await?;
    let visible: std::collections::HashSet<String> = rows
        .into_iter()
        .filter(|(_, txn_json)| {
            serde_json::from_value::<crate::dsl::Transaction>(txn_json.clone())
                .is_ok_and(|txn| crate::txn::authorize_txn_tables(&ctx, &txn).is_ok())
        })
        .map(|(id, _)| id)
        .collect();
    schedules.retain(|info| visible.contains(&info.id));
    Ok(schedules)
}

/// Shared authorize-then-op body for the three boolean manage handlers: the
/// bearer gate and RPM limiter here, then the transport-neutral
/// [`scheduler::manage`] guard chain (ARC-303).
async fn run_manage_op(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    db: &str,
    id: &str,
    op: ManageOp,
) -> Result<Json<ManageResponse>, RtDbError> {
    let principal = authed(state, headers, db).await?;
    check_http_rate_limits(state, &principal, db, 1).await?;
    authorize_job_scope(state, &principal, db, id).await?;
    let ok = scheduler::manage(state, &principal, db, id, op).await?;
    Ok(Json(ManageResponse { ok }))
}

pub(crate) async fn cancel_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<ManageRequest>,
) -> Result<Json<ManageResponse>, RtDbError> {
    run_manage_op(&state, &headers, &body.db, &id, ManageOp::Cancel).await
}

pub(crate) async fn pause_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<ManageRequest>,
) -> Result<Json<ManageResponse>, RtDbError> {
    run_manage_op(&state, &headers, &body.db, &id, ManageOp::Pause).await
}

pub(crate) async fn resume_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<ManageRequest>,
) -> Result<Json<ManageResponse>, RtDbError> {
    run_manage_op(&state, &headers, &body.db, &id, ManageOp::Resume).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListRequest {
    db: String,
}

#[derive(Serialize)]
pub(crate) struct ListResponse {
    schedules: Vec<ScheduleInfo>,
}

pub(crate) async fn list_schedules_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<ListRequest>,
) -> Result<Json<ListResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    let schedules = list_schedules_scoped(&state, &principal, &body.db).await?;
    Ok(Json(ListResponse { schedules }))
}
