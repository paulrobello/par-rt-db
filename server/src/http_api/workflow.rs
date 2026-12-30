//! Workflow handlers: start, list, cancel, signal (ARC-008 split; pure
//! move from the former single-file `http_api.rs`).

use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::http_api::ApiPath;
use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;

use crate::AppState;
use crate::error::RtDbError;
use crate::http_api::schedule::ManageRequest;
use crate::http_api::{ApiJson, authed};
use crate::protocol::{WorkflowInfo, WorkflowSpec, WorkflowStatus};
use crate::rate_limit::check_http_rate_limits;
use crate::workflows;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StartWorkflowRequest {
    db: String,
    spec: WorkflowSpec,
}

#[derive(Serialize)]
pub(crate) struct StartWorkflowResponse {
    id: String,
}

/// `POST /api/workflows`: start a run. ARC-006: the single start path —
/// spec validation, the FM-29 table-scope check, the freeze gate, scheduler
/// warm-up, and the SEC-001 enqueuer capture all live in `workflows::start`.
pub(crate) async fn start_workflow_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<StartWorkflowRequest>,
) -> Result<Json<StartWorkflowResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    let id = workflows::start(
        &state,
        Some(&principal),
        &body.db,
        &body.spec,
        workflows::FreezePolicy::Enforce,
    )
    .await?;
    Ok(Json(StartWorkflowResponse { id }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListWorkflowsRequest {
    db: String,
    #[serde(default)]
    status: Option<WorkflowStatus>,
}

#[derive(Serialize)]
pub(crate) struct ListWorkflowsResponse {
    workflows: Vec<WorkflowInfo>,
}

/// RT-061: a tables-restricted machine token may not act on a run whose spec
/// targets a table outside its allowlist. The allowlist is read live; an
/// unknown id falls through to the op's own no-op/404 and a spec that no
/// longer parses fails closed.
pub(crate) async fn authorize_run_scope(
    state: &AppState,
    principal: &crate::auth::Principal,
    db: &str,
    id: &str,
) -> Result<(), RtDbError> {
    let ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
    // PA-008 (RT-311): an owner-scoped token is refused on workflow cancel —
    // resuming/cancelling a run drives its bypass-principal writes, the same
    // hazard that refuses POST /api/workflows start. Refuse before the early
    // tables-return (an owner-scoped token has tables=None).
    crate::auth::refuse_owner_scope_control_flow(&ctx)?;
    if !ctx.tables.as_ref().is_some_and(|tables| !tables.is_empty()) {
        return Ok(());
    }
    workflows::ensure_table_cached(&state.pool, db).await?;
    crate::db::validate_db_name(db)?;
    let schema = crate::ddl::pg_schema(db);
    let row: Option<(serde_json::Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT spec FROM \"{schema}\".workflows WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(&state.pool)
    .await?;
    if let Some((spec_json,)) = row {
        let spec: WorkflowSpec = serde_json::from_value(spec_json).map_err(|err| {
            tracing::error!(error = %err, db, %id, "failed to deserialize workflow spec");
            RtDbError::internal("failed to read workflow spec")
        })?;
        crate::txn::authorize_spec_tables(&ctx, &spec)?;
        crate::txn::authorize_deferred_spec_inserts(&ctx, &state.pool, &state.schemas, db, &spec)
            .await?;
    }
    Ok(())
}

/// The runs a principal may see. An owner-scoped token is refused: a run
/// carries its whole spec and no owner (RT-440). RT-061: a tables-restricted
/// machine token sees only runs whose every step targets a table on its allowlist; every
/// other principal sees them all. An unparsable stored spec is hidden from a
/// restricted token (fail closed).
pub(crate) async fn list_workflows_scoped(
    state: &AppState,
    principal: &crate::auth::Principal,
    db: &str,
    status: Option<&WorkflowStatus>,
) -> Result<Vec<WorkflowInfo>, RtDbError> {
    let ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
    crate::auth::refuse_owner_scope_control_flow(&ctx)?;
    let mut runs = workflows::list_guarded(state, db, status).await?;
    if !ctx.tables.as_ref().is_some_and(|tables| !tables.is_empty()) {
        return Ok(runs);
    }
    crate::db::validate_db_name(db)?;
    let schema = crate::ddl::pg_schema(db);
    let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, spec FROM \"{schema}\".workflows"
    )))
    .fetch_all(&state.pool)
    .await?;
    let visible: std::collections::HashSet<String> = rows
        .into_iter()
        .filter(|(_, spec_json)| {
            serde_json::from_value::<WorkflowSpec>(spec_json.clone())
                .is_ok_and(|spec| crate::txn::authorize_spec_tables(&ctx, &spec).is_ok())
        })
        .map(|(id, _)| id)
        .collect();
    runs.retain(|info| visible.contains(&info.id));
    Ok(runs)
}

/// `POST /api/workflows/list`: the db's runs, newest first (optional status
/// filter; capped at 100 like the WS arm).
pub(crate) async fn list_workflows_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<ListWorkflowsRequest>,
) -> Result<Json<ListWorkflowsResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    let workflows =
        list_workflows_scoped(&state, &principal, &body.db, body.status.as_ref()).await?;
    Ok(Json(ListWorkflowsResponse { workflows }))
}

#[derive(Serialize)]
pub(crate) struct CancelWorkflowResponse {
    pub(crate) cancelled: bool,
}

/// `POST /api/workflows/{id}/cancel`: flip a non-terminal run to `cancelled`
/// (`false` for a missing or already-terminal run — a no-op, not an error).
pub(crate) async fn cancel_workflow_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<ManageRequest>,
) -> Result<Json<CancelWorkflowResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    authorize_run_scope(&state, &principal, &body.db, &id).await?;
    let cancelled = workflows::cancel_guarded(&state, &principal, &body.db, &id).await?;
    Ok(Json(CancelWorkflowResponse { cancelled }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SignalWorkflowRequest {
    db: String,
    name: String,
    #[serde(default)]
    payload: Option<serde_json::Value>,
}

#[derive(Serialize)]
pub(crate) struct SignalWorkflowResponse {
    pub(crate) delivered: bool,
}

/// `POST /api/workflows/{id}/signal`: deliver an out-of-band signal to a
/// waiting run (spec §HTTP) — typed 404/409s, latest-wins payload.
pub(crate) async fn signal_workflow_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(id): ApiPath<String>,
    ApiJson(body): ApiJson<SignalWorkflowRequest>,
) -> Result<Json<SignalWorkflowResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db, 1).await?;
    // PA-008 (RT-311): the owner-scope refusal for signal lives in
    // `workflows::signal_guarded`, the shared chokepoint for this HTTP handler
    // and the WS `SignalWorkflow` arm, so both transports are covered.
    workflows::signal_guarded(&state, &principal, &body.db, &id, &body.name, body.payload).await?;
    Ok(Json(SignalWorkflowResponse { delivered: true }))
}
