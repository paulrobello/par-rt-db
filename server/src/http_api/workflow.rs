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
    check_http_rate_limits(&state, &principal, &body.db).await?;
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

/// `POST /api/workflows/list`: the db's runs, newest first (optional status
/// filter; capped at 100 like the WS arm).
pub(crate) async fn list_workflows_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<ListWorkflowsRequest>,
) -> Result<Json<ListWorkflowsResponse>, RtDbError> {
    let principal = authed(&state, &headers, &body.db).await?;
    check_http_rate_limits(&state, &principal, &body.db).await?;
    let workflows = workflows::list_guarded(&state, &body.db, body.status.as_ref()).await?;
    Ok(Json(ListWorkflowsResponse { workflows }))
}

#[derive(Serialize)]
pub(crate) struct CancelWorkflowResponse {
    cancelled: bool,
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
    check_http_rate_limits(&state, &principal, &body.db).await?;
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
    delivered: bool,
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
    check_http_rate_limits(&state, &principal, &body.db).await?;
    workflows::signal_guarded(&state, &principal, &body.db, &id, &body.name, body.payload).await?;
    Ok(Json(SignalWorkflowResponse { delivered: true }))
}
