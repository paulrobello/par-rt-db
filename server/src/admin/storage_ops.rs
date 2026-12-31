//! Admin file-storage routes: list, upload (raw body), and idempotent delete.
//! Mirrors the per-db machine-token handlers in `http_api`; storage is not
//! per-row so there is no owner to bypass — the admin gate alone guards these.

use std::sync::Arc;

use crate::http_api::ApiPath;
use axum::Json;
use axum::extract::{Extension, Request, State};
use axum::http::{HeaderMap, header::CONTENT_TYPE};
use serde::Serialize;

use crate::error::RtDbError;
use crate::http_api::AdmissionEpoch;
use crate::{AppState, db, storage};

use super::OkResponse;

#[derive(Serialize)]
pub(super) struct AdminStorageListResponse {
    files: Vec<storage::FileMeta>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AdminStorageUploadResponse {
    id: String,
}

/// `GET /admin/db/{db}/storage` — list stored files (metadata only), newest
/// first. A cached cold guard covers databases that predate the storage feature.
/// Startup ensures retain out-of-band dropped-table self-healing.
pub(super) async fn admin_storage_list(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<AdminStorageListResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    storage::ensure_table_cached(&state.pool, &db).await?;
    let files = storage::list(&state.pool, &db, storage::ListVisibility::All, 1000, 0).await?;
    Ok(Json(AdminStorageListResponse { files }))
}

/// `POST /admin/db/{db}/storage` — admin upload (raw body). Mirrors
/// `http_api::upload_handler` exactly: ensure_table, the live `max_file_size`
/// check (clamped to `HARD_MAX_FILE_SIZE`), sha256, `storage::put`, and
/// `metrics.record_upload()`. The route carries `DefaultBodyLimit::disable` so
/// `to_bytes` is the sole ceiling (SEC-008).
pub(super) async fn admin_storage_upload(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    Extension(admission_epoch): Extension<AdmissionEpoch>,
    ApiPath(db): ApiPath<String>,
    request: Request,
) -> Result<Json<AdminStorageUploadResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    if db::is_quiesced(&state.pool, &db).await? {
        return Err(RtDbError::read_only());
    }
    storage::ensure_table_cached(&state.pool, &db).await?;
    let content_type = _headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    storage::check_content_type(content_type.as_deref())?;
    let limit = crate::config::HARD_MAX_FILE_SIZE.min(state.runtime.hot.load().max_file_size);
    let bytes = axum::body::to_bytes(request.into_body(), limit)
        .await
        .map_err(|_| {
            RtDbError::payload_too_large(format!("upload exceeds max file size of {limit} bytes"))
        })?;
    let size = bytes.len() as i64;
    let sha256 = storage::sha256_hex_bytes(&bytes);
    let id = storage::put_with_epoch(
        &state.pool,
        &db,
        &sha256,
        size,
        content_type.as_deref(),
        // SEC-118: admin uploads stay owner-less (NULL) — system-initiated,
        // matching how ownerField treats admin writes. Admin reads/writes via
        // this route bypass per-row enforcement either way.
        None,
        &bytes,
        Some(admission_epoch.0),
    )
    .await?;
    state.runtime.metrics.record_upload();
    Ok(Json(AdminStorageUploadResponse { id }))
}

/// `DELETE /admin/db/{db}/storage/{id}` — idempotent delete. Both the per-db
/// blob row and the global `storage_index` row are removed (atomic, in one tx
/// inside `storage::delete`), so the public serve URL 404s afterward.
pub(super) async fn admin_storage_delete(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    Extension(admission_epoch): Extension<AdmissionEpoch>,
    ApiPath((db, id)): ApiPath<(String, String)>,
) -> Result<Json<OkResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    if db::is_quiesced(&state.pool, &db).await? {
        return Err(RtDbError::read_only());
    }
    storage::delete_with_epoch(&state.pool, &db, &id, Some(admission_epoch.0)).await?;
    Ok(Json(OkResponse { ok: true }))
}
