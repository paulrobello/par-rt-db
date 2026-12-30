//! Admin schema routes: read/preview schema, browse schema history, restore to
//! a captured snapshot, and run a directive migration through the committer.

use std::sync::Arc;

use crate::http_api::ApiPath;
use crate::http_api::ApiQuery;
use axum::Json;
use axum::extract::{Extension, State};

use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};

use crate::error::RtDbError;
use crate::http_api::ApiJson;
use crate::schema::{SchemaDef, SchemaDefExt};
use crate::{AppState, db, schema_history};

use super::AdminPrincipal;

pub(super) async fn get_schema(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<crate::schema::SchemaDef>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    let schema = state.schemas.get(&state.pool, &db).await?;
    Ok(Json((*schema).clone()))
}

/// `GET /admin/db/{db}/schema/json-schema` — the pushed schema compiled to a
/// JSON Schema (draft 2020-12) document, one `$defs` entry per table.
pub(super) async fn get_json_schema(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<serde_json::Value>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    let schema = state.schemas.get(&state.pool, &db).await?;
    Ok(Json(crate::schema::export_json_schema(&schema)))
}

#[derive(Deserialize)]
pub(super) struct HistoryParams {
    #[serde(default)]
    limit: Option<i64>,
    #[serde(default)]
    offset: Option<i64>,
}

/// `GET /admin/db/{db}/schema/history` — newest-first list of captured schema
/// snapshots (metadata only; the blob lives at the per-version route). Clamps
/// `limit` to [1, 1000] and floors `offset` at 0. Always on: `schema_history`
/// self-heals on first read for databases created before this feature shipped.
pub(super) async fn schema_history_list(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiQuery(params): ApiQuery<HistoryParams>,
) -> Result<Json<serde_json::Value>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    let limit = params.limit.unwrap_or(100).clamp(1, 1000);
    let offset = params.offset.unwrap_or(0).max(0);
    let entries = schema_history::list(&state.pool, &db, limit, offset).await?;
    Ok(Json(serde_json::json!({ "entries": entries })))
}

/// `GET /admin/db/{db}/schema/history/{version}` — one full snapshot, including
/// the `schema` JSON blob. 404 on a database or version that does not exist.
pub(super) async fn schema_history_get(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath((db, version)): ApiPath<(String, i64)>,
) -> Result<Json<schema_history::HistoryEntry>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    schema_history::get(&state.pool, &db, version)
        .await?
        .map(Json)
        .ok_or_else(|| RtDbError::not_found("schema version not found"))
}

#[derive(Deserialize)]
pub(super) struct PreviewSchemaRequest {
    schema: SchemaDef,
}

/// `POST /admin/db/{db}/schema/preview` — advisory diff of a pending schema
/// against the database's currently-applied one. Validates the pending schema
/// (invalid → 400) and reports what an additive-only push would ADD and what it
/// would have to drop or change (and therefore would reject). Does NOT apply,
/// does NOT touch `state.schemas` — `ddl::push_schema` remains the
/// authoritative gate.
pub(super) async fn preview_schema(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<PreviewSchemaRequest>,
) -> Result<Json<crate::schema_diff::SchemaDiff>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    body.schema.validate()?;
    let current = db::load_schema(&state.pool, &db).await?;
    let schema = crate::ddl::as_stored(&body.schema)?;
    let diff = crate::schema_diff::diff(current.as_ref(), &schema);
    Ok(Json(diff))
}

/// `POST /admin/db/{db}/migrate` — admin schema migration through the committer
/// (serialized with concurrent writes; runs the subs/op-feed/audit/webhook taps
/// on the durable result). `dryRun` rolls back and publishes nothing. Reuses
/// `migrate::MigrateRequest` directly: it already carries `rename_all =
/// "camelCase"`, so the wire body is `{directives, dryRun}`.
pub(super) async fn admin_migrate(
    State(state): State<Arc<AppState>>,
    Extension(principal): Extension<AdminPrincipal>,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<crate::migrate::MigrateRequest>,
) -> Result<Json<crate::migrate::MigrateResult>, RtDbError> {
    // SEC-108: `principal` is stashed by `require_admin_mw`.
    // SEC-107: `evalExpr` has two execution paths. The legacy path interpolates
    // client-supplied SQL text (`expr`/`where`) directly into an `UPDATE … WHERE`
    // — a denylist over SQL text cannot be made sound, so containment is enforced
    // structurally here: a LEGACY `evalExpr` (either `expr` or `where` carrying
    // a raw-SQL string) is admitted only under the root `admin_key`
    // (`AdminPrincipal::Key`), never under a delegated credential (dashboard
    // cookie session, `Session`; OAuth allowlist admin, `User`). A delegated
    // admin must not reach `rtdb_auth.machine_tokens`/`sessions`/`admins` or
    // other tenants' documents through raw SQL. This gate is about the caller,
    // and for the root key it is not the whole boundary: the raw SQL runs as
    // the server's database role, so `apply_eval_expr` additionally refuses
    // the legacy arm unless that role is confined to the database (IMP-001).
    // The TYPED path (ENH-020 — a closed `ValueExpr` /
    // `FilterExpr` with every literal bound and every field schema-validated) has
    // no SQL-injection surface by construction, so it is available to delegated
    // admins for safe backfills. All other directives (renameField/etc.) are
    // unaffected. The typed/legacy mix is additionally rejected at compile time
    // in `apply_eval_expr`.
    if !matches!(principal, AdminPrincipal::Key)
        && body.directives.iter().any(|d| {
            matches!(
                d,
                crate::migrate::Directive::EvalExpr {
                    expr: crate::migrate::ExprSource::Legacy(_),
                    ..
                } | crate::migrate::Directive::EvalExpr {
                    where_clause: Some(crate::migrate::CondSource::Legacy(_)),
                    ..
                }
            )
        })
    {
        return Err(RtDbError::forbidden(
            "legacy raw-SQL evalExpr requires the root admin key (use the typed ValueExpr form)",
        ));
    }
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    let result = state.realtime.committers.migrate(&db, body).await?;
    Ok(Json(result))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RestoreSchemaRequest {
    version: i64,
    confirm: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RestoreSchemaResponse {
    ok: bool,
    restored_to: i64,
}

/// `POST /admin/db/{db}/schema/restore` — restore the database's schema shape
/// (and therefore its live `doc`-jsonb-compatible table/index shape) to a
/// captured `schema_history` snapshot. Serialized through the committer like
/// `admin_migrate`; the destructive reconcile runs inside the committer's
/// serialized turn. `confirm` must equal the db name (typed guard, mirrors
/// `delete-db`). Body: `{version, confirm}`; the target snapshot is resolved by
/// `version` from `schema_history`. The restore captures the OUTGOING schema
/// first (so it is itself undoable) and the INCOMING schema after (so the
/// latest history row still equals the live schema). Document jsonb data on
/// surviving tables is preserved — only redundant typed/index copies are
/// dropped, never the `doc` column.
pub(super) async fn restore_schema(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<RestoreSchemaRequest>,
) -> Result<Json<RestoreSchemaResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    // Typed guard: confirm must equal the db name (mirrors delete-db).
    if body.confirm != db {
        return Err(RtDbError::bad_request(
            "confirm must equal the database name",
        ));
    }
    let restored_to = state
        .realtime
        .committers
        .restore_schema(&db, body.version)
        .await?;
    Ok(Json(RestoreSchemaResponse {
        ok: true,
        restored_to,
    }))
}
