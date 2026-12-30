//! Database lifecycle admin routes: create/delete/list, push schema, export/
//! import/clone, and per-db stats (table rows/sizes + quota usage).

use std::sync::Arc;

use crate::http_api::ApiPath;
use crate::http_api::ApiQuery;
use axum::Json;
use axum::body::Body;
use axum::extract::{Extension, State};

use axum::http::HeaderMap;
use axum::response::Response;
use serde::{Deserialize, Serialize};

use crate::error::RtDbError;
use crate::http_api::ApiJson;
use crate::schema::{SchemaDef, SchemaDefExt};
use crate::{AppState, db, snapshot};

use super::{AdminPrincipal, OkResponse, audit_admin};

#[derive(Deserialize)]
pub(super) struct CreateDbRequest {
    name: String,
}

pub(super) async fn create_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<CreateDbRequest>,
) -> Result<Json<CreateDbResponse>, RtDbError> {
    let creation_id = db::create_database(&state.pool, &body.name).await?;
    Ok(Json(CreateDbResponse {
        ok: true,
        creation_id,
    }))
}

#[derive(Serialize)]
pub(super) struct CreateDbResponse {
    ok: bool,
    #[serde(rename = "creationId")]
    creation_id: String,
}

#[derive(Deserialize)]
pub(super) struct DeleteDbRequest {
    name: String,
    confirm: String,
    /// Optional: refuse (CONFLICT, nothing deleted) unless the database's
    /// current creation identity equals this.
    #[serde(default, rename = "expectedCreationId")]
    expected_creation_id: Option<String>,
}

/// `POST /admin/delete-db` — admin-gated, typed-confirmation-guarded deletion
/// of a database. `confirm` must equal `name` exactly (a typed guard against
/// accidental deletion; the dashboard gates its delete button on the same
/// match). Beyond `drop_database`'s durable cleanup (schema CASCADE + rows in
/// `rtdb_auth.databases` / `machine_tokens` / `allowlist` / `rtdb.storage_index`),
/// evicts the in-memory state too: cached schema, the subscription shard, and
/// the committer channel mapping. Live `/sync` connections to the deleted db
/// will fail on their next op — acceptable for a deleted database.
pub(super) async fn delete_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<DeleteDbRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    if body.confirm != body.name {
        return Err(RtDbError::bad_request(
            "confirmation does not match database name",
        ));
    }
    db::drop_database_if(
        &state.pool,
        &body.name,
        body.expected_creation_id.as_deref(),
    )
    .await?;
    state.schemas.invalidate(&body.name).await;
    state.realtime.subs.drop_db(&body.name).await;
    state.realtime.committers.drop_db(&body.name).await;
    if state.config.multi_instance.enabled {
        // The owner of this database may be another replica.
        crate::notify::publish_db_dropped(&state.pool, &state.runtime.instance_id, &body.name)
            .await;
    }
    // ENH-011: drop the cached storage-usage entry so a future db that reuses
    // this name doesn't read a stale byte count from before the drop.
    state.limits.quotas.evict(&body.name);
    Ok(Json(OkResponse { ok: true }))
}

#[derive(Deserialize)]
pub(super) struct PushSchemaRequest {
    db: String,
    schema: SchemaDef,
}

pub(super) async fn push_schema(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<PushSchemaRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    // RT-123: the cap rejects only a push that would grow the db past it —
    // the live table count feeds `check_table_quota` so a table-count-neutral
    // re-push on a db already over a lowered cap stays admitted.
    let current_tables = db::load_schema(&state.pool, &body.db)
        .await?
        .map(|schema| schema.tables.len())
        .unwrap_or(0);
    body.schema
        .check_table_quota(state.runtime.hot.load().max_tables_per_db, current_tables)
        .inspect_err(|_e| {
            state
                .runtime
                .metrics
                .record_quota_rejection(&body.db, crate::metrics::QuotaKind::Tables);
        })?;
    // Routed through the committer (not a direct `ddl::push_schema`): a push
    // can backfill document values (ttl defaultDurationMs, computed fields),
    // and those writes belong in the single-writer turn — which also re-runs
    // the subscriptions of backfilled and changed tables (`handle_push_schema`).
    state
        .realtime
        .committers
        .push_schema(&body.db, body.schema)
        .await?;
    Ok(Json(OkResponse { ok: true }))
}

#[derive(Serialize)]
pub(super) struct DatabasesResponse {
    databases: Vec<String>,
}

pub(super) async fn list_dbs(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
) -> Result<Json<DatabasesResponse>, RtDbError> {
    let databases = db::list_databases(&state.pool).await?;
    Ok(Json(DatabasesResponse { databases }))
}

#[derive(Deserialize)]
pub(super) struct ExportDbParams {
    db: String,
}

/// Streams `db`'s current schema and every document in every table as JSONL
/// (see `snapshot::export_stream` — bounded memory via a keyset-paginated
/// batch cursor, byte-identical to the buffered `snapshot::export_database`
/// that `clone-db` uses); a plain app-level companion to host-level `pg_dump`
/// for seed data and clone-to-dev workflows.
pub(super) async fn export_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<ExportDbParams>,
) -> Result<Response, RtDbError> {
    if !db::database_exists(&state.pool, &params.db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    let schema = state.schemas.get(&state.pool, &params.db).await?;
    let stream = snapshot::export_stream(state.pool.clone(), params.db.clone(), (*schema).clone())?;

    Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/x-ndjson")
        .body(Body::from_stream(stream))
        .map_err(|err| {
            tracing::error!(error = %err, "export response build failed");
            RtDbError::internal("export failed")
        })
}

#[derive(Deserialize)]
pub(super) struct ImportDbParams {
    db: String,
}

/// Loads a JSONL snapshot produced by `export_db` back into `db` (see
/// `snapshot::import_lines`), refreshing the schema cache with whatever schema
/// the snapshot applied.
///
/// The body is consumed line-by-line through `snapshot::jsonl_lines`, so server
/// memory stays bounded by the per-line cap (`snapshot::MAX_SNAPSHOT_LINE_BYTES`)
/// instead of the whole snapshot — a body of any size imports in bounded
/// memory, and a transport-interrupted body (hyper detects truncation on
/// declared-length/chunked framing) aborts with the transaction rolled back.
/// A close at a full-record boundary is indistinguishable from completion
/// without a manifest; the line cap catches over-long lines as `BAD_REQUEST`.
///
/// ARC-002: the target must be EMPTY — no schema with table rows. Import bypasses
/// the per-db committer (it writes document tables directly), so importing into a
/// live, populated database would race the single-writer invariant and corrupt
/// serialization. Every legitimate caller (clone-db, backup restore, a CLI
/// round-trip) already targets a fresh database; a non-empty target is rejected
/// with CONFLICT up front.
///
/// RT-023: the import is held to the per-db table and storage caps
/// (`snapshot::ImportQuotas`), as a push-schema or a mutate is. A rejected
/// import answers `507 QUOTA_EXCEEDED`.
pub(super) async fn import_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<ImportDbParams>,
    body: Body,
) -> Result<Json<OkResponse>, RtDbError> {
    snapshot::ensure_target_empty(&state.pool, &params.db).await?;
    let quotas = import_quotas(&state);
    let mut lines = snapshot::jsonl_lines(body.into_data_stream());
    match snapshot::import_lines(&state.pool, &params.db, &mut lines, &quotas).await {
        Ok(applied) => {
            state.schemas.put(&params.db, applied.clone()).await;
            announce_schema(&state, &params.db).await;
            // The import commits outside the committer, so nothing else
            // re-runs the live queries already open on the empty target.
            state
                .realtime
                .subs
                .refan(&state.pool, &params.db, &applied)
                .await;
            if state.config.multi_instance.enabled {
                crate::notify::publish_invalidate_all(
                    &state.pool,
                    &state.runtime.instance_id,
                    &params.db,
                )
                .await;
            }
            Ok(Json(OkResponse { ok: true }))
        }
        Err(err) => {
            state.schemas.invalidate(&params.db).await;
            // A failed commit can have an unknown outcome.
            announce_schema(&state, &params.db).await;
            Err(err)
        }
    }
}

/// Tells peer replicas to reload `db`'s schema after a write that bypassed
/// the committer.
async fn announce_schema(state: &AppState, db: &str) {
    if state.config.multi_instance.enabled {
        crate::notify::publish_schema_changed(&state.pool, &state.runtime.instance_id, db).await;
    }
}

#[derive(Deserialize)]
pub(super) struct CloneDbParams {
    from: String,
    to: String,
}

/// Clones `from` into a freshly created `to` in one server-side step: exports
/// `from`'s schema + documents and replays them into `to` (which must not
/// already exist), preserving ids, `createdAt`, and `version`. Scope matches
/// `export-db`/`import-db` exactly — schema and documents only; storage blobs
/// and scheduled transactions are not part of the snapshot format and are not
/// copied. On an import failure after `to` is created, the empty `to` database
/// is left in place for the operator to delete (consistent with `import-db`'s
/// no-cleanup behavior) and its cache entry is dropped. See ENH-009.
///
/// RT-023: like any other import, a clone is held to the per-db table and
/// storage caps, so a source that is over the cap (it grew under a higher cap)
/// is not duplicated past it: `507 QUOTA_EXCEEDED`, and `to` is left as the
/// empty database this route created.
pub(super) async fn clone_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<CloneDbParams>,
) -> Result<Json<OkResponse>, RtDbError> {
    if params.from == params.to {
        return Err(RtDbError::bad_request(
            "cannot clone a database onto itself; choose a different destination name",
        ));
    }
    if !db::database_exists(&state.pool, &params.from).await? {
        return Err(RtDbError::not_found("source database not found"));
    }
    if db::database_exists(&state.pool, &params.to).await? {
        return Err(RtDbError::bad_request(
            "destination database already exists",
        ));
    }
    // Export before creating `to` so a read failure leaves nothing behind.
    let schema = state.schemas.get(&state.pool, &params.from).await?;
    let jsonl = snapshot::export_database(&state.pool, &params.from, &schema).await?;
    db::create_database(&state.pool, &params.to).await?;
    let quotas = import_quotas(&state);
    match snapshot::import_database(&state.pool, &params.to, &jsonl, &quotas).await {
        Ok(applied) => {
            state.schemas.put(&params.to, applied).await;
            announce_schema(&state, &params.to).await;
            Ok(Json(OkResponse { ok: true }))
        }
        Err(err) => {
            state.schemas.invalidate(&params.to).await;
            announce_schema(&state, &params.to).await;
            Err(err)
        }
    }
}

/// The live per-db caps an import is held to (RT-023).
fn import_quotas(state: &AppState) -> snapshot::ImportQuotas {
    snapshot::ImportQuotas::from_hot(
        &state.runtime.hot.load(),
        state.limits.quotas.clone(),
        state.runtime.metrics.clone(),
        state.runtime.schema_gate.clone(),
    )
}

#[derive(Serialize)]
pub(super) struct TableStat {
    name: String,
    #[serde(rename = "rowCount")]
    row_count: i64,
    #[serde(rename = "sizeBytes")]
    size_bytes: i64,
}

#[derive(Serialize)]
pub(super) struct DbStatsResponse {
    tables: Vec<TableStat>,
    #[serde(rename = "totalSizeBytes")]
    total_size_bytes: i64,
    #[serde(rename = "tablesQuota")]
    tables_quota: usize,
    #[serde(rename = "tablesUsed")]
    tables_used: usize,
    #[serde(rename = "storageQuotaBytes")]
    storage_quota_bytes: u64,
    #[serde(rename = "storageUsedBytes")]
    storage_used_bytes: u64,
    #[serde(rename = "subsQuota")]
    subs_quota: usize,
    #[serde(rename = "subsUsed")]
    subs_used: usize,
    #[serde(rename = "creationId")]
    creation_id: String,
}

pub(super) async fn db_stats(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<DbStatsResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    let schema_def = state.schemas.get(&state.pool, &db).await?;
    let pg_schema = crate::ddl::pg_schema(&db);

    let mut tables = Vec::with_capacity(schema_def.tables.len());
    let mut total_size_bytes: i64 = 0;
    for name in schema_def.tables.keys() {
        let pg_table = crate::ddl::pg_table(name);
        // Identifiers are system-generated from the validated db name + pushed (lowercased,
        // length-capped) table name, so double-quoting via format! is safe — same pattern as
        // mutation_log.rs. COUNT always returns exactly one row.
        let count_sql = format!("SELECT COUNT(*) FROM \"{pg_schema}\".\"{pg_table}\"");
        let row_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql))
            .fetch_one(&state.pool)
            .await?;
        // Size via the injection-safe %I.%I regclass form, names $n-bound.
        let size_bytes: i64 =
            sqlx::query_scalar("SELECT pg_total_relation_size(format('%I.%I', $1, $2))::bigint")
                .bind(&pg_schema)
                .bind(&pg_table)
                .fetch_one(&state.pool)
                .await?;
        total_size_bytes += size_bytes;
        tables.push(TableStat {
            name: name.clone(),
            row_count,
            size_bytes,
        });
    }
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    let hot = state.runtime.hot.load();
    let subs_used = state.realtime.subs.count_for_db(&db).await;
    // RT-125 follow-up: under `RTDB_MULTI_INSTANCE` the in-memory count is one
    // replica's slice, so the advertised figure adds the other replicas' fresh
    // `rtdb.sub_registry` rows (the same heartbeat the subs-cap check sums).
    // A registry read failure keeps the local count with a warning — the
    // subscribe arm's documented fail-open policy.
    let subs_used = if state.config.multi_instance.enabled {
        match state
            .limits
            .quotas
            .sub_registry()
            .others_count(&state.pool, &state.runtime.instance_id, &db)
            .await
        {
            Ok(others) => subs_used.saturating_add(usize::try_from(others).unwrap_or(0)),
            Err(e) => {
                tracing::warn!(db = %db, error = %e, "db stats: registry read failed, reporting local subs only");
                subs_used
            }
        }
    } else {
        subs_used
    };
    // `storageUsedBytes` is the quota basis itself (UsageCache::measure: doc
    // tables + blobs, engine bookkeeping such as the change log excluded) so
    // the advertised figure is what enforcement acts on — not the doc-tables
    // subtotal below (`totalSizeBytes`), which once diverged from it by ~1 GiB
    // on a change-log-heavy db (the-cube b8d4af5).
    let storage_used_bytes = crate::quota::UsageCache::measure(&state.pool, &db).await?;
    Ok(Json(DbStatsResponse {
        tables,
        total_size_bytes,
        tables_quota: hot.max_tables_per_db,
        tables_used: schema_def.tables.len(),
        storage_quota_bytes: hot.max_storage_bytes_per_db,
        storage_used_bytes,
        subs_quota: hot.max_subs_per_db,
        subs_used,
        creation_id: db::creation_id(&state.pool, &db)
            .await?
            .ok_or_else(|| RtDbError::not_found("unknown database"))?,
    }))
}

// ============================================================================
// SEC-103: per-database anonymous-access toggle.
// ============================================================================

/// `GET /admin/db/{db}/anonymous-access` — returns whether the database has
/// opted in to anonymous principal access. The instance-wide boot gate
/// `RTDB_AUTH_ANONYMOUS_ENABLED` is NOT reflected here (it is a boot-time
/// config, not a per-db property); this reports only the per-db flag.
#[derive(Serialize)]
pub(super) struct AnonymousAccessResponse {
    enabled: bool,
}

pub(super) async fn get_anonymous_access(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<AnonymousAccessResponse>, RtDbError> {
    let (enabled,): (bool,) = sqlx::query_as(
        "SELECT COALESCE((
            SELECT anonymous_enabled FROM rtdb_auth.databases WHERE name = $1
        ), FALSE)",
    )
    .bind(&db)
    .fetch_one(&state.pool)
    .await?;
    Ok(Json(AnonymousAccessResponse { enabled }))
}

/// `PATCH /admin/db/{db}/anonymous-access` — opts the database in to (or out
/// of) anonymous principal access. The instance-wide boot gate
/// `RTDB_AUTH_ANONYMOUS_ENABLED` must be on for the per-db flag to take effect
/// (anon minting is refused at `POST /auth/anonymous` while the master kill is
/// off); this per-db flag is the additional gate checked at `authorize`. Sets
/// the `rtdb_auth.databases.anonymous_enabled` column; the database must exist.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PatchAnonymousAccessRequest {
    enabled: bool,
}

pub(super) async fn patch_anonymous_access(
    State(state): State<Arc<AppState>>,
    Extension(principal): Extension<AdminPrincipal>,
    headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<PatchAnonymousAccessRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    // The locked subquery returns the pre-update value for the audit row.
    let before: Option<bool> = sqlx::query_scalar(
        "UPDATE rtdb_auth.databases AS d SET anonymous_enabled = $1 \
         FROM (SELECT name, anonymous_enabled AS before FROM rtdb_auth.databases \
               WHERE name = $2 FOR UPDATE) AS old \
         WHERE d.name = old.name RETURNING old.before",
    )
    .bind(body.enabled)
    .bind(&db)
    .fetch_optional(&state.pool)
    .await?;
    let Some(before) = before else {
        return Err(RtDbError::not_found(format!(
            "database '{db}' is not registered (create it before toggling anonymous access)"
        )));
    };
    tracing::info!(db = %db, enabled = body.enabled, "anonymous-access toggled");
    audit_admin(
        &state,
        principal,
        &headers,
        &db,
        "anonymous-access",
        serde_json::json!({ "before": before, "after": body.enabled }),
    )
    .await;
    Ok(Json(OkResponse { ok: true }))
}

// ============================================================================
// Per-database verified-email opt-in (Plot Pals saves): admits every
// principal with a verified email, beside the exact allowlist.
// ============================================================================

/// `GET /admin/db/{db}/verified-email-access` — whether the database admits
/// every verified-email principal without an allowlist entry. Mirrors
/// `get_anonymous_access`: an unregistered database reads as FALSE.
#[derive(Serialize)]
pub(super) struct VerifiedEmailAccessResponse {
    enabled: bool,
}

pub(super) async fn get_verified_email_access(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<VerifiedEmailAccessResponse>, RtDbError> {
    let enabled = crate::auth::db_allows_verified_email(&state.pool, &db).await?;
    Ok(Json(VerifiedEmailAccessResponse { enabled }))
}

/// `PATCH /admin/db/{db}/verified-email-access` — opt the database in to (or
/// out of) admitting every verified-email principal. The flag is read live at
/// `authorize`, so disabling it denies previously admitted users on their
/// next op while the exact allowlist keeps its entries. Guests (anonymous
/// principals) are unaffected: they still require the separate anonymous
/// opt-in. Sets `rtdb_auth.databases.verified_email_enabled`; the database
/// must exist.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PatchVerifiedEmailAccessRequest {
    enabled: bool,
}

pub(super) async fn patch_verified_email_access(
    State(state): State<Arc<AppState>>,
    Extension(principal): Extension<AdminPrincipal>,
    headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<PatchVerifiedEmailAccessRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    // The locked subquery returns the pre-update value for the audit row.
    let before: Option<bool> = sqlx::query_scalar(
        "UPDATE rtdb_auth.databases AS d SET verified_email_enabled = $1 \
         FROM (SELECT name, verified_email_enabled AS before FROM rtdb_auth.databases \
               WHERE name = $2 FOR UPDATE) AS old \
         WHERE d.name = old.name RETURNING old.before",
    )
    .bind(body.enabled)
    .bind(&db)
    .fetch_optional(&state.pool)
    .await?;
    let Some(before) = before else {
        return Err(RtDbError::not_found(format!(
            "database '{db}' is not registered (create it before toggling verified-email access)"
        )));
    };
    tracing::info!(db = %db, enabled = body.enabled, "verified-email-access toggled");
    audit_admin(
        &state,
        principal,
        &headers,
        &db,
        "verified-email-access",
        serde_json::json!({ "before": before, "after": body.enabled }),
    )
    .await;
    Ok(Json(OkResponse { ok: true }))
}

// ============================================================================
// Per-database read-only freeze.
// ============================================================================

/// `GET /admin/db/{db}/readonly` — whether the database is frozen read-only.
/// Mirrors `get_anonymous_access`: an unregistered database reads as FALSE
/// rather than 404ing on the read.
#[derive(Serialize)]
pub(super) struct ReadOnlyResponse {
    #[serde(rename = "readOnly")]
    read_only: bool,
}

pub(super) async fn get_readonly(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<ReadOnlyResponse>, RtDbError> {
    let read_only = crate::db::is_read_only(&state.pool, &db).await?;
    Ok(Json(ReadOnlyResponse { read_only }))
}

/// `PATCH /admin/db/{db}/readonly` — freeze (or unfreeze) the database. While
/// frozen, the committer's Mutate arm rejects every client-plane document
/// write with `READ_ONLY`; reads, subscriptions, admin surfaces, and system
/// writes (scheduled fires, workflow advances, TTL reaping) are unaffected.
/// Returns 404 for an unregistered database.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PatchReadOnlyRequest {
    #[serde(rename = "readOnly")]
    read_only: bool,
}

pub(super) async fn patch_readonly(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiJson(body): ApiJson<PatchReadOnlyRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    let registered = crate::db::set_read_only(&state.pool, &db, body.read_only).await?;
    if !registered {
        return Err(RtDbError::not_found(format!(
            "database '{db}' is not registered (create it before toggling the read-only freeze)"
        )));
    }
    tracing::info!(db = %db, readOnly = body.read_only, "readonly freeze toggled");
    Ok(Json(OkResponse { ok: true }))
}

#[derive(Serialize)]
pub(super) struct QuiesceResponse {
    quiesced: bool,
    generation: i64,
}

/// `GET /admin/db/{db}/quiesce` — read the quiesce state and generation, so
/// an operator can discover a persisted fence across a restart (404 for an
/// unregistered database).
pub(super) async fn get_quiesce(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<QuiesceResponse>, RtDbError> {
    let Some((quiesced, generation)) = crate::db::quiesce_state(&state.pool, &db).await? else {
        return Err(RtDbError::not_found("database not found"));
    };
    Ok(Json(QuiesceResponse {
        quiesced,
        generation,
    }))
}

/// `POST /admin/db/{db}/quiesce` — close local client-write admission and
/// place a barrier behind all work already queued for this database. This
/// first implementation is intentionally single-instance only; multi-instance
/// callers receive CONFLICT until the generation is coordinated across owners.
pub(super) async fn quiesce_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<QuiesceResponse>, RtDbError> {
    // Detach the lifecycle from this request future: an admin client that
    // disconnects mid-quiesce must not cancel the sequence between the
    // persisted fence and the lease bookkeeping.
    let committers = state.realtime.committers.clone();
    let generation = tokio::spawn(async move { committers.quiesce(&db).await })
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "quiesce task failed");
            RtDbError::internal("quiesce failed")
        })??;
    Ok(Json(QuiesceResponse {
        quiesced: true,
        generation,
    }))
}

/// `DELETE /admin/db/{db}/quiesce` — reopen local client-write admission.
pub(super) async fn unquiesce_db(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<QuiesceResponse>, RtDbError> {
    let generation = _headers
        .get("x-rtdb-quiesce-generation")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or_else(|| RtDbError::bad_request("x-rtdb-quiesce-generation is required"))?;
    let committers = state.realtime.committers.clone();
    tokio::spawn(async move { committers.unquiesce(&db, generation).await })
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "unquiesce task failed");
            RtDbError::internal("unquiesce failed")
        })??;
    Ok(Json(QuiesceResponse {
        quiesced: false,
        generation,
    }))
}
