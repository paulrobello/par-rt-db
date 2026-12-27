//! Admin machine-token routes: mint, revoke, and list a database's tokens,
//! plus the enrollment-grant create/revoke admin surface.

use std::sync::Arc;

use crate::http_api::{ApiPath, ApiQuery};
use axum::Json;
use axum::extract::{Extension, State};

use axum::http::HeaderMap;
use par_rt_db_core::host_capability::HostCapability;
use par_rt_db_core::insert_values::InsertValues;
use serde::{Deserialize, Serialize};
use sqlx::types::Json as SqlJson;

use crate::error::RtDbError;
use crate::http_api::ApiJson;
use crate::{AppState, auth, db};

use super::{AdminPrincipal, OkResponse, audit_admin};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct MintTokenRequest {
    db: String,
    name: String,
    #[serde(default)]
    expires_at: Option<i64>,
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    schema_read: bool,
    #[serde(default)]
    tables: Option<Vec<String>>,
    /// Host machine authorization: optional host capability; the field's
    /// absence (`None`) mints legacy semantics unchanged.
    #[serde(default)]
    host_capability: Option<HostCapability>,
    /// PA-008: optional single-owner boundary; the field's absence (`None`)
    /// mints legacy semantics unchanged (not owner-scoped).
    #[serde(default)]
    owner: Option<String>,
    /// Optional per-table insert rules; absent mints a token whose inserts are
    /// not restricted by content.
    #[serde(default)]
    insert_values: Option<InsertValues>,
}

#[derive(Serialize)]
pub(super) struct MintTokenResponse {
    #[serde(rename = "tokenId")]
    token_id: String,
    token: String,
}

pub(super) async fn mint_token(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<MintTokenRequest>,
) -> Result<Json<MintTokenResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &body.db).await? {
        return Err(RtDbError::bad_request("unknown database"));
    }
    let tables = body.tables.filter(|tables| !tables.is_empty());
    let insert_values = body.insert_values.filter(|rules| !rules.is_empty());
    auth::tokens::validate_token_restrictions(
        &state.pool,
        &body.db,
        Some(&body.name),
        body.expires_at,
        tables.as_deref(),
        body.owner.as_deref(),
        insert_values.as_ref(),
    )
    .await?;
    let (token_id, token) = auth::tokens::mint_token_with_schema_read(
        &state.pool,
        &body.db,
        &body.name,
        body.expires_at,
        body.read_only,
        tables.as_deref(),
        body.host_capability.as_ref(),
        body.schema_read,
        body.owner.as_deref(),
        insert_values.as_ref(),
    )
    .await?;
    Ok(Json(MintTokenResponse { token_id, token }))
}

#[derive(Deserialize)]
pub(super) struct RevokeTokenRequest {
    #[serde(rename = "tokenId")]
    token_id: String,
}

pub(super) async fn revoke_token(
    State(state): State<Arc<AppState>>,
    Extension(principal): Extension<AdminPrincipal>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<RevokeTokenRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    auth::tokens::revoke_token(&state.pool, &body.token_id).await?;
    if state.config.audit_log_enabled {
        // Revocation keeps the row, so the owning db is still readable.
        let db_name: Option<String> =
            sqlx::query_scalar("SELECT db_name FROM rtdb_auth.machine_tokens WHERE id = $1")
                .bind(&body.token_id)
                .fetch_optional(&state.pool)
                .await
                .unwrap_or_else(|error| {
                    tracing::error!(error = %error, "revoke-token audit: db lookup failed");
                    None
                });
        audit_admin(
            &state,
            principal,
            &headers,
            db_name.as_deref().unwrap_or("*"),
            "revoke-token",
            serde_json::json!({ "tokenId": body.token_id }),
        )
        .await;
    }
    Ok(Json(OkResponse { ok: true }))
}

/// PATCH /admin/token/{tokenId} body: a FULL REPLACE of the token's table
/// allowlist (the-cube incident 2026-12-15: a token scoped before a new
/// table existed needed a secret-rotating re-mint to gain it). An empty
/// array is the documented no-restriction form — the same `Some([])`
/// contract mint and `authorize_table` already share. Unknown fields are
/// rejected with the RT-017 strictness; `expiresAt`/`readOnly`/capability
/// edits are deliberately out of scope (rotate those by re-minting).
/// Preserves a PATCH field's three states: absent → `None` (unchanged, via
/// `serde(default)`), `null` → `Some(None)` (clear), a value → `Some(Some(v))`.
/// A bare `Option::deserialize` would collapse `null` into absent, which for
/// `tables` widens the token to unrestricted.
fn deserialize_edit<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

/// PATCH body; at least one field must be present.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct UpdateTokenRequest {
    /// Absent = unchanged; `null` and `[]` both mean no restriction (the same
    /// reading mint-token gives them).
    #[serde(default, deserialize_with = "deserialize_edit")]
    tables: Option<Option<Vec<String>>>,
    /// PA-008 owner scope. Absent = unchanged; `null` = clear (back to
    /// full-row access); a string = set.
    #[serde(default, deserialize_with = "deserialize_edit")]
    owner: Option<Option<String>>,
    /// Per-table insert rules. Absent = unchanged; `null` and `{}` = clear; an
    /// object = replace all rules.
    #[serde(default, deserialize_with = "deserialize_edit")]
    insert_values: Option<Option<InsertValues>>,
}

/// Updates a machine token's `tables` allowlist in place and returns the
/// updated record (the same shape `GET /admin/tokens` lists). The change is
/// live per-op: WS principals re-read the allowlist through
/// `principal_ctx_live`, HTTP resolves fresh per request.
pub(super) async fn update_token(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiPath(token_id): ApiPath<String>,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> Result<Json<TokenRow>, RtDbError> {
    // Decoded here so a shape error never echoes serde's text to the client.
    let body: UpdateTokenRequest = serde_json::from_value(body).map_err(|error| {
        tracing::debug!(error = %error, "invalid update-token body");
        RtDbError::bad_request(
            "invalid request body: only `tables` (array of strings or null), \
             `owner` (string or null) and `insertValues` (object of \
             {field, values} per table, or null) are accepted",
        )
    })?;
    if body.tables.is_none() && body.owner.is_none() && body.insert_values.is_none() {
        return Err(RtDbError::bad_request(
            "missing field: tables, owner or insertValues",
        ));
    }
    let edit_tables = body.tables.is_some();
    let tables = body.tables.flatten().filter(|tables| !tables.is_empty());
    let new_owner = body.owner.as_ref().and_then(|o| o.as_deref());
    let edit_rules = body.insert_values.is_some();
    let new_rules = body
        .insert_values
        .flatten()
        .filter(|rules| !rules.is_empty());
    type StoredScope = (String, Option<Vec<String>>, Option<SqlJson<InsertValues>>);
    let stored: Option<StoredScope> = sqlx::query_as(
        "SELECT db_name, tables, insert_values FROM rtdb_auth.machine_tokens WHERE id = $1",
    )
    .bind(&token_id)
    .fetch_optional(&state.pool)
    .await?;
    let Some((db_name, stored_tables, stored_rules)) = stored else {
        return Err(RtDbError::not_found("unknown token id"));
    };
    // The rules and the allowlist constrain each other, so an edit of either
    // is judged against the pair it would leave behind. Stored tables are left
    // out of an owner-only edit: a since-dropped table must not block it.
    let rules_after = if edit_rules {
        new_rules.clone()
    } else {
        stored_rules.map(|SqlJson(rules)| rules)
    };
    let check_rules = (edit_tables || edit_rules)
        .then_some(rules_after.as_ref())
        .flatten();
    let tables_after = if edit_tables || check_rules.is_none() {
        tables.clone()
    } else {
        stored_tables
    };
    auth::tokens::validate_token_restrictions(
        &state.pool,
        &db_name,
        None,
        None,
        tables_after.as_deref(),
        new_owner,
        check_rules,
    )
    .await?;
    type TokenRowDb = (
        String,
        String,
        i64,
        bool,
        Option<i64>,
        bool,
        Option<Vec<String>>,
        Option<serde_json::Value>,
        bool,
        Option<String>,
        Option<SqlJson<InsertValues>>,
    );
    let row: Option<TokenRowDb> = sqlx::query_as(
        "UPDATE rtdb_auth.machine_tokens \
         SET tables = CASE WHEN $5::boolean THEN $2::text[] ELSE tables END, \
             owner = CASE WHEN $3::text IS NULL AND $4::boolean THEN NULL ELSE COALESCE($3, owner) END, \
             insert_values = CASE WHEN $7::boolean THEN $6::jsonb ELSE insert_values END \
         WHERE id = $1 \
         RETURNING id, name, created_at, revoked, expires_at, read_only, tables, capability, schema_read, owner, insert_values",
    )
    .bind(&token_id)
    .bind(&tables)
    .bind(new_owner)
    .bind(body.owner.is_some()) // true only when the field was present (set or clear)
    .bind(edit_tables)
    .bind(new_rules.map(SqlJson))
    .bind(edit_rules)
    .fetch_optional(&state.pool)
    .await?;
    let Some((
        id,
        name,
        created_at,
        revoked,
        expires_at,
        read_only,
        tables,
        capability,
        schema_read,
        owner,
        insert_values,
    )) = row
    else {
        return Err(RtDbError::not_found("unknown token id"));
    };
    state
        .realtime
        .subs
        .revoke_out_of_scope(&db_name, &id, tables.as_deref())
        .await;
    if body.owner.is_some() {
        // The owner scope changed (set or cleared): every subscription this
        // token registered was admitted under the old scope's row filter, so
        // revoke them all — clients re-subscribe under the new scope.
        state.realtime.subs.revoke_token_subs(&db_name, &id).await;
    }
    // Same fail-closed capability decode as the list route.
    let host_capability = capability
        .map(serde_json::from_value::<HostCapability>)
        .transpose()
        .map_err(|_| RtDbError::internal("stored machine-token capability is invalid"))?;
    Ok(Json(TokenRow {
        id,
        name,
        created_at,
        revoked,
        expires_at,
        read_only,
        schema_read,
        tables,
        owner,
        host_capability,
        insert_values: insert_values.map(|SqlJson(rules)| rules),
    }))
}

// --- Enrollment grants (host-machine-auth) ---------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct CreateEnrollmentGrantRequest {
    db: String,
    name: String,
    capability: HostCapability,
    expires_at: i64,
    #[serde(default)]
    token_expires_at: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct EnrollmentGrantResponse {
    grant_id: String,
    grant: String,
    db: String,
    capability: HostCapability,
    expires_at: i64,
}

pub(super) async fn create_enrollment_grant(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<CreateEnrollmentGrantRequest>,
) -> Result<Json<EnrollmentGrantResponse>, RtDbError> {
    let created = auth::enrollment::create_grant(
        &state.pool,
        &body.db,
        &body.name,
        &body.capability,
        body.expires_at,
        body.token_expires_at,
    )
    .await?;
    Ok(Json(EnrollmentGrantResponse {
        grant_id: created.grant_id,
        grant: created.grant,
        db: created.db,
        capability: created.capability,
        expires_at: created.expires_at,
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RevokeEnrollmentGrantRequest {
    #[serde(rename = "grantId")]
    grant_id: String,
}

pub(super) async fn revoke_enrollment_grant(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<RevokeEnrollmentGrantRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    auth::enrollment::revoke_grant(&state.pool, &body.grant_id).await?;
    Ok(Json(OkResponse { ok: true }))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TokenRow {
    id: String,
    name: String,
    created_at: i64,
    revoked: bool,
    expires_at: Option<i64>,
    read_only: bool,
    schema_read: bool,
    tables: Option<Vec<String>>,
    /// PA-008: the token kind — absent = legacy (not owner-scoped, full-row
    /// access), a string = the single owner the token is scoped to. Omitted
    /// when unset (the same convention `hostCapability` uses) so strict
    /// published decoders survive the additive field on a rolling upgrade.
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    host_capability: Option<HostCapability>,
    /// Per-table insert rules, omitted when unset for the same reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    insert_values: Option<InsertValues>,
}

#[derive(Serialize)]
pub(super) struct TokensResponse {
    tokens: Vec<TokenRow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TokensParams {
    db: String,
    /// Audit 2026-11-11 (SEC-003): filter to never-expiring credentials.
    /// `true` lists only tokens whose `expires_at` IS NULL (candidates for
    /// rotation); `false` only tokens with an expiry; absent lists all. A
    /// request-side filter, not a response-shape change, so no client DTO
    /// mirrors are needed — old clients simply never send it.
    #[serde(default)]
    never_expires: Option<bool>,
}

pub(super) async fn list_tokens(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<TokensParams>,
) -> Result<Json<TokensResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &params.db).await? {
        return Err(RtDbError::bad_request("unknown database"));
    }
    // The tri-state filter binds as a parameter (`NULL` = no filter, `true` =
    // only never-expiring, `false` = only expiring) so the statement stays a
    // static &str — no interpolated SQL, values bind via $n.
    // Column order matches the SELECT below; aliased to keep clippy's
    // type-complexity lint happy without inlining a token-row tuple into the
    // signature.
    type TokenRowDb = (
        String,
        String,
        i64,
        bool,
        Option<i64>,
        bool,
        Option<Vec<String>>,
        Option<serde_json::Value>,
        bool,
        Option<String>,
        Option<SqlJson<InsertValues>>,
    );
    let rows: Vec<TokenRowDb> = sqlx::query_as(
        "SELECT id, name, created_at, revoked, expires_at, read_only, tables, capability, schema_read, owner, insert_values \
         FROM rtdb_auth.machine_tokens \
         WHERE db_name = $1 \
           AND CASE WHEN $2 IS NULL THEN true \
                    WHEN $2 THEN expires_at IS NULL \
                    ELSE expires_at IS NOT NULL END \
         ORDER BY created_at",
    )
    .bind(&params.db)
    .bind(params.never_expires)
    .fetch_all(&state.pool)
    .await?;
    let mut tokens = Vec::with_capacity(rows.len());
    for (
        id,
        name,
        created_at,
        revoked,
        expires_at,
        read_only,
        tables,
        capability,
        schema_read,
        owner,
        insert_values,
    ) in rows
    {
        // Stored capabilities were validated at mint time; a row that fails
        // to parse is a server bug and fails closed rather than listing a
        // capability the server would not enforce.
        let host_capability = capability
            .map(serde_json::from_value::<HostCapability>)
            .transpose()
            .map_err(|_| RtDbError::internal("stored machine-token capability is invalid"))?;
        tokens.push(TokenRow {
            id,
            name,
            created_at,
            revoked,
            expires_at,
            read_only,
            schema_read,
            tables,
            owner,
            host_capability,
            insert_values: insert_values.map(|SqlJson(rules)| rules),
        });
    }
    Ok(Json(TokensResponse { tokens }))
}
