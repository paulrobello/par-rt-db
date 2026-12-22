//! Admin identity & access: key login/logout, dashboard admins, db allowlist.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::http_api::ApiQuery;
use axum::Json;
use axum::extract::{ConnectInfo, Extension, State};
use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION, header::SET_COOKIE};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::error::RtDbError;
use crate::http_api::ApiJson;
use crate::{AppState, auth, db};

use super::{AdminPrincipal, OkResponse, audit_admin};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AdminLoginRequest {
    admin_key: String,
}

/// `POST /admin/login` — validates the admin key (constant-time, the same
/// compare `authenticate_admin` runs) and, on success, issues the SEC-001
/// HttpOnly session cookie plus the readable SEC-106 admin CSRF nonce. On a bad
/// key we 401 without touching the cookies. The credential written is
/// `state.config.admin_key` (the trusted configured value), never the raw
/// request body, so a `;`-laden guess cannot inject cookie attributes —
/// `set_session_cookie` validates regardless.
///
/// SEC-109: per-IP rate limiting bounds brute-force over this public endpoint.
/// Each failure (rate-limited or bad key) increments the
/// `rtdb_admin_auth_failures_total` counter and logs at WARN — a burst of those
/// is the brute-force signal operators alert on.
pub(super) async fn admin_login(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    ApiJson(body): ApiJson<AdminLoginRequest>,
) -> Result<Response, RtDbError> {
    // SEC-109: per-IP fixed-window rate limit. 0 = off (the default); a
    // non-zero value like 10 means one IP gets 10 attempts/minute before 429.
    // Checked BEFORE the ct_eq so a flood of guesses never reaches the
    // compare. RT-090: on a deploy that trusts forwarding headers (the
    // shipped compose trusts them from every peer), a rotating
    // X-Forwarded-For mints a fresh bucket per guess, so `check_ip_with_peer`
    // also charges a second bucket keyed on the bare TCP peer address — the
    // guesses stop at 10x the per-IP limit no matter what the headers say.
    let ip_key = crate::http_api::client_ip_key(
        &headers,
        addr.ip(),
        state.config.trusted_proxy,
        &state.config.trusted_proxy_cidrs,
    );
    let limit = state.config.limits.admin_per_ip_rpm;
    match crate::rate_limit::check_ip_with_peer(
        &state.limits.rate_limiter,
        state.config.trusted_proxy,
        "admin_login",
        "admin_login_peer",
        &ip_key,
        addr.ip(),
        limit,
    )
    .await
    {
        crate::rate_limit::RateDecision::Denied { retry_after_secs } => {
            state.runtime.metrics.record_admin_auth_failure();
            tracing::warn!(
                ip = %ip_key,
                "admin login rate-limited (limit {} rpm)",
                limit
            );
            return Err(RtDbError::rate_limited(retry_after_secs));
        }
        crate::rate_limit::RateDecision::Allowed => {}
    }

    // SEC-110: defense-in-depth — never authenticate against an empty key.
    // `Config::from_env` rejects this at boot, but `admin_login` does its own
    // ct_eq (not through `authenticate_admin`), so guard here too.
    if state.config.admin_key.trim().is_empty() {
        state.runtime.metrics.record_admin_auth_failure();
        tracing::warn!(ip = %ip_key, "admin login rejected: admin key not configured");
        return Err(RtDbError::unauthorized("invalid admin key"));
    }

    let valid = body
        .admin_key
        .as_bytes()
        .ct_eq(state.config.admin_key.as_bytes());
    if !bool::from(valid) {
        state.runtime.metrics.record_admin_auth_failure();
        tracing::warn!(ip = %ip_key, "admin login rejected: bad key");
        return Err(RtDbError::unauthorized("invalid admin key"));
    }
    // SEC-120: mint a hashed, revocable admin session row and put its plaintext
    // token in the cookie — never the raw `config.admin_key`. The row lands in
    // `/admin/sessions` and is revocable via `DELETE /admin/sessions/{hash}`,
    // so a stolen cookie is revocable without rotating the admin key (which
    // would also invalidate every outstanding signed storage URL). The TTL
    // mirrors the OAuth session TTL (`session_ttl_days`, default 30) so the
    // cookie Max-Age and the server-side row expire together.
    let ttl_days = state.runtime.hot.load().session_ttl_days;
    let admin_session_token = auth::session::create_admin_session(&state.pool, ttl_days).await?;
    let secure = state.config.cookie_secure
        || auth::cookie::request_is_secure(&headers, state.config.trusted_proxy);
    let cookie =
        auth::cookie::set_session_cookie(&admin_session_token, secure, ttl_days as u64 * 86_400)?;
    // SEC-106: mint the readable CSRF nonce alongside the session cookie. The
    // dashboard reads it via `document.cookie` and echoes it in the
    // `X-Rtdb-Csrf` header on mutating admin requests; a cross-site forge
    // cannot read the cookie and so cannot set the header. `append` (not
    // `insert`) so both Set-Cookie values reach the browser.
    // RT-034: the nonce is signed and bound to the session token.
    let csrf_value = auth::cookie::admin_csrf_signed_value(
        &state.limits.signed_url_key,
        &admin_session_token,
        &db::random_token(),
    );
    let csrf_cookie = auth::cookie::set_admin_csrf_cookie(&csrf_value, secure)?;
    let mut resp = StatusCode::NO_CONTENT.into_response();
    resp.headers_mut().append(SET_COOKIE, cookie);
    resp.headers_mut().append(SET_COOKIE, csrf_cookie);
    Ok(resp)
}

/// `POST /admin/logout` — clears the SEC-001 session cookie and SEC-106 CSRF
/// nonce, and deletes the matching `rtdb_auth.admin_sessions` row (SEC-004:
/// clearing the cookie alone left the server-side session valid until TTL, so
/// a stolen or logged-out cookie kept working). Idempotent: a missing row is
/// fine. A deletion failure is logged and the cookies are still cleared — a
/// transient DB hiccup must not trap the operator in a logged-in state.
pub(super) async fn admin_logout(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Some(token) = auth::cookie::session_cookie(&headers)
        && let Err(err) = auth::session::delete_admin_session(&state.pool, token).await
    {
        tracing::warn!(error = %err, "admin: failed to delete admin session at logout");
    }
    // RT-032: admin surfaces also accept the session as the Authorization
    // bearer, so a logout presented that way must invalidate the session
    // too. delete_admin_session hashes-and-looks-up, so a bearer holding the
    // admin KEY itself hashes to no session row and is a harmless no-op.
    if let Some(value) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        && let Some(token) = value.strip_prefix("Bearer ")
        && let Err(err) = auth::session::delete_admin_session(&state.pool, token).await
    {
        tracing::warn!(error = %err, "admin: failed to delete bearer session at logout");
    }
    let mut resp = StatusCode::NO_CONTENT.into_response();
    resp.headers_mut()
        .append(SET_COOKIE, auth::cookie::clear_session_cookie());
    resp.headers_mut()
        .append(SET_COOKIE, auth::cookie::clear_admin_csrf_cookie());
    resp
}

#[derive(Deserialize)]
pub(super) struct AllowlistWriteRequest {
    db: String,
    action: String,
    email: String,
}

pub(super) async fn allowlist_write(
    State(state): State<Arc<AppState>>,
    Extension(principal): Extension<AdminPrincipal>,
    headers: HeaderMap,
    ApiJson(body): ApiJson<AllowlistWriteRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &body.db).await? {
        return Err(RtDbError::bad_request("unknown database"));
    }
    let email = crate::auth::normalize_operator_email(&body.email)?;

    match body.action.as_str() {
        "add" => {
            sqlx::query(
                "INSERT INTO rtdb_auth.allowlist (db_name, email) VALUES ($1, $2) \
                 ON CONFLICT (db_name, email) DO NOTHING",
            )
            .bind(&body.db)
            .bind(&email)
            .execute(&state.pool)
            .await?;
        }
        "remove" => {
            sqlx::query("DELETE FROM rtdb_auth.allowlist WHERE db_name = $1 AND email = $2")
                .bind(&body.db)
                .bind(&email)
                .execute(&state.pool)
                .await?;
        }
        other => {
            return Err(RtDbError::bad_request(format!("unknown action '{other}'")));
        }
    }
    audit_admin(
        &state,
        principal,
        &headers,
        &body.db,
        &format!("allowlist-{}", body.action),
        serde_json::json!({ "email": email }),
    )
    .await;

    Ok(Json(OkResponse { ok: true }))
}

#[derive(Deserialize)]
pub(super) struct AllowlistListParams {
    db: String,
}

#[derive(Serialize)]
pub(super) struct AllowlistListResponse {
    emails: Vec<String>,
}

pub(super) async fn allowlist_list(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiQuery(params): ApiQuery<AllowlistListParams>,
) -> Result<Json<AllowlistListResponse>, RtDbError> {
    if !db::database_exists(&state.pool, &params.db).await? {
        return Err(RtDbError::bad_request("unknown database"));
    }

    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT email FROM rtdb_auth.allowlist WHERE db_name = $1 ORDER BY email")
            .bind(&params.db)
            .fetch_all(&state.pool)
            .await?;

    Ok(Json(AllowlistListResponse {
        emails: rows.into_iter().map(|(email,)| email).collect(),
    }))
}

#[derive(Serialize)]
pub(super) struct AdminMember {
    email: String,
    #[serde(skip_serializing_if = "Option::is_none", rename = "githubId")]
    github_id: Option<i64>,
}

#[derive(Serialize)]
pub(super) struct AdminsResponse {
    admins: Vec<AdminMember>,
}

/// All dashboard admins, email-ordered. Shared by `list_admins` and the config
/// read-back so the dashboard can render the allowlist alongside hot config.
pub(super) async fn admin_members(pool: &sqlx::PgPool) -> Result<Vec<AdminMember>, RtDbError> {
    let rows: Vec<(String, Option<i64>)> =
        sqlx::query_as("SELECT email, github_id FROM rtdb_auth.admins ORDER BY email")
            .fetch_all(pool)
            .await?;
    Ok(rows
        .into_iter()
        .map(|(email, github_id)| AdminMember { email, github_id })
        .collect())
}

pub(super) async fn list_admins(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
) -> Result<Json<AdminsResponse>, RtDbError> {
    Ok(Json(AdminsResponse {
        admins: admin_members(&state.pool).await?,
    }))
}

#[derive(Deserialize)]
pub(super) struct AddAdminRequest {
    email: String,
    #[serde(rename = "githubId")]
    github_id: Option<i64>,
}

pub(super) async fn add_admin(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<AddAdminRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    let email = crate::auth::normalize_operator_email(&body.email)?;
    // ON CONFLICT merge: keep any existing github_id if the new one is absent.
    sqlx::query(
        "INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, $2, $3) \
         ON CONFLICT (email) DO UPDATE SET \
            github_id = COALESCE(EXCLUDED.github_id, rtdb_auth.admins.github_id)",
    )
    .bind(&email)
    .bind(body.github_id)
    .bind(crate::db::now_ms())
    .execute(&state.pool)
    .await?;
    Ok(Json(OkResponse { ok: true }))
}

#[derive(Deserialize)]
pub(super) struct RemoveAdminRequest {
    email: String,
}

pub(super) async fn remove_admin(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(body): ApiJson<RemoveAdminRequest>,
) -> Result<Json<OkResponse>, RtDbError> {
    sqlx::query("DELETE FROM rtdb_auth.admins WHERE email = $1")
        .bind(body.email.trim().to_lowercase())
        .execute(&state.pool)
        .await?;
    Ok(Json(OkResponse { ok: true }))
}
