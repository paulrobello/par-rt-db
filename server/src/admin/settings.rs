//! Admin hot-config routes: redacted config read-back and a live PATCH that
//! validates, persists, and swaps the runtime `HotConfig`. Secrets collapse to
//! configured-bools; hot values are shown in full.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};

use crate::AppState;
use crate::error::RtDbError;
use crate::http_api::ApiJson;

use super::login::{AdminMember, admin_members};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ConfigResponse {
    port: u16,
    public_url: String,
    github_base_url: String,
    github_api_url: String,
    database_url_configured: bool,
    admin_key_configured: bool,
    github_configured: bool,
    google_configured: bool,
    gitlab_configured: bool,
    oidc_configured: bool,
    storage_signed_urls: SignedUrlsView,
    hot: crate::config::HotConfig,
    version: &'static str,
    git_commit: &'static str,
    admins: Vec<AdminMember>,
}

/// Read-only view of the boot-pinned `RTDB_STORAGE_REQUIRE_SIGNED_URLS` scope.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SignedUrlsView {
    /// `off`, `all`, or `databases`.
    mode: &'static str,
    /// Listed databases; empty unless `mode` is `databases`.
    databases: Vec<String>,
}

/// Builds the redacted config view from current boot + hot state. Secrets never
/// appear: `admin_key`, OAuth secrets, and `database_url` (which embeds DB
/// credentials) collapse to configured-bools; hot values are shown in full.
async fn build_config_response(state: &AppState) -> Result<ConfigResponse, RtDbError> {
    let cfg = &state.config;
    let hot = state.runtime.hot.load();
    Ok(ConfigResponse {
        port: cfg.port,
        public_url: cfg.public_url.clone(),
        github_base_url: cfg.oauth.github.base_url.clone(),
        github_api_url: cfg.oauth.github.api_url.clone(),
        database_url_configured: !cfg.database_url.is_empty(),
        admin_key_configured: !cfg.admin_key.is_empty(),
        github_configured: cfg.oauth.github.client_id.is_some()
            && cfg.oauth.github.client_secret.is_some(),
        google_configured: cfg.oauth.google.client_id.is_some()
            && cfg.oauth.google.client_secret.is_some(),
        gitlab_configured: cfg.oauth.gitlab.client_id.is_some()
            && cfg.oauth.gitlab.client_secret.is_some(),
        oidc_configured: cfg.oauth.oidc.client_id.is_some()
            && cfg.oauth.oidc.client_secret.is_some()
            && cfg.oauth.oidc.authorize_url.is_some()
            && cfg.oauth.oidc.token_url.is_some()
            && cfg.oauth.oidc.userinfo_url.is_some(),
        storage_signed_urls: SignedUrlsView {
            mode: cfg.storage.require_signed_urls.mode(),
            databases: cfg.storage.require_signed_urls.databases(),
        },
        hot: (**hot).clone(),
        version: env!("CARGO_PKG_VERSION"),
        git_commit: env!("BUILD_GIT_COMMIT"),
        admins: admin_members(&state.pool).await?,
    })
}

/// `GET /admin/config` — redacted running configuration (boot masked, hot shown
/// in full) plus build identity and the admin allowlist.
pub(super) async fn get_config(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
) -> Result<Json<ConfigResponse>, RtDbError> {
    Ok(Json(build_config_response(&state).await?))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HotConfigPatch {
    allowed_origins: Option<Vec<String>>,
    session_ttl_days: Option<i64>,
    max_file_size: Option<usize>,
    idempotency_ttl_ms: Option<i64>,
    // Per-database resource quotas (ENH-011). 0 = unlimited.
    max_tables_per_db: Option<usize>,
    max_storage_bytes_per_db: Option<u64>,
    max_subs_per_db: Option<usize>,
    change_log_max_rows: Option<usize>,
    per_token_rpm: Option<u32>,
    per_db_rpm: Option<u32>,
}

/// `PATCH /admin/config` — apply a subset patch to the hot config, validate,
/// persist the merged row to `rtdb_config`, swap the `ArcSwap`, and return the
/// new redacted config. Unknown fields (`deny_unknown_fields`) and invalid
/// values are `BadRequest`; each provided field fully replaces the prior value.
///
/// ARC-201/ARC-203: the whole load-apply-save turn runs under
/// `runtime.config_lock` and re-reads the authoritative persisted row while
/// holding it, so concurrent PATCHes serialize and a replica with a stale
/// in-memory view applies its patch onto the latest committed state instead
/// of durably reverting it. After the save it publishes `rtdb_config` with
/// its instance id so every OTHER replica reloads without a restart (see
/// `notify::run_config_listener`). Two replicas patching in the same instant
/// remains a documented residual — the reload happens at lock-acquire, not
/// under a cross-replica CAS — but a sequenced patch chain never reverts an
/// earlier patch, which is the failure mode the audit flagged.
pub(super) async fn patch_config(
    State(state): State<Arc<AppState>>,
    _headers: HeaderMap,
    ApiJson(patch): ApiJson<HotConfigPatch>,
) -> Result<Json<ConfigResponse>, RtDbError> {
    let _guard = state.runtime.config_lock.lock().await;
    // Reload the authoritative row (defaults seed = the current in-memory
    // view; see config::reload_hot_into for why that is exact).
    let mut next: crate::config::HotConfig =
        match crate::config::load_hot(&state.pool, &(**state.runtime.hot.load()).clone()).await? {
            Some(merged) => merged,
            None => (**state.runtime.hot.load()).clone(),
        };
    if let Some(origins) = &patch.allowed_origins {
        next.allowed_origins = origins
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(ttl) = patch.session_ttl_days {
        if ttl < 1 {
            return Err(RtDbError::bad_request("sessionTtlDays must be >= 1"));
        }
        // RT-025: an unbounded TTL overflows the epoch-ms expiry arithmetic
        // (i64::MAX days × 86_400_000 wraps negative → every session born
        // expired). 3650 days is 10 years — far past any session policy.
        if ttl > crate::config::MAX_SESSION_TTL_DAYS {
            return Err(RtDbError::bad_request(format!(
                "sessionTtlDays must be <= {} (10 years)",
                crate::config::MAX_SESSION_TTL_DAYS
            )));
        }
        next.session_ttl_days = ttl;
    }
    if let Some(size) = patch.max_file_size {
        if size == 0 {
            return Err(RtDbError::bad_request("maxFileSize must be > 0"));
        }
        // SEC-008: reject an over-ceiling value at PATCH time so the persisted
        // row can't advertise a limit `http_api` silently clamps back down to
        // `HARD_MAX_FILE_SIZE` (2 GiB). Without this, the configured value
        // and the enforced value disagree.
        if size > crate::config::HARD_MAX_FILE_SIZE {
            return Err(RtDbError::bad_request(format!(
                "maxFileSize must be <= {} bytes (hard ceiling)",
                crate::config::HARD_MAX_FILE_SIZE
            )));
        }
        next.max_file_size = size;
    }
    if let Some(ttl) = patch.idempotency_ttl_ms {
        if ttl <= 0 {
            return Err(RtDbError::bad_request("idempotencyTtlMs must be > 0"));
        }
        next.idempotency_ttl_ms = ttl;
    }
    // Unsigned u32 fields reject negative/overflow values during extraction.
    // 0 disables the ceiling, so every representable value is valid.
    if let Some(limit) = patch.per_token_rpm {
        next.per_token_rpm = limit;
    }
    if let Some(limit) = patch.per_db_rpm {
        next.per_db_rpm = limit;
    }
    // Quota caps (ENH-011): unsigned types forbid negatives, and 0 means
    // unlimited (no cap), so there is no lower bound to enforce and no hard
    // upper ceiling — an operator can set whatever limit they want live.
    if let Some(cap) = patch.max_tables_per_db {
        next.max_tables_per_db = cap;
    }
    // Change-feed retention: 0 restores the default; anything else clamps to
    // MIN_MAX_ROWS (a floor of a few dozen rows would expire every cursor).
    if let Some(cap) = patch.change_log_max_rows {
        next.change_log_max_rows = if cap == 0 {
            crate::change_log::DEFAULT_MAX_ROWS
        } else {
            cap.max(crate::change_log::MIN_MAX_ROWS)
        };
    }
    if let Some(cap) = patch.max_storage_bytes_per_db {
        next.max_storage_bytes_per_db = cap;
    }
    if let Some(cap) = patch.max_subs_per_db {
        next.max_subs_per_db = cap;
    }
    if !next.origins_valid() {
        return Err(RtDbError::bad_request(
            "allowedOrigins contains an invalid origin",
        ));
    }
    crate::config::save_hot(&state.pool, &next).await?;
    state.runtime.hot.store(Arc::new(next));
    // ARC-201: converge the other replicas (payload = instance id, the
    // config listener's self-dedupe key). A failed NOTIFY never fails the
    // PATCH — the change is already persisted, and the peers' reload on
    // their next (re)connect or the next patch's authoritative reload still
    // converges them.
    if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
        .bind(crate::notify::CONFIG_CHANNEL)
        .bind(&state.runtime.instance_id)
        .execute(&state.pool)
        .await
    {
        tracing::error!(
            error = %e,
            "config patch: pg_notify failed; peers converge on their next reconnect"
        );
    }
    Ok(Json(build_config_response(&state).await?))
}
