//! Admin hot-config routes: redacted config read-back and a live PATCH that
//! validates, persists, and swaps the runtime `HotConfig`. Secrets collapse to
//! configured-bools; hot values are shown in full.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Extension, State};
use axum::http::HeaderMap;
use serde::Serialize;

use crate::AppState;
use crate::error::RtDbError;
use crate::http_api::ApiJson;

use super::login::{AdminMember, admin_members};
use super::{AdminPrincipal, audit_admin};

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
    hot_sources: HotSourcesView,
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

/// IMP-003: per-field provenance for the ten hot knobs — `"env"` when the
/// running value is what env alone would seed, `"persisted"` when the
/// `rtdb_config` row diverges from the env seed (env edits to that knob are
/// not in effect; change it via `PATCH /admin/config`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HotSourcesView {
    allowed_origins: &'static str,
    session_ttl_days: &'static str,
    max_file_size: &'static str,
    idempotency_ttl_ms: &'static str,
    max_tables_per_db: &'static str,
    max_storage_bytes_per_db: &'static str,
    max_subs_per_db: &'static str,
    change_log_max_rows: &'static str,
    per_token_rpm: &'static str,
    per_db_rpm: &'static str,
}

impl From<crate::config::HotFieldSources> for HotSourcesView {
    fn from(s: crate::config::HotFieldSources) -> Self {
        Self {
            allowed_origins: s.allowed_origins,
            session_ttl_days: s.session_ttl_days,
            max_file_size: s.max_file_size,
            idempotency_ttl_ms: s.idempotency_ttl_ms,
            max_tables_per_db: s.max_tables_per_db,
            max_storage_bytes_per_db: s.max_storage_bytes_per_db,
            max_subs_per_db: s.max_subs_per_db,
            change_log_max_rows: s.change_log_max_rows,
            per_token_rpm: s.per_token_rpm,
            per_db_rpm: s.per_db_rpm,
        }
    }
}

/// Builds the redacted config view from current boot + hot state. Secrets never
/// appear: `admin_key`, OAuth secrets, and `database_url` (which embeds DB
/// credentials) collapse to configured-bools; hot values are shown in full.
async fn build_config_response(state: &AppState) -> Result<ConfigResponse, RtDbError> {
    let cfg = &state.config;
    let hot = state.runtime.hot.load();
    // IMP-003: provenance is the env seed vs the effective overlay. A knob
    // whose env value is in effect reports "env" whether or not the row
    // happens to carry the same value; the operator-facing question this
    // answers is "is my env knob applied", so a differing row value reports
    // "persisted". Boot already failed any unparseable env knob (RT-021), so
    // re-seeding here cannot fail in a healthy process.
    let env_seed = crate::config::HotConfig::from_env().map_err(RtDbError::internal)?;
    let hot_sources = HotSourcesView::from(crate::config::hot_field_sources(&env_seed, &hot));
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
        hot_sources,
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

#[derive(Debug, Default, Clone)]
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

/// IMP-011: hand-rolled deserialization so a wrong-typed PATCH body answers
/// an agent-friendly message that names the field and the accepted range
/// ("perTokenRpm must be an integer in [0, 4294967295]") instead of serde's
/// Rust-type text ("invalid value: integer `-1`, expected u32 at line 1
/// column 17"). Value-range validation stays in the `check_*` fns the PATCH
/// handler already runs; this is type-and-shape validation only.
impl<'de> serde::Deserialize<'de> for HotConfigPatch {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = serde_json::Value::deserialize(d)?;
        let obj = match value {
            serde_json::Value::Object(map) => map,
            other => {
                return Err(D::Error::custom(format!(
                    "PATCH /admin/config expects a JSON object with camelCase hot-config field names, got {}",
                    json_type_name(&other)
                )));
            }
        };
        let mut patch = Self::default();
        for (key, val) in obj {
            macro_rules! unsigned {
                ($slot:ident, $name:literal, $ty:ty) => {
                    patch.$slot = Some(
                        <$ty>::try_from(de_u64($name, &val).map_err(D::Error::custom)?).map_err(
                            |_| {
                                D::Error::custom(format!(
                                    "{} must be an integer in [0, {}]",
                                    $name,
                                    <$ty>::MAX
                                ))
                            },
                        )?,
                    )
                };
            }
            match key.as_str() {
                "allowedOrigins" => {
                    patch.allowed_origins = Some(de_string_list(&val).map_err(D::Error::custom)?);
                }
                "sessionTtlDays" => {
                    patch.session_ttl_days =
                        Some(de_i64("sessionTtlDays", &val).map_err(D::Error::custom)?);
                }
                "maxFileSize" => unsigned!(max_file_size, "maxFileSize", usize),
                "idempotencyTtlMs" => {
                    patch.idempotency_ttl_ms =
                        Some(de_i64("idempotencyTtlMs", &val).map_err(D::Error::custom)?);
                }
                "maxTablesPerDb" => unsigned!(max_tables_per_db, "maxTablesPerDb", usize),
                "maxStorageBytesPerDb" => {
                    unsigned!(max_storage_bytes_per_db, "maxStorageBytesPerDb", u64)
                }
                "maxSubsPerDb" => unsigned!(max_subs_per_db, "maxSubsPerDb", usize),
                "changeLogMaxRows" => unsigned!(change_log_max_rows, "changeLogMaxRows", usize),
                "perTokenRpm" => {
                    patch.per_token_rpm =
                        Some(de_u32("perTokenRpm", &val).map_err(D::Error::custom)?);
                }
                "perDbRpm" => {
                    patch.per_db_rpm = Some(de_u32("perDbRpm", &val).map_err(D::Error::custom)?);
                }
                unknown => {
                    return Err(D::Error::custom(format!(
                        "unknown field `{unknown}`; valid fields: allowedOrigins, \
                         sessionTtlDays, maxFileSize, idempotencyTtlMs, maxTablesPerDb, \
                         maxStorageBytesPerDb, maxSubsPerDb, changeLogMaxRows, perTokenRpm, \
                         perDbRpm"
                    )));
                }
            }
        }
        Ok(patch)
    }
}

/// IMP-011 helper: what a non-object PATCH body actually was, for the error
/// message.
fn json_type_name(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "a boolean",
        serde_json::Value::Number(_) => "a number",
        serde_json::Value::String(_) => "a string",
        serde_json::Value::Array(_) => "an array",
        serde_json::Value::Object(_) => "an object",
    }
}

/// IMP-011 helper: a JSON number as `u32`, with the range named in the error.
fn de_u32(field: &str, v: &serde_json::Value) -> Result<u32, String> {
    let out_of_range = || format!("{field} must be an integer in [0, {}]", u32::MAX);
    match v {
        serde_json::Value::Number(n) if n.is_u64() => n
            .as_u64()
            .ok_or_else(out_of_range)
            .and_then(|raw| u32::try_from(raw).map_err(|_| out_of_range())),
        _ => Err(out_of_range()),
    }
}

/// IMP-011 helper: a JSON number as `u64` (usize fields on the patch).
fn de_u64(field: &str, v: &serde_json::Value) -> Result<u64, String> {
    match v {
        serde_json::Value::Number(n) if n.is_u64() => n.as_u64().ok_or_else(|| {
            format!(
                "{field} must be a non-negative integer (a JSON number without a fraction or exponent)"
            )
        }),
        _ => Err(format!(
            "{field} must be a non-negative integer (a JSON number without a fraction or exponent)"
        )),
    }
}

/// IMP-011 helper: a JSON number as `i64` (the two signed patch fields).
fn de_i64(field: &str, v: &serde_json::Value) -> Result<i64, String> {
    match v {
        serde_json::Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| format!("{field} must be an integer in [{}, {}]", i64::MIN, i64::MAX)),
        _ => Err(format!(
            "{field} must be an integer in [{}, {}]",
            i64::MIN,
            i64::MAX
        )),
    }
}

/// IMP-011 helper: `allowedOrigins` is an array of strings; each entry is
/// trimmed and emptied dropped by the PATCH handler, so only the shape is
/// checked here.
fn de_string_list(v: &serde_json::Value) -> Result<Vec<String>, String> {
    match v {
        serde_json::Value::Array(items) => items
            .iter()
            .map(|item| match item {
                serde_json::Value::String(s) => Ok(s.clone()),
                other => Err(format!(
                    "allowedOrigins must be an array of strings, got entry {}",
                    json_type_name(other)
                )),
            })
            .collect(),
        other => Err(format!(
            "allowedOrigins must be an array of strings, got {}",
            json_type_name(other)
        )),
    }
}

/// `{field: {before, after}}` for every hot field the patch changed.
fn config_changes(
    before: &crate::config::HotConfig,
    after: &crate::config::HotConfig,
) -> serde_json::Value {
    let before = serde_json::to_value(before).unwrap_or_default();
    let mut changes = serde_json::Map::new();
    if let Ok(serde_json::Value::Object(after)) = serde_json::to_value(after) {
        for (field, value) in after {
            if before[&field] != value {
                let change = serde_json::json!({ "before": before[&field], "after": value });
                changes.insert(field, change);
            }
        }
    }
    serde_json::Value::Object(changes)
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
    Extension(principal): Extension<AdminPrincipal>,
    headers: HeaderMap,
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
    let before = next.clone();
    if let Some(origins) = &patch.allowed_origins {
        next.allowed_origins = origins
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    // The three bounded fields run the same rules the env seed does
    // (`config::hot`, RT-021), so PATCH and boot can never disagree.
    if let Some(ttl) = patch.session_ttl_days {
        // RT-021: the same rules the env seed enforces, ceiling included
        // (RT-025's 3650 cap lives inside check_session_ttl_days).
        crate::config::check_session_ttl_days("sessionTtlDays", ttl)
            .map_err(RtDbError::bad_request)?;
        next.session_ttl_days = ttl;
    }
    if let Some(size) = patch.max_file_size {
        crate::config::check_max_file_size("maxFileSize", size).map_err(RtDbError::bad_request)?;
        next.max_file_size = size;
    }
    if let Some(ttl) = patch.idempotency_ttl_ms {
        crate::config::check_idempotency_ttl_ms("idempotencyTtlMs", ttl)
            .map_err(RtDbError::bad_request)?;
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
    if let Some(cap) = patch.change_log_max_rows {
        next.change_log_max_rows = crate::config::normalize_change_log_max_rows(cap);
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
    let changes = config_changes(&before, &next);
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
    audit_admin(&state, principal, &headers, "*", "config", changes).await;
    Ok(Json(build_config_response(&state).await?))
}
