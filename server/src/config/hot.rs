//! Runtime-mutable, hot-reloadable configuration (`HotConfig`), split out of
//! `config/mod.rs` (ARC-012). Everything an admin can change via
//! `PATCH /admin/config` without a restart lives here: the persisted-row
//! decode (`PersistedHotConfig`), the origin validator the CORS layer and the
//! OAuth `begin` allowlist both depend on, and the `load_hot`/`save_hot`
//! Postgres round trip. Re-exported from `config::mod` so every existing
//! `crate::config::HotConfig` / `crate::config::HARD_MAX_FILE_SIZE` reference
//! is unaffected.

use serde::{Deserialize, Serialize};

use super::env_parsed;
use crate::error::RtDbError;

/// Hard upper bound on `HotConfig::max_file_size`, enforced at boot seed
/// (`HotConfig::from_env`) and at the upload streaming point
/// (`http_api::upload_handler`). The hot-config value is admin-mutable via
/// `PATCH /admin/config`, so without a compile-time ceiling an admin
/// misconfiguration (or a compromised admin token) could accept arbitrarily
/// large uploads. 2 GiB is the ENH-021 post-streaming ceiling: with the upload
/// path now chunked (1 MiB at a time), memory is decoupled from file size, so
/// this is a disk-quota / DoS guard rather than a memory-safety guard.
/// `RTDB_MAX_FILE_SIZE` (default 50 MiB) is the policy limit an operator tunes
/// per deployment; this const is the hard cap a compromised admin token cannot
/// raise (SEC-008). Raising this is a code change, not a config knob.
/// RT-025: upper bound for `sessionTtlDays` (patch + env). The session
/// expiry arithmetic is epoch-ms; an unbounded days value overflows i64 and
/// wraps every session into "born expired". Ten years is far past any
/// session policy.
pub(crate) const MAX_SESSION_TTL_DAYS: i64 = 3650;

pub(crate) const HARD_MAX_FILE_SIZE: usize = 2 * 1024 * 1024 * 1024;

/// Runtime-mutable, hot-reloadable configuration. Held in `AppState` behind an
/// `Arc<ArcSwap<HotConfig>>` so a `PATCH /admin/config` swap takes effect on the
/// next request with no restart. Persisted as a single jsonb row in `rtdb_config`;
/// seeded from env at first boot.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HotConfig {
    pub allowed_origins: Vec<String>, // RTDB_ALLOWED_ORIGINS, comma-separated, default empty
    pub session_ttl_days: i64,        // RTDB_SESSION_TTL_DAYS, default 30
    pub max_file_size: usize,         // RTDB_MAX_FILE_SIZE, default 50 MiB
    pub idempotency_ttl_ms: i64, // RTDB_IDEMPOTENCY_TTL_MS, default mutation_log::DEFAULT_DEDUP_TTL_MS (5 min)
    /// Per-database resource quotas (ENH-011). 0 = unlimited (quota disabled).
    pub max_tables_per_db: usize, // RTDB_MAX_TABLES_PER_DB,       default 0
    pub max_storage_bytes_per_db: u64, // RTDB_MAX_STORAGE_BYTES_PER_DB, default 0
    pub max_subs_per_db: usize,  // RTDB_MAX_SUBS_PER_DB,        default 0
    /// Durable change-feed retention per db (rows kept), the newest first.
    /// See `change_log` — 0 keeps the default; values > 0 clamp to
    /// `change_log::MIN_MAX_ROWS` so a misconfigured floor can't expire every
    /// cursor immediately.
    pub change_log_max_rows: usize, // RTDB_CHANGE_LOG_MAX_ROWS,    default 100 000
    /// HTTP rate-limit ceilings (fixed-window per minute; 0 = unlimited).
    /// Seeded from RTDB_RATE_LIMIT_PER_TOKEN_RPM / RTDB_RATE_LIMIT_PER_DB_RPM
    /// and hot-mutable via `PATCH /admin/config`; the per-IP abuse guards stay
    /// boot-pinned on `Config::limits`.
    pub per_token_rpm: u32, // RTDB_RATE_LIMIT_PER_TOKEN_RPM, default 0
    pub per_db_rpm: u32,         // RTDB_RATE_LIMIT_PER_DB_RPM,    default 0
}

impl HotConfig {
    /// Seeds from env — the same parses `Config` used to perform before these
    /// settings became hot-reloadable, and the same posture as every
    /// `env_parsed` boot knob (ARC-118): a PRESENT but unparseable value fails
    /// boot naming the variable, and so does a value `PATCH /admin/config`
    /// would reject. Each knob used to fall back silently instead, which read
    /// a rate-limit typo as `0` (unlimited) and `RTDB_IDEMPOTENCY_TTL_MS=-1`
    /// as "dedup off" (RT-021).
    pub fn from_env() -> Result<Self, String> {
        let allowed_origins = match std::env::var("RTDB_ALLOWED_ORIGINS") {
            Ok(v) if !v.is_empty() => v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            _ => Vec::new(),
        };
        let session_ttl_days = hot_knob("RTDB_SESSION_TTL_DAYS", 30i64, check_session_ttl_days)?;
        let max_file_size = hot_knob(
            "RTDB_MAX_FILE_SIZE",
            50 * 1024 * 1024usize,
            check_max_file_size,
        )?;
        let idempotency_ttl_ms = hot_knob(
            "RTDB_IDEMPOTENCY_TTL_MS",
            crate::mutation_log::DEFAULT_DEDUP_TTL_MS,
            check_idempotency_ttl_ms,
        )?;
        // Per-database resource quotas (ENH-011) and the rate-limit ceilings:
        // unsigned, 0 = unlimited, no ceiling — every representable value is
        // one the PATCH handler accepts, so parsing is the whole check.
        let max_tables_per_db = env_parsed("RTDB_MAX_TABLES_PER_DB", 0usize)?;
        let max_storage_bytes_per_db = env_parsed("RTDB_MAX_STORAGE_BYTES_PER_DB", 0u64)?;
        let max_subs_per_db = env_parsed("RTDB_MAX_SUBS_PER_DB", 0usize)?;
        let change_log_max_rows = normalize_change_log_max_rows(env_parsed(
            "RTDB_CHANGE_LOG_MAX_ROWS",
            crate::change_log::DEFAULT_MAX_ROWS,
        )?);
        let per_token_rpm = env_parsed("RTDB_RATE_LIMIT_PER_TOKEN_RPM", 0u32)?;
        let per_db_rpm = env_parsed("RTDB_RATE_LIMIT_PER_DB_RPM", 0u32)?;
        let hot = Self {
            allowed_origins,
            session_ttl_days,
            max_file_size,
            idempotency_ttl_ms,
            max_tables_per_db,
            max_storage_bytes_per_db,
            max_subs_per_db,
            change_log_max_rows,
            per_token_rpm,
            per_db_rpm,
        };
        if let Some(origin) = hot.invalid_origin() {
            return Err(format!(
                "RTDB_ALLOWED_ORIGINS entry {origin:?} is not a valid origin (expected \
                 scheme://host[:port]); fix the value or unset RTDB_ALLOWED_ORIGINS to allow none"
            ));
        }
        Ok(hot)
    }

    /// True when every origin is a strict `scheme://host[:port]` URL with no
    /// metacharacters (`"`, `<`, `>`, backtick, backslash). The CORS layer
    /// (`lib::cors_layer`) checks each request's `Origin` against this list by
    /// exact membership, so a malformed entry would never match a real browser
    /// `Origin` — silently broken CORS, caught here at config time instead.
    /// Origins are also the OAuth `begin` allowlist, so the same gate bounds
    /// which parents may start a popup login. Defense in depth:
    /// `HeaderValue::from_str` alone permits `"`, `<`, `>`, which is
    /// insufficient, so the validator rejects them regardless.
    pub fn origins_valid(&self) -> bool {
        self.invalid_origin().is_none()
    }

    /// The first `allowed_origins` entry failing [`origin_is_valid`], if any.
    fn invalid_origin(&self) -> Option<&str> {
        self.allowed_origins
            .iter()
            .map(String::as_str)
            .find(|o| !origin_is_valid(o))
    }
}

/// Field rules shared by the env seed ([`HotConfig::from_env`]) and
/// `PATCH /admin/config` (RT-021): whatever the admin plane rejects, a boot
/// knob rejects too. `label` names the setting in the error — the wire field
/// for a PATCH, `VAR=value` for env.
pub(crate) fn check_session_ttl_days(label: &str, days: i64) -> Result<(), String> {
    if days < 1 {
        return Err(format!("{label} must be >= 1"));
    }
    // RT-025: an unbounded TTL overflows the epoch-ms expiry arithmetic
    // (i64::MAX days × 86_400_000 wraps negative → every session born
    // expired). 3650 days is 10 years — far past any session policy.
    if days > MAX_SESSION_TTL_DAYS {
        return Err(format!(
            "{label} must be <= {MAX_SESSION_TTL_DAYS} (10 years)"
        ));
    }
    Ok(())
}

/// See [`check_session_ttl_days`]. The ceiling keeps a configured limit and
/// the enforced one equal: `upload_handler` clamps to `HARD_MAX_FILE_SIZE`, so
/// a larger value would silently enforce less than it advertises (SEC-008).
pub(crate) fn check_max_file_size(label: &str, bytes: usize) -> Result<(), String> {
    if bytes == 0 {
        return Err(format!("{label} must be > 0"));
    }
    if bytes > HARD_MAX_FILE_SIZE {
        return Err(format!(
            "{label} must be <= {HARD_MAX_FILE_SIZE} bytes (hard ceiling)"
        ));
    }
    Ok(())
}

/// See [`check_session_ttl_days`].
pub(crate) fn check_idempotency_ttl_ms(label: &str, ms: i64) -> Result<(), String> {
    if ms <= 0 {
        return Err(format!("{label} must be > 0"));
    }
    Ok(())
}

/// Change-feed retention normalization shared by the env seed and
/// `PATCH /admin/config`: 0 restores the default, anything else is floored at
/// `MIN_MAX_ROWS` (a floor of a few dozen rows would expire every cursor).
pub(crate) fn normalize_change_log_max_rows(rows: usize) -> usize {
    if rows == 0 {
        crate::change_log::DEFAULT_MAX_ROWS
    } else {
        rows.max(crate::change_log::MIN_MAX_ROWS)
    }
}

/// Parses a bounded hot knob: `env_parsed` for the value, then the field rule
/// the PATCH handler applies to the same field. Either failure reads like
/// every other boot error — `VAR=value …; fix the value or unset VAR to use
/// the default`.
fn hot_knob<T>(
    key: &'static str,
    default: T,
    rule: fn(&str, T) -> Result<(), String>,
) -> Result<T, String>
where
    T: std::str::FromStr + std::fmt::Display + Clone,
    <T as std::str::FromStr>::Err: std::fmt::Display,
{
    let value = env_parsed(key, default)?;
    let label = format!("{key}={value}");
    rule(&label, value.clone())
        .map_err(|rule| format!("{rule}; fix the value or unset {key} to use the default"))?;
    Ok(value)
}

/// Strict per-origin validation for `HotConfig::origins_valid`. Accepts only
/// `http(s)://host[:port]` — ASCII host of letters/digits/dot/hyphen, optional
/// `:`port of digits. Rejects any metacharacter (`"`, `<`, `>`, backtick,
/// backslash) — defense in depth, since `HeaderValue::from_str` permits several
/// of them — and any path/query/fragment (origins are authority-only by CORS
/// contract).
pub(crate) fn origin_is_valid(origin: &str) -> bool {
    // Reject any byte that is unsafe in an `Origin` header value or could
    // corrupt header construction, plus control bytes. This guard is
    // load-bearing even when the structural parse below rejects the same input
    // — defense in depth against future relaxations of the structural rule.
    if origin
        .bytes()
        .any(|b| matches!(b, b'"' | b'<' | b'>' | b'`' | b'\\' | 0x00..=0x1f | 0x7f))
    {
        return false;
    }
    let rest = match origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
    {
        Some(rest) => rest,
        None => return false,
    };
    if rest.is_empty() {
        return false;
    }
    // Optional `:port`. Split on the last `:` if present; the host portion must
    // not contain a colon either way.
    let (host, port) = match rest.rfind(':') {
        Some(idx) => (&rest[..idx], Some(&rest[idx + 1..])),
        None => (rest, None),
    };
    if host.is_empty() || host.bytes().any(|b| !is_host_byte(b)) {
        return false;
    }
    match port {
        None => true,
        Some(p) if p.bytes().all(|b| b.is_ascii_digit()) => !p.is_empty(),
        Some(_) => false,
    }
}

fn is_host_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'.' || b == b'-'
}

/// Lenient read form of the persisted `rtdb_config.hot` row: every field is
/// optional, so a row written before a field existed still loads and the absent
/// field falls back to its ENV-seeded value.
///
/// This is what makes adding a `HotConfig` field non-breaking, and it is not
/// theoretical. `load_hot` used to `from_value::<HotConfig>` strictly, so ONE
/// missing key failed the entire decode and boot fell back to env — silently
/// discarding every operator `PATCH /admin/config` from then on. Found live in
/// prod 2026-07-29 (`decode rtdb_config: missing field idempotencyTtlMs`),
/// where the row had been unreadable since that field was introduced.
///
/// Falling back per-field to the env seed rather than to `Default` is
/// deliberate: `session_ttl_days: 0` (every session instantly expired) and
/// `max_file_size: 0` (every upload rejected) are actively harmful, so a
/// blanket `#[serde(default)]` on `HotConfig` would trade one silent failure
/// for a worse one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedHotConfig {
    #[serde(default)]
    allowed_origins: Option<Vec<String>>,
    #[serde(default)]
    session_ttl_days: Option<i64>,
    #[serde(default)]
    max_file_size: Option<usize>,
    #[serde(default)]
    idempotency_ttl_ms: Option<i64>,
    #[serde(default)]
    max_tables_per_db: Option<usize>,
    #[serde(default)]
    max_storage_bytes_per_db: Option<u64>,
    #[serde(default)]
    max_subs_per_db: Option<usize>,
    #[serde(default)]
    change_log_max_rows: Option<usize>,
    #[serde(default)]
    per_token_rpm: Option<u32>,
    #[serde(default)]
    per_db_rpm: Option<u32>,
}

impl PersistedHotConfig {
    /// Overlays the persisted values onto `defaults` (the env seed), field by
    /// field. Unknown keys in the row are ignored, so removing a `HotConfig`
    /// field is non-breaking in the other direction too.
    fn merge_onto(self, defaults: HotConfig) -> HotConfig {
        HotConfig {
            allowed_origins: self.allowed_origins.unwrap_or(defaults.allowed_origins),
            session_ttl_days: self.session_ttl_days.unwrap_or(defaults.session_ttl_days),
            max_file_size: self.max_file_size.unwrap_or(defaults.max_file_size),
            idempotency_ttl_ms: self
                .idempotency_ttl_ms
                .unwrap_or(defaults.idempotency_ttl_ms),
            max_tables_per_db: self.max_tables_per_db.unwrap_or(defaults.max_tables_per_db),
            max_storage_bytes_per_db: self
                .max_storage_bytes_per_db
                .unwrap_or(defaults.max_storage_bytes_per_db),
            max_subs_per_db: self.max_subs_per_db.unwrap_or(defaults.max_subs_per_db),
            change_log_max_rows: self
                .change_log_max_rows
                .unwrap_or(defaults.change_log_max_rows),
            per_token_rpm: self.per_token_rpm.unwrap_or(defaults.per_token_rpm),
            per_db_rpm: self.per_db_rpm.unwrap_or(defaults.per_db_rpm),
        }
    }
}

/// Loads the single persisted hot row, if any, overlaying it onto `defaults`
/// (normally `HotConfig::from_env()`) so a row missing newer fields still
/// applies the ones it does carry. A missing row is `Ok(None)` (first boot); a
/// sqlx error or a STRUCTURALLY invalid row (e.g. `allowedOrigins` holding a
/// number) is still an internal error, which the caller logs before falling
/// back to env.
pub async fn load_hot(
    pool: &sqlx::PgPool,
    defaults: &HotConfig,
) -> Result<Option<HotConfig>, RtDbError> {
    let row: Option<(serde_json::Value,)> =
        sqlx::query_as("SELECT hot FROM rtdb_config WHERE id = 1")
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "load rtdb_config");
                RtDbError::internal("failed to load rtdb_config; see server logs")
            })?;
    match row {
        Some((v,)) => serde_json::from_value::<PersistedHotConfig>(v)
            .map(|persisted| Some(persisted.merge_onto(defaults.clone())))
            .map_err(|e| {
                tracing::error!(error = %e, "decode rtdb_config");
                RtDbError::internal("failed to decode rtdb_config; see server logs")
            }),
        None => Ok(None),
    }
}

/// Upserts the single hot row.
pub async fn save_hot(pool: &sqlx::PgPool, hot: &HotConfig) -> Result<(), RtDbError> {
    let v = serde_json::to_value(hot).map_err(|e| {
        tracing::error!(error = %e, "encode rtdb_config");
        RtDbError::internal("failed to encode rtdb_config; see server logs")
    })?;
    sqlx::query(
        "INSERT INTO rtdb_config (id, hot) VALUES (1, $1) \
         ON CONFLICT (id) DO UPDATE SET hot = EXCLUDED.hot",
    )
    .bind(v)
    .execute(pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "save rtdb_config");
        RtDbError::internal("failed to save rtdb_config; see server logs")
    })?;
    Ok(())
}

/// ARC-201: reloads the authoritative persisted row into `hot`'s `ArcSwap`,
/// overlaying it onto the CURRENT in-memory view as the defaults seed. Since
/// `save_hot` persists the full merged config, the row always carries every
/// field's authoritative value, so the current view and the boot-time env
/// seed are equivalent reload seeds; overlaying the fresh row is exact. A
/// missing row (first boot) leaves the current view untouched. Used by both
/// the config listener (on every notification and every (re)connect) and the
/// PATCH path (under the single-flight lock).
pub async fn reload_hot_into(
    pool: &sqlx::PgPool,
    hot: &std::sync::Arc<arc_swap::ArcSwap<HotConfig>>,
) -> Result<(), RtDbError> {
    let defaults = (**hot.load()).clone();
    if let Some(merged) = load_hot(pool, &defaults).await? {
        hot.store(std::sync::Arc::new(merged));
    }
    Ok(())
}

/// An env knob the persisted `rtdb_config` row overrides at boot — see
/// [`overridden_env_knobs`].
#[derive(Debug, PartialEq, Eq)]
pub struct OverriddenEnvKnob {
    /// The `RTDB_*` variable, e.g. `RTDB_RATE_LIMIT_PER_DB_RPM`.
    pub key: &'static str,
    /// What env carries, rendered for the log.
    pub env_value: String,
    /// What the row pins instead.
    pub persisted_value: String,
}

/// IMP-003: the hot knobs that are SET in env yet not in effect, because the
/// persisted `rtdb_config` row carries a different value for the same field.
/// After any `PATCH /admin/config` that row is overlaid onto env on every
/// boot, so an operator who edits one of these knobs and restarts sees no
/// change. `env_seed` is what env alone would produce and `effective` the
/// config after the overlay, so a field the row leaves alone compares equal.
/// A knob that is merely unset in env is not reported: its default differing
/// from the row is the documented workflow, not an ignored operator edit.
pub fn overridden_env_knobs(env_seed: &HotConfig, effective: &HotConfig) -> Vec<OverriddenEnvKnob> {
    let mut overridden = Vec::new();
    macro_rules! diff {
        ($($field:ident => $key:literal),* $(,)?) => {$(
            if std::env::var_os($key).is_some() && env_seed.$field != effective.$field {
                overridden.push(OverriddenEnvKnob {
                    key: $key,
                    env_value: format!("{:?}", env_seed.$field),
                    persisted_value: format!("{:?}", effective.$field),
                });
            }
        )*};
    }
    diff! {
        allowed_origins => "RTDB_ALLOWED_ORIGINS",
        session_ttl_days => "RTDB_SESSION_TTL_DAYS",
        max_file_size => "RTDB_MAX_FILE_SIZE",
        idempotency_ttl_ms => "RTDB_IDEMPOTENCY_TTL_MS",
        max_tables_per_db => "RTDB_MAX_TABLES_PER_DB",
        max_storage_bytes_per_db => "RTDB_MAX_STORAGE_BYTES_PER_DB",
        max_subs_per_db => "RTDB_MAX_SUBS_PER_DB",
        change_log_max_rows => "RTDB_CHANGE_LOG_MAX_ROWS",
        per_token_rpm => "RTDB_RATE_LIMIT_PER_TOKEN_RPM",
        per_db_rpm => "RTDB_RATE_LIMIT_PER_DB_RPM",
    }
    overridden
}

/// Names (never values) of the env knobs the persisted row overrides in
/// `effective`, for the unauthenticated `/healthz` body. Re-seeds from env on
/// each call like `GET /admin/config` does, and shares
/// [`overridden_env_knobs`] with the boot WARN so the two surfaces cannot
/// disagree. Boot already failed any unparseable env knob (RT-021), so a seed
/// failure here yields an empty list rather than an error.
pub fn overridden_env_knob_names(effective: &HotConfig) -> Vec<&'static str> {
    HotConfig::from_env()
        .map(|env_seed| {
            overridden_env_knobs(&env_seed, effective)
                .into_iter()
                .map(|knob| knob.key)
                .collect()
        })
        .unwrap_or_default()
}

/// IMP-003: which source is effective for each hot field — `"env"` when the
/// running value equals what env alone would seed (unset knob at its default,
/// or a persisted row that happens to carry the same value), `"persisted"`
/// when the `rtdb_config` row diverges from the env seed, i.e. env edits to
/// that knob are not in effect. `GET /admin/config` exposes this as the
/// per-field `hotSources` map. Value-diff semantics: the row carries all ten
/// fields once any PATCH has been applied, so a row value identical to the
/// env seed is indistinguishable from "no overlay" and is reported as `"env"`.
pub const HOT_SOURCE_ENV: &str = "env";
pub const HOT_SOURCE_PERSISTED: &str = "persisted";

/// Per-field provenance for the ten hot knobs; each value is the wire
/// string `HOT_SOURCE_ENV` ("env") or `HOT_SOURCE_PERSISTED`
/// ("persisted").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotFieldSources {
    pub allowed_origins: &'static str,
    pub session_ttl_days: &'static str,
    pub max_file_size: &'static str,
    pub idempotency_ttl_ms: &'static str,
    pub max_tables_per_db: &'static str,
    pub max_storage_bytes_per_db: &'static str,
    pub max_subs_per_db: &'static str,
    pub change_log_max_rows: &'static str,
    pub per_token_rpm: &'static str,
    pub per_db_rpm: &'static str,
}

pub fn hot_field_sources(env_seed: &HotConfig, effective: &HotConfig) -> HotFieldSources {
    macro_rules! src {
        ($field:ident) => {
            if env_seed.$field == effective.$field {
                HOT_SOURCE_ENV
            } else {
                HOT_SOURCE_PERSISTED
            }
        };
    }
    HotFieldSources {
        allowed_origins: src!(allowed_origins),
        session_ttl_days: src!(session_ttl_days),
        max_file_size: src!(max_file_size),
        idempotency_ttl_ms: src!(idempotency_ttl_ms),
        max_tables_per_db: src!(max_tables_per_db),
        max_storage_bytes_per_db: src!(max_storage_bytes_per_db),
        max_subs_per_db: src!(max_subs_per_db),
        change_log_max_rows: src!(change_log_max_rows),
        per_token_rpm: src!(per_token_rpm),
        per_db_rpm: src!(per_db_rpm),
    }
}

/// IMP-003: one WARN per env knob the persisted row overrides at boot. The
/// overlay itself is documented ("hot config beats env"), but it used to
/// happen with no log line at all, which left operators chasing a stale value
/// through env edits that could never apply.
pub fn warn_env_overridden(env_seed: &HotConfig, effective: &HotConfig) {
    for knob in overridden_env_knobs(env_seed, effective) {
        tracing::warn!(
            knob = knob.key,
            env_value = %knob.env_value,
            persisted_value = %knob.persisted_value,
            "hot knob ignored on boot: the persisted rtdb_config row overrides it; \
             change it with PATCH /admin/config"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_seed() -> HotConfig {
        HotConfig {
            allowed_origins: vec!["https://env-origin.example".to_string()],
            session_ttl_days: 30,
            max_file_size: 50 * 1024 * 1024,
            idempotency_ttl_ms: 300_000,
            max_tables_per_db: 0,
            max_storage_bytes_per_db: 0,
            max_subs_per_db: 0,
            change_log_max_rows: crate::change_log::DEFAULT_MAX_ROWS,
            per_token_rpm: 600,
            per_db_rpm: 6000,
        }
    }

    /// The exact prod row found on 2026-07-29: three origins, no
    /// `idempotencyTtlMs`. It must load, keep its own values, and take the env
    /// seed only for the absent field.
    #[test]
    fn persisted_row_missing_a_newer_field_still_applies_the_rest() {
        let row = serde_json::json!({
            "maxFileSize": 52428800,
            "allowedOrigins": [
                "https://projects.example.com",
                "https://hack.example.com",
                "https://rtdb.example.com"
            ],
            "sessionTtlDays": 30
        });
        let persisted: PersistedHotConfig =
            serde_json::from_value(row).expect("a row missing a newer field must still decode");
        let merged = persisted.merge_onto(env_seed());
        assert_eq!(merged.allowed_origins.len(), 3, "persisted origins win");
        assert!(
            merged
                .allowed_origins
                .contains(&"https://hack.example.com".to_string())
        );
        assert_eq!(merged.max_file_size, 52428800);
        assert_eq!(merged.session_ttl_days, 30);
        // The one absent field falls back to the env seed...
        assert_eq!(merged.idempotency_ttl_ms, 300_000);
        // The absent quota fields (ENH-011) fall back to the env seed (0 =
        // unlimited), not to a structural default that would silently cap.
        assert_eq!(merged.max_tables_per_db, 0);
        assert_eq!(merged.max_storage_bytes_per_db, 0);
        assert_eq!(merged.max_subs_per_db, 0);
    }

    /// `HotConfig` quota fields (ENH-011) round-trip through the persisted
    /// jsonb row: a row carrying `maxTablesPerDb` / `maxStorageBytesPerDb` /
    /// `maxSubsPerDb` decodes and merges so the persisted values win over the
    /// env seed. Regression guard for the prod incident class documented on
    /// `PersistedHotConfig` (a field added to `HotConfig` without a mirror in
    /// `PersistedHotConfig` + `merge_onto` silently reverts to env on every boot).
    #[test]
    fn persisted_quota_fields_round_trip() {
        let row = serde_json::json!({
            "maxTablesPerDb": 25,
            "maxStorageBytesPerDb": 536870912,
            "maxSubsPerDb": 100,
            "sessionTtlDays": 30
        });
        let persisted: PersistedHotConfig = serde_json::from_value(row).expect("quota row decodes");
        let merged = persisted.merge_onto(env_seed());
        assert_eq!(merged.max_tables_per_db, 25);
        assert_eq!(merged.max_storage_bytes_per_db, 536870912);
        assert_eq!(merged.max_subs_per_db, 100);
    }

    #[test]
    fn persisted_rate_limits_override_env_and_missing_fields_keep_seed() {
        let persisted: PersistedHotConfig =
            serde_json::from_value(serde_json::json!({"perTokenRpm": 42, "perDbRpm": 0}))
                .expect("rate limits decode");
        let merged = persisted.merge_onto(env_seed());
        assert_eq!(merged.per_token_rpm, 42);
        assert_eq!(merged.per_db_rpm, 0);
        let persisted: PersistedHotConfig =
            serde_json::from_value(serde_json::json!({})).expect("older row decodes");
        let merged = persisted.merge_onto(env_seed());
        assert_eq!(merged.per_token_rpm, 600);
        assert_eq!(merged.per_db_rpm, 6000);
    }

    /// ...and specifically NOT to the type default, which would be harmful.
    #[test]
    fn absent_fields_fall_back_to_env_not_to_zero() {
        let persisted: PersistedHotConfig =
            serde_json::from_value(serde_json::json!({})).expect("an empty row decodes");
        let merged = persisted.merge_onto(env_seed());
        assert_eq!(
            merged.session_ttl_days, 30,
            "0 would expire every session instantly"
        );
        assert_eq!(
            merged.max_file_size,
            50 * 1024 * 1024,
            "0 would reject every upload"
        );
        assert_eq!(merged.idempotency_ttl_ms, 300_000);
        assert_eq!(merged.allowed_origins, env_seed().allowed_origins);
    }

    /// A field the code no longer knows about must not fail the decode either —
    /// removing a `HotConfig` field stays non-breaking.
    #[test]
    fn unknown_persisted_fields_are_ignored() {
        let row = serde_json::json!({
            "sessionTtlDays": 7,
            "somethingRetired": "whatever"
        });
        let persisted: PersistedHotConfig = serde_json::from_value(row).expect("decodes");
        assert_eq!(persisted.merge_onto(env_seed()).session_ttl_days, 7);
    }

    /// A structurally wrong value is still an error — the caller logs it and
    /// falls back to env wholesale, which is the right response to a corrupt
    /// row (as opposed to a merely older one).
    #[test]
    fn structurally_invalid_row_is_still_rejected() {
        let row = serde_json::json!({ "allowedOrigins": 42 });
        assert!(serde_json::from_value::<PersistedHotConfig>(row).is_err());
    }
    #[test]
    fn origin_is_valid_accepts_https_and_http_with_and_without_port() {
        assert!(origin_is_valid("https://example.com"));
        assert!(origin_is_valid("http://localhost:3000"));
        assert!(origin_is_valid("https://app.example.com:8443"));
        assert!(origin_is_valid("http://127.0.0.1:8080"));
    }

    #[test]
    fn origin_is_valid_rejects_metacharacters_that_break_js_strings() {
        // Each of these is the SEC-005 self-XSS payload class.
        assert!(!origin_is_valid(
            "https://example.com\"];alert(document.domain);//"
        ));
        assert!(!origin_is_valid("https://example.com\""));
        assert!(!origin_is_valid("https://example.com<"));
        assert!(!origin_is_valid("https://example.com>"));
        assert!(!origin_is_valid("https://example.com`"));
        assert!(!origin_is_valid("https://example.com\\"));
    }

    #[test]
    fn origin_is_valid_rejects_missing_scheme_and_paths() {
        assert!(!origin_is_valid("example.com"));
        assert!(!origin_is_valid("ftp://example.com"));
        assert!(!origin_is_valid("https://example.com/"));
        assert!(!origin_is_valid("https://example.com/path"));
        assert!(!origin_is_valid("https://example.com?q=1"));
        assert!(!origin_is_valid(""));
    }

    #[test]
    fn origin_is_valid_rejects_invalid_host_and_port() {
        assert!(!origin_is_valid("https://"));
        assert!(!origin_is_valid("https://exa mple.com"));
        assert!(!origin_is_valid("https://example.com:abc"));
        assert!(!origin_is_valid("https://example.com:"));
    }

    #[test]
    fn origins_valid_aggregates_per_origin() {
        let mut hot = HotConfig {
            allowed_origins: vec!["https://a.com".into(), "https://b.com".into()],
            session_ttl_days: 30,
            max_file_size: 1024,
            idempotency_ttl_ms: crate::mutation_log::DEFAULT_DEDUP_TTL_MS,
            max_tables_per_db: 0,
            max_storage_bytes_per_db: 0,
            max_subs_per_db: 0,
            change_log_max_rows: crate::change_log::DEFAULT_MAX_ROWS,
            per_token_rpm: 0,
            per_db_rpm: 0,
        };
        assert!(hot.origins_valid());
        hot.allowed_origins.push("https://c.com\"".into());
        assert!(!hot.origins_valid());
    }

    /// Every env knob `HotConfig::from_env` reads. The env-seed tests below
    /// clear all of them first and restore them after — env is process-global,
    /// so a left-behind value would leak into the other `from_env` tests.
    const HOT_ENV_KEYS: [&str; 10] = [
        "RTDB_ALLOWED_ORIGINS",
        "RTDB_SESSION_TTL_DAYS",
        "RTDB_MAX_FILE_SIZE",
        "RTDB_IDEMPOTENCY_TTL_MS",
        "RTDB_MAX_TABLES_PER_DB",
        "RTDB_MAX_STORAGE_BYTES_PER_DB",
        "RTDB_MAX_SUBS_PER_DB",
        "RTDB_CHANGE_LOG_MAX_ROWS",
        "RTDB_RATE_LIMIT_PER_TOKEN_RPM",
        "RTDB_RATE_LIMIT_PER_DB_RPM",
    ];

    /// Clears the hot knobs, runs `body`, then restores each to its prior
    /// state whether `body` panics or not.
    fn with_hot_env<R>(body: impl FnOnce() -> R) -> R {
        let saved: Vec<Option<String>> =
            HOT_ENV_KEYS.iter().map(|k| std::env::var(k).ok()).collect();
        let restore = move || {
            for (key, value) in HOT_ENV_KEYS.iter().zip(&saved) {
                unsafe {
                    match value {
                        Some(v) => std::env::set_var(key, v),
                        None => std::env::remove_var(key),
                    }
                }
            }
        };
        unsafe {
            for key in HOT_ENV_KEYS {
                std::env::remove_var(key);
            }
        }
        // A panic inside `body` would skip the restore below and poison the
        // env for every later `from_env` test; the guard runs it either way.
        struct Restore(Box<dyn Fn()>);
        impl Drop for Restore {
            fn drop(&mut self) {
                (self.0)();
            }
        }
        let _restore = Restore(Box::new(restore));
        body()
    }

    fn from_env_err() -> String {
        HotConfig::from_env().expect_err("must fail boot")
    }

    /// The shared rules carry the PATCH handler's exact messages: moving them
    /// out of the handler left that surface byte-identical.
    #[test]
    fn shared_rules_speak_the_patch_wire_names() {
        assert_eq!(
            check_session_ttl_days("sessionTtlDays", 0).unwrap_err(),
            "sessionTtlDays must be >= 1"
        );
        assert_eq!(
            check_max_file_size("maxFileSize", 0).unwrap_err(),
            "maxFileSize must be > 0"
        );
        assert_eq!(
            check_max_file_size("maxFileSize", HARD_MAX_FILE_SIZE + 1).unwrap_err(),
            format!("maxFileSize must be <= {HARD_MAX_FILE_SIZE} bytes (hard ceiling)")
        );
        assert_eq!(
            check_idempotency_ttl_ms("idempotencyTtlMs", -1).unwrap_err(),
            "idempotencyTtlMs must be > 0"
        );
        assert_eq!(
            normalize_change_log_max_rows(5),
            crate::change_log::MIN_MAX_ROWS
        );
    }

    /// Unset knobs seed the documented defaults.
    #[test]
    #[serial_test::serial]
    fn hot_env_defaults_when_unset() {
        with_hot_env(|| {
            let hot = HotConfig::from_env().expect("defaults seed");
            assert!(hot.allowed_origins.is_empty());
            assert_eq!(hot.session_ttl_days, 30);
            assert_eq!(hot.max_file_size, 50 * 1024 * 1024);
            assert_eq!(
                hot.idempotency_ttl_ms,
                crate::mutation_log::DEFAULT_DEDUP_TTL_MS
            );
            assert_eq!(hot.max_tables_per_db, 0);
            assert_eq!(hot.max_storage_bytes_per_db, 0);
            assert_eq!(hot.max_subs_per_db, 0);
            assert_eq!(hot.change_log_max_rows, crate::change_log::DEFAULT_MAX_ROWS);
            assert_eq!(hot.per_token_rpm, 0);
            assert_eq!(hot.per_db_rpm, 0);
        });
    }

    /// RT-021: a present-but-unparseable value fails boot naming the variable.
    /// Each of these used to fall back silently — the two rate limits to `0`,
    /// i.e. unlimited.
    #[test]
    #[serial_test::serial]
    fn unparseable_hot_knob_fails_boot_naming_the_variable() {
        with_hot_env(|| {
            for key in HOT_ENV_KEYS.into_iter().skip(1) {
                for bad in ["1200rpm", "12,000", "", " "] {
                    unsafe { std::env::set_var(key, bad) };
                    let err = from_env_err();
                    assert!(
                        err.contains(key),
                        "{key}={bad:?}: error names the var: {err}"
                    );
                    assert!(
                        err.contains(bad.trim()),
                        "{key}: error names the value: {err}"
                    );
                }
                // Start the next key from a clean env, so the error under test
                // is always this key's and not one left behind.
                unsafe { std::env::remove_var(key) };
            }
        });
    }

    /// RT-021: env can't seed a value `PATCH /admin/config` rejects. The rule
    /// text is the same shared one, so the errors match the PATCH messages.
    #[test]
    #[serial_test::serial]
    fn hot_env_rejects_what_patch_rejects() {
        with_hot_env(|| {
            let over_ceiling = (HARD_MAX_FILE_SIZE + 1).to_string();
            for (key, bad) in [
                ("RTDB_SESSION_TTL_DAYS", "0"),
                ("RTDB_SESSION_TTL_DAYS", "-1"),
                ("RTDB_MAX_FILE_SIZE", "0"),
                ("RTDB_MAX_FILE_SIZE", over_ceiling.as_str()),
                ("RTDB_IDEMPOTENCY_TTL_MS", "0"),
                ("RTDB_IDEMPOTENCY_TTL_MS", "-1"),
            ] {
                // One bad value at a time, so the reported error is this case's.
                for clear in [
                    "RTDB_SESSION_TTL_DAYS",
                    "RTDB_MAX_FILE_SIZE",
                    "RTDB_IDEMPOTENCY_TTL_MS",
                ] {
                    unsafe { std::env::remove_var(clear) };
                }
                unsafe { std::env::set_var(key, bad) };
                let err = from_env_err();
                assert!(err.starts_with(&format!("{key}={bad} must be")), "{err}");
                assert!(err.contains("to use the default"), "{err}");
            }
            // The boundary values PATCH accepts boot too.
            unsafe {
                std::env::set_var("RTDB_SESSION_TTL_DAYS", "1");
                std::env::set_var("RTDB_MAX_FILE_SIZE", (HARD_MAX_FILE_SIZE).to_string());
                std::env::set_var("RTDB_IDEMPOTENCY_TTL_MS", "1");
            }
            let hot = HotConfig::from_env().expect("boundary values are valid");
            assert_eq!(hot.session_ttl_days, 1);
            assert_eq!(hot.max_file_size, HARD_MAX_FILE_SIZE);
            assert_eq!(hot.idempotency_ttl_ms, 1);
        });
    }

    /// RT-021: an origin the CORS layer could never match fails boot naming
    /// the entry, instead of silently breaking CORS (and the OAuth `begin`
    /// allowlist) for that origin.
    #[test]
    #[serial_test::serial]
    fn invalid_env_origin_fails_boot() {
        with_hot_env(|| {
            unsafe {
                std::env::set_var(
                    "RTDB_ALLOWED_ORIGINS",
                    "https://ok.example, https://bad.example/",
                )
            };
            let err = from_env_err();
            assert!(err.contains("RTDB_ALLOWED_ORIGINS"), "{err}");
            assert!(err.contains("https://bad.example/"), "{err}");

            unsafe {
                std::env::set_var(
                    "RTDB_ALLOWED_ORIGINS",
                    "https://ok.example , ,https://two.example:8443",
                )
            };
            let hot = HotConfig::from_env().expect("valid origins seed");
            assert_eq!(
                hot.allowed_origins,
                ["https://ok.example", "https://two.example:8443"]
            );
        });
    }

    /// Valid overrides parse, and the change-log floor normalizes exactly as
    /// the PATCH handler does.
    #[test]
    #[serial_test::serial]
    fn hot_env_overrides_parse_and_change_log_normalizes() {
        with_hot_env(|| {
            unsafe {
                std::env::set_var("RTDB_MAX_TABLES_PER_DB", "3");
                std::env::set_var("RTDB_MAX_STORAGE_BYTES_PER_DB", "1073741824");
                std::env::set_var("RTDB_MAX_SUBS_PER_DB", "42");
                std::env::set_var("RTDB_RATE_LIMIT_PER_TOKEN_RPM", "1200");
                std::env::set_var("RTDB_RATE_LIMIT_PER_DB_RPM", "12000");
                std::env::set_var("RTDB_CHANGE_LOG_MAX_ROWS", "5");
            }
            let hot = HotConfig::from_env().expect("valid overrides seed");
            assert_eq!(hot.max_tables_per_db, 3);
            assert_eq!(hot.max_storage_bytes_per_db, 1_073_741_824);
            assert_eq!(hot.max_subs_per_db, 42);
            assert_eq!(hot.per_token_rpm, 1200);
            assert_eq!(hot.per_db_rpm, 12_000);
            assert_eq!(hot.change_log_max_rows, crate::change_log::MIN_MAX_ROWS);

            unsafe { std::env::set_var("RTDB_CHANGE_LOG_MAX_ROWS", "0") };
            let hot = HotConfig::from_env().expect("0 restores the default");
            assert_eq!(hot.change_log_max_rows, crate::change_log::DEFAULT_MAX_ROWS);
        });
    }

    /// IMP-003: only a knob that is set in env AND differs from what the
    /// persisted row pins is reported. A row value that differs from an unset
    /// knob's default is the documented workflow, not an ignored edit.
    #[test]
    #[serial_test::serial]
    fn overridden_env_knobs_reports_only_set_knobs_the_row_changes() {
        with_hot_env(|| {
            unsafe {
                std::env::set_var("RTDB_RATE_LIMIT_PER_DB_RPM", "555");
                std::env::set_var("RTDB_MAX_SUBS_PER_DB", "7");
                std::env::set_var("RTDB_ALLOWED_ORIGINS", "");
            }
            let env_seed = HotConfig::from_env().expect("env seed");
            let mut effective = env_seed.clone();
            effective.per_db_rpm = 0;
            effective.session_ttl_days = 7;
            effective.allowed_origins = vec!["https://row.example".into()];
            assert_eq!(
                overridden_env_knobs(&env_seed, &effective),
                vec![
                    OverriddenEnvKnob {
                        key: "RTDB_ALLOWED_ORIGINS",
                        env_value: "[]".into(),
                        persisted_value: r#"["https://row.example"]"#.into(),
                    },
                    OverriddenEnvKnob {
                        key: "RTDB_RATE_LIMIT_PER_DB_RPM",
                        env_value: "555".into(),
                        persisted_value: "0".into(),
                    },
                ]
            );
            assert!(
                overridden_env_knobs(&env_seed, &env_seed).is_empty(),
                "a row that changes nothing is not reported"
            );
        });
    }
}
