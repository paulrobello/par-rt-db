//! Boot-pinned rate-limit guardrails, nested under `Config::limits`.
//! The per-IP abuse guards and ARC-007 multi-instance limiter mode live here.
//! Per-token and per-db capacity ceilings live on `HotConfig` instead.

use super::{env_bool, env_parsed};
use crate::db::validate_db_name;

/// Boot-pinned per-IP abuse guards plus the ARC-007 multi-instance limiter
/// mode. 0 disables each guard; the three unauthenticated-route limits ship
/// non-zero defaults (SEC-203).
#[derive(Clone, Debug)]
pub struct LimitsConfig {
    /// RTDB_STORAGE_RATE_LIMIT_PER_IP_RPM (default 300 — SEC-004/SEC-203).
    /// Per-IP rate limit on the unauthenticated `GET /storage/{id}` route. 0
    /// disables.
    pub storage_per_ip_rpm: u32,
    /// RTDB_ANONYMOUS_RATE_LIMIT_PER_IP_RPM (default 10; 0 disables —
    /// SEC-103/SEC-203). Per-IP rate limit on `POST /auth/anonymous`.
    pub anonymous_per_ip_rpm: u32,
    /// RTDB_ADMIN_RATE_LIMIT_PER_IP_RPM (default 10; 0 disables —
    /// SEC-109/SEC-203). Per-IP rate limit on `POST /admin/login`.
    pub admin_per_ip_rpm: u32,
    /// RTDB_RATE_LIMIT_OAUTH_BEGIN_PER_IP_RPM (default 0 = disabled; the
    /// shipped `.env.example`/`docker-compose.yml` set 30 — SEC-003). Per-IP
    /// rate limit on the unauthenticated `GET /auth/{provider}/begin` route.
    pub oauth_begin_per_ip_rpm: u32,
    /// RTDB_RATE_LIMIT_EXACT (default false). ARC-007: multi-instance-only.
    /// false = each replica counts locally and reconciles with
    /// `rtdb_auth.rate_counters` every `sync_ms` (approximate, no
    /// per-request Postgres round trip); overshoot is bounded by roughly
    /// (replica count × one sync window) of extra allowance. true = every
    /// checked request pays a synchronous UPSERT for an exact shared ceiling
    /// (the pre-ARC-007 behavior). Both are inert in single-instance mode.
    pub exact: bool,
    /// RTDB_RATE_LIMIT_SYNC_MS (default 1000, clamped to >= 50). How often
    /// the approximate limiter (`exact == false`) flushes local deltas into
    /// Postgres and refreshes its shared-count view. Unused when `exact` is
    /// true.
    pub sync_ms: u64,
    /// RTDB_RATE_LIMIT_EXEMPT_DBS (default empty; comma-separated db names).
    /// Every request against a listed db skips the per-token and per-db
    /// capacity ceilings entirely; the WS per-connection frame cap and the
    /// per-IP abuse guards below never consult this. Boot-pinned on purpose:
    /// the ceilings themselves are hot config, but naming a trusted db is a
    /// deployment-level decision, so changing the list takes a restart.
    /// Entries are lowercased and validated at boot (IMP-035): an entry that
    /// can never be a db name fails boot naming the variable, instead of
    /// sitting in the list forever matching nothing.
    pub rate_limit_exempt_dbs: Vec<String>,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            storage_per_ip_rpm: 300,
            anonymous_per_ip_rpm: 10,
            admin_per_ip_rpm: 10,
            oauth_begin_per_ip_rpm: 0,
            exact: false,
            sync_ms: 1000,
            rate_limit_exempt_dbs: Vec::new(),
        }
    }
}

impl LimitsConfig {
    pub(super) fn from_env() -> Result<Self, String> {
        // ARC-007: multi-instance-only. false (the default) picks the
        // approximate local-counter path; true keeps the pre-ARC-007 exact
        // per-request Postgres UPSERT.
        let exact = env_bool("RTDB_RATE_LIMIT_EXACT", false);
        // Approximate-limiter flush interval; clamped so a typo'd tiny value
        // can't turn the flush into a tight loop.
        let sync_ms = env_parsed("RTDB_RATE_LIMIT_SYNC_MS", 1000u64)?.max(50);

        // Boot-pinned capacity exemption (see the field doc). Parsed via
        // `parse_db_list`, which is unit-tested without mutating env. IMP-035:
        // entries are lowercased (db names are lowercase — an uppercase entry
        // could never match anything) and validated with the db-name
        // validator, so a typo fails boot naming the variable instead of
        // silently leaving a capacity-critical db rate-limited.
        let rate_limit_exempt_dbs = parse_db_list(
            &std::env::var("RTDB_RATE_LIMIT_EXEMPT_DBS").unwrap_or_default(),
            "RTDB_RATE_LIMIT_EXEMPT_DBS",
        )?;

        // Per-IP rate limit on the public storage route (SEC-004). 0 = off,
        // matching the existing per-token/per-db limiter convention.
        // SEC-203: non-zero default — see the field doc above.
        let storage_per_ip_rpm = env_parsed("RTDB_STORAGE_RATE_LIMIT_PER_IP_RPM", 300u32)?;

        // SEC-103: per-IP rate limit on `POST /auth/anonymous`. The code
        // default is 10; 0 disables. The shipped `.env.example`/
        // `docker-compose.yml` also set 10, so the mitigation is on
        // out-of-the-box.
        let anonymous_per_ip_rpm = env_parsed("RTDB_ANONYMOUS_RATE_LIMIT_PER_IP_RPM", 10u32)?;

        // SEC-109: per-IP rate limit on `POST /admin/login`. The code default
        // is 10; 0 disables.
        let admin_per_ip_rpm = env_parsed("RTDB_ADMIN_RATE_LIMIT_PER_IP_RPM", 10u32)?;

        // SEC-003: per-IP rate limit on `GET /auth/{provider}/begin`. 0 =
        // disabled (the code default; the shipped `.env.example`/
        // `docker-compose.yml` set a non-zero default so the mitigation is
        // on out-of-the-box).
        let oauth_begin_per_ip_rpm = env_parsed("RTDB_RATE_LIMIT_OAUTH_BEGIN_PER_IP_RPM", 0u32)?;

        Ok(Self {
            storage_per_ip_rpm,
            anonymous_per_ip_rpm,
            admin_per_ip_rpm,
            oauth_begin_per_ip_rpm,
            exact,
            sync_ms,
            rate_limit_exempt_dbs,
        })
    }
}

/// Splits a comma-separated db list (`RTDB_RATE_LIMIT_EXEMPT_DBS`) into
/// trimmed, lowercased, non-empty entries, each validated with
/// [`validate_db_name`] — an entry that could never be a db name fails boot
/// naming the variable. Factored out of `from_env` so the split rules are
/// unit-testable without mutating process-global env. `var` is echoed in the
/// error so an operator sees which variable holds the bad entry.
fn parse_db_list(raw: &str, var: &str) -> Result<Vec<String>, String> {
    raw.split(',')
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .map(|name| match validate_db_name(&name) {
            Ok(()) => Ok(name),
            Err(err) => Err(format!(
                "{var}: entry '{name}' can never match a database ({})",
                err.message
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_db_list_trims_lowercases_and_drops_empties() {
        assert!(parse_db_list("", "V").is_ok_and(|v| v.is_empty()));
        assert!(parse_db_list("   ", "V").is_ok_and(|v| v.is_empty()));
        assert_eq!(
            parse_db_list("the_cube", "V").unwrap(),
            vec!["the_cube".to_string()]
        );
        assert_eq!(
            parse_db_list(" The-Cube , other-db ,, x", "V"),
            Err(
                "V: entry 'the-cube' can never match a database (invalid database name 'the-cube')"
                    .to_string()
            ),
            "the shipped hyphenated examples predate IMP-035 validation: a hyphen is not a legal db-name character"
        );
        assert_eq!(
            parse_db_list(" The_Cube , Other_Db ,, x", "V").unwrap(),
            vec![
                "the_cube".to_string(),
                "other_db".to_string(),
                "x".to_string()
            ]
        );
    }

    // IMP-035: an entry that can never be a db name fails boot naming the
    // variable, instead of being silently accepted and never matching.
    #[test]
    fn parse_db_list_rejects_entries_that_can_never_be_db_names() {
        for bad in ["9bad", "has space", "café", "_hidden"] {
            let err = parse_db_list(bad, "RTDB_RATE_LIMIT_EXEMPT_DBS")
                .expect_err("invalid entry must fail");
            assert!(
                err.starts_with("RTDB_RATE_LIMIT_EXEMPT_DBS:"),
                "{bad}: {err}"
            );
        }
        // The reported IMP-035 repro value: valid once lowercased.
        assert_eq!(
            parse_db_list("EXEMPT1", "V").unwrap(),
            vec!["exempt1".to_string()]
        );
    }
}
