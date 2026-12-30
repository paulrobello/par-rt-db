//! Managed pg_dump backup scheduler knobs, nested under `Config::backup`
//! (ARC-012). Off by default — when `enabled` is true, a background task
//! runs `pg_dump` on `cron` (5-field UTC cron, same format
//! `scheduler::next_fire` already handles) into `dir`, keeping the newest
//! `retention` dumps (`retention` 0 keeps every dump).

use super::{env_bool, env_parsed};

#[derive(Clone, Debug)]
pub struct BackupConfig {
    pub enabled: bool,  // RTDB_BACKUP_ENABLED, default false
    pub cron: String,   // RTDB_BACKUP_CRON, default "0 3 * * *"
    pub dir: String,    // RTDB_BACKUP_DIR, default "./backups"
    pub retention: u32, // RTDB_BACKUP_RETENTION, default 7; 0 keeps all
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            cron: "0 3 * * *".to_string(),
            dir: "./backups".to_string(),
            retention: 7,
        }
    }
}

impl BackupConfig {
    pub(super) fn from_env() -> Result<Self, String> {
        // Default off; cron/dir/retention carry their own defaults so an
        // operator can flip just RTDB_BACKUP_ENABLED=true to get daily 03:00
        // UTC dumps with 7-day retention. An empty RTDB_BACKUP_CRON falls
        // back to the default (a blank would otherwise be rejected below as
        // an unusable expression, so clamp here).
        let enabled = env_bool("RTDB_BACKUP_ENABLED", false);
        let cron = match std::env::var("RTDB_BACKUP_CRON") {
            Ok(v) if !v.trim().is_empty() => v,
            _ => "0 3 * * *".to_string(),
        };
        let dir = match std::env::var("RTDB_BACKUP_DIR") {
            Ok(v) if !v.trim().is_empty() => v,
            _ => "./backups".to_string(),
        };
        let retention = env_parsed("RTDB_BACKUP_RETENTION", 7u32)?;
        // RT-040: an unusable cron must not boot healthy with backups that
        // silently never run. Only checked when the scheduler will use it —
        // `next_fire` covers both a malformed expression and a well-formed one
        // with no future fire time (e.g. `0 0 31 2 *`).
        if enabled {
            crate::scheduler::next_fire(&cron, crate::db::now_ms(), None).map_err(|err| {
                format!(
                    "RTDB_BACKUP_CRON={cron:?} is not a usable 5-field cron expression ({err}); \
                     fix the value or unset RTDB_BACKUP_CRON to use the default \"0 3 * * *\""
                )
            })?;
        }
        Ok(Self {
            enabled,
            cron,
            dir,
            retention,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backup_env() -> Result<BackupConfig, String> {
        BackupConfig::from_env()
    }

    /// RT-040: with backups enabled, a cron the scheduler cannot use fails
    /// boot naming the variable. Disabled, the same value is inert (the task
    /// never spawns) and boot still succeeds.
    #[test]
    #[serial_test::serial]
    fn invalid_cron_fails_boot_only_when_backups_are_enabled() {
        unsafe {
            let touched = ["RTDB_BACKUP_ENABLED", "RTDB_BACKUP_CRON"];
            let saved: Vec<Option<String>> =
                touched.iter().map(|k| std::env::var(k).ok()).collect();

            std::env::set_var("RTDB_BACKUP_CRON", "banana");
            std::env::set_var("RTDB_BACKUP_ENABLED", "false");
            let cfg = backup_env().expect("an unused cron is not validated while disabled");
            assert_eq!(cfg.cron, "banana");

            std::env::set_var("RTDB_BACKUP_ENABLED", "true");
            for cron in ["banana", "0 3 * * * *", "0 0 31 2 *"] {
                std::env::set_var("RTDB_BACKUP_CRON", cron);
                let err = backup_env().expect_err("an unusable cron must fail boot");
                assert!(
                    err.contains("RTDB_BACKUP_CRON"),
                    "error names the var: {err}"
                );
            }

            std::env::set_var("RTDB_BACKUP_CRON", "*/15 * * * *");
            let cfg = backup_env().expect("a usable cron boots");
            assert_eq!(cfg.cron, "*/15 * * * *");

            std::env::set_var("RTDB_BACKUP_CRON", "   ");
            let cfg = backup_env().expect("a blank cron keeps the default");
            assert_eq!(cfg.cron, "0 3 * * *");

            for (key, value) in touched.iter().zip(saved) {
                match value {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}
