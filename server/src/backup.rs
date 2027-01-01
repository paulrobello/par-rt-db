//! Managed `pg_dump` backup scheduler. When enabled at boot
//! (`RTDB_BACKUP_ENABLED=true`), a single background task runs `pg_dump`
//! against the configured Postgres on a 5-field UTC cron (`scheduler::next_fire`
//! — the same calculator the scheduled-txn feature uses) and retains the
//! newest `N` dumps in `backup_dir`. The connection string, query part
//! included, is parsed into `PG*` env vars on the child process; the URL never appears in argv (it would leak credentials in `ps`).

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Stdio;

use chrono::{DateTime, Datelike, NaiveDateTime, TimeZone, Timelike, Utc};
use tokio::time::{Duration, timeout};

use crate::db::now_ms;
use crate::error::RtDbError;
use crate::scheduler;

/// Cap on how long the loop sleeps in one `tokio::time::sleep` call. Bounds the
/// latency of a restart catching up to the next fire — a daily cron would
/// otherwise hang the task for ~24h, and a `SIGTERM` during that window would
/// be delayed. Mirrors the `MAX_SLEEP` pattern in `scheduler::run_scheduler`.
const MAX_BACKUP_SLEEP: Duration = Duration::from_secs(60);

/// The backup-task loop. Runs forever (until the process exits); pg_dump
/// failures and prune failures are logged and the loop continues — the backup
/// task must never crash the server. Spawned from `main` only when
/// `config.backup_enabled`.
/// The managed backup loop. Each dump opens the schema gate's backup window
/// (`SchemaGate::begin_backup`) for its duration: new schema DDL defers with a
/// retryable 409 while the dump reads, and the dump itself waits for in-flight
/// DDL to drain before starting — the two directions of the 2026-11-05
/// incident's migration/backup collision. No-op schema pushes are unaffected
/// (they never take DDL admission).
pub async fn run_backup_task(
    database_url: String,
    dir: String,
    cron: String,
    retention: u32,
    schema_gate: std::sync::Arc<crate::schema_gate::SchemaGate>,
) {
    tracing::info!(
        cron = %cron,
        dir = %dir,
        retention,
        "backup task started"
    );
    sweep_partials_once(&dir).await;
    loop {
        let now = now_ms();
        let next = match scheduler::next_fire(&cron, now, None) {
            Ok(t) => t,
            Err(err) => {
                // Unreachable from a booted server: `BackupConfig::from_env`
                // rejects an unusable cron at boot when backups are enabled
                // (RT-040). Kept for a direct caller of this task — re-fire on
                // a short timer so a bad expression surfaces in logs without
                // spinning, and never aborts the server.
                tracing::warn!(error = %err, cron = %cron, "backup cron invalid; sleeping");
                let _ = timeout(MAX_BACKUP_SLEEP, tokio::time::sleep(MAX_BACKUP_SLEEP)).await;
                continue;
            }
        };

        // Sleep until `next`, but in chunks ≤ MAX_BACKUP_SLEEP so a long cron
        // (e.g. daily) cannot hang a restart/respawn on the order of hours.
        while now_ms() < next {
            let remaining = (next - now_ms()).max(0) as u64;
            let chunk = Duration::from_millis(remaining).min(MAX_BACKUP_SLEEP);
            let _ = timeout(MAX_BACKUP_SLEEP, tokio::time::sleep(chunk)).await;
        }

        let _backup_hold = schema_gate.begin_backup().await;
        if let Err(err) = perform_backup(&database_url, &dir).await {
            tracing::error!(error = %err, "backup failed");
        }
        drop(_backup_hold);
        if let Err(err) = prune_old(&dir, retention).await {
            tracing::warn!(error = %err, "backup prune failed");
        }
    }
}

/// Parsed components of a `postgres://` URL, ready to set as `PG*` env vars on
/// the child. Each field is `Option` because the URL may legitimately omit any
/// of them (e.g. password, port). `pg_dump` falls back to its own defaults for
/// any unset `PG*` var.
#[derive(Default)]
struct PgEnv {
    user: Option<String>,
    password: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    database: Option<String>,
    hostaddr: Option<String>,
    sslmode: Option<String>,
    sslrootcert: Option<String>,
    sslcert: Option<String>,
    sslkey: Option<String>,
    options: Option<String>,
}

/// Parses a `postgres://` / `postgresql://` connection string into its `PG*`
/// env components. Used instead of passing the URL on the command line so the
/// password is not visible in `ps` / `/proc/<pid>/cmdline`. URL-encoded
/// credentials (decoded here — `url::Url::username`/`password`/path return the
/// raw percent-encoded form) and missing port/password are handled gracefully.
/// Query pairs win over the authority, as they do in sqlx, so the child tools
/// reach the server the same way this process does.
fn parse_pg_env(database_url: &str) -> Result<PgEnv, RtDbError> {
    use percent_encoding::percent_decode_str;
    let parsed =
        url::Url::parse(database_url).map_err(|_| RtDbError::internal("invalid database_url"))?;
    let scheme = parsed.scheme();
    if scheme != "postgres" && scheme != "postgresql" {
        return Err(RtDbError::internal(
            "database_url must use postgres:// or postgresql://",
        ));
    }
    let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
    let user = if parsed.username().is_empty() {
        None
    } else {
        Some(decode(parsed.username()))
    };
    let password = parsed.password().map(decode);
    // IPv6 brackets are URL syntax; a socket directory arrives percent-encoded.
    let host = parsed
        .host_str()
        .map(|h| decode(h.trim_matches(['[', ']'])));
    let port = parsed.port();
    // The dbname is the path with the leading '/' stripped; an empty path
    // means "no database specified" (pg_dump then uses PGDATABASE or the
    // Unix-user default).
    let database = {
        let path = parsed.path().trim_start_matches('/');
        if path.is_empty() {
            None
        } else {
            Some(decode(path))
        }
    };
    let mut pg = PgEnv {
        user,
        password,
        host,
        port,
        database,
        ..PgEnv::default()
    };
    for (key, value) in parsed.query_pairs() {
        let value = value.into_owned();
        match &*key {
            // sqlx prefers a socket directory over any host name, in either order.
            "host" => {
                let on_socket = pg.host.as_deref().is_some_and(|h| h.starts_with('/'));
                if value.starts_with('/') || !on_socket {
                    pg.host = Some(value);
                }
            }
            // Where to connect; `host` still names the server for TLS.
            "hostaddr" => pg.hostaddr = Some(value),
            "port" => {
                pg.port = Some(
                    value
                        .parse()
                        .map_err(|_| RtDbError::internal("invalid database_url"))?,
                );
            }
            "user" => pg.user = Some(value),
            "password" => pg.password = Some(value),
            "dbname" => pg.database = Some(value),
            // libpq accepts the lowercase spelling only; sqlx accepts any.
            "sslmode" | "ssl-mode" => pg.sslmode = Some(value.to_ascii_lowercase()),
            "sslrootcert" | "ssl-root-cert" | "ssl-ca" => pg.sslrootcert = Some(value),
            "sslcert" | "ssl-cert" => pg.sslcert = Some(value),
            "sslkey" | "ssl-key" => pg.sslkey = Some(value),
            "options" => push_option(&mut pg.options, &value),
            _ => {
                if let Some(name) = key
                    .strip_prefix("options[")
                    .and_then(|k| k.strip_suffix(']'))
                {
                    let setting = format!("{name}={value}")
                        .replace('\\', "\\\\")
                        .replace(' ', "\\ ");
                    push_option(&mut pg.options, &format!("-c {setting}"));
                }
            }
        }
    }
    // sqlx ignores hostaddr on a socket; libpq would connect to it over TCP.
    if pg.host.as_deref().is_some_and(|h| h.starts_with('/')) {
        pg.hostaddr = None;
    }
    Ok(pg)
}

/// Appends to a space-separated `PGOPTIONS` value.
fn push_option(options: &mut Option<String>, more: &str) {
    match options {
        Some(options) => {
            options.push(' ');
            options.push_str(more);
        }
        None => *options = Some(more.to_string()),
    }
}

/// Formats a UTC timestamp (epoch millis) as `YYYYmmddTHHMMSSZ` — an ISO-8601
/// basic-format filename-safe stamp. Lexicographic order equals chronological
/// order, which `prune_old` and the admin listing rely on. Uses `chrono` (the
/// codebase already depends on it for `scheduler::next_fire`) without the
/// `clock` feature.
fn format_timestamp_utc(ms: i64) -> String {
    // `now_ms()` can in principle produce a value outside chrono's
    // representable range on exotic platforms; fall back to the epoch rather
    // than panicking. The fallback is not load-bearing in practice.
    let dt = Utc
        .timestamp_millis_opt(ms)
        .single()
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        dt.year(),
        dt.month(),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second()
    )
}

/// Inverse of `format_timestamp_utc` — parses the filename stem
/// (`YYYYmmddTHHMMSSZ`) back to epoch millis. Used by the admin listing so
/// `createdMs` is the canonical stamp embedded in the name (filesystem `ctime`
/// is best-effort and not portable). Returns `None` on any malformed input.
fn parse_timestamp_utc(stem: &str) -> Option<i64> {
    let ndt = NaiveDateTime::parse_from_str(stem, "%Y%m%dT%H%M%SZ").ok()?;
    Some(Utc.from_utc_datetime(&ndt).timestamp_millis())
}

/// Validates a dump filename accepted by the download/delete/restore routes.
/// Accepts only `rtdb-<stamp>.dump` where `<stamp>` is the ISO-8601 basic stamp
/// `format_timestamp_utc` produces. This is the path-traversal guard for routes
/// that resolve a file under `backup_dir` from a client-supplied name.
pub(crate) fn validate_dump_name(name: &str) -> Result<(), RtDbError> {
    if !name.starts_with("rtdb-") || !name.ends_with(".dump") {
        return Err(RtDbError::bad_request("invalid backup filename"));
    }
    let stem = &name["rtdb-".len()..name.len() - ".dump".len()];
    // Defense in depth — the stamp grammar below already forbids these.
    if stem.contains('/') || stem.contains('\\') || stem.contains("..") {
        return Err(RtDbError::bad_request("invalid backup filename"));
    }
    // Reuses the same parser `list_backups` uses, so the grammar is identical.
    if parse_timestamp_utc(stem).is_none() {
        return Err(RtDbError::bad_request("invalid backup filename"));
    }
    Ok(())
}

/// Derives the restore target DB name `rtdb_restored_<stamp>` from a
/// `validate_dump_name`-valid filename.
pub(crate) fn restore_target_name(name: &str) -> String {
    let stem = &name["rtdb-".len()..name.len() - ".dump".len()];
    format!("rtdb_restored_{}", stem.to_ascii_lowercase())
}

/// Builds the dump filename `<dir>/rtdb-<UTC stamp>.dump` for the given
/// timestamp, creating `dir` if needed. The stamp has second resolution, so two
/// backups inside the same second (two manual `POST /admin/backup` triggers)
/// would silently overwrite one dump file; the stamp advances until the name is
/// free. The grammar is unchanged — listing, validation, and restore-target
/// naming are unaffected.
async fn backup_path(dir: &str, ms: i64) -> Result<PathBuf, RtDbError> {
    tokio::fs::create_dir_all(dir).await.map_err(|e| {
        tracing::error!(error = %e, "failed to create backup dir");
        RtDbError::internal("failed to create backup dir; see server logs")
    })?;
    let mut stamp_ms = ms;
    let mut path = PathBuf::from(dir);
    path.push(format!("rtdb-{}.dump", format_timestamp_utc(stamp_ms)));
    // Bounded: 60 colliding future-stamped files cannot occur in practice (the
    // stamp starts at `now`); on exhaustion the last path is returned and the
    // write overwrites, which is the pre-collision-guard behavior.
    for _ in 0..60 {
        if !tokio::fs::try_exists(&path).await.unwrap_or(false)
            && !tokio::fs::try_exists(partial_path(&path))
                .await
                .unwrap_or(false)
        {
            return Ok(path);
        }
        stamp_ms += 1000;
        path = PathBuf::from(dir);
        path.push(format!("rtdb-{}.dump", format_timestamp_utc(stamp_ms)));
    }
    Ok(path)
}

/// Where a dump is written until it is complete. The suffix keeps it out of
/// `list_backups`, `prune_old` and `validate_dump_name`.
fn partial_path(path: &std::path::Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".partial");
    PathBuf::from(name)
}

/// Removes dumps a previous process was stopped in the middle of writing.
async fn sweep_partials(dir: &str) {
    let Ok(mut reader) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = reader.next_entry().await {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("rtdb-")
            && name.ends_with(".dump.partial")
            && let Err(e) = tokio::fs::remove_file(entry.path()).await
        {
            tracing::warn!(error = %e, file = %name, "failed to delete partial backup");
        }
    }
}

/// `sweep_partials`, once per process: a later sweep could delete a dump that
/// is still being written.
async fn sweep_partials_once(dir: &str) {
    static SWEPT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    SWEPT.get_or_init(|| sweep_partials(dir)).await;
}

/// Makes a finished dump visible under its final name.
async fn publish_dump(partial: &std::path::Path, path: &std::path::Path) -> std::io::Result<()> {
    tokio::fs::File::open(partial).await?.sync_all().await?;
    // SEC-133: the dump is a full logical copy of every tenant database,
    // including rtdb_auth (password hashes, OAuth subjects, session rows).
    // Harden it to 0o600 so a permissive umask (the default 0o022 yields
    // 0o644) doesn't leave it world-readable. Best-effort: a failure to chmod
    // is logged, not fatal; re-raising would discard a good backup over a
    // perms quirk.
    if let Err(e) =
        tokio::fs::set_permissions(partial, std::fs::Permissions::from_mode(0o600)).await
    {
        tracing::warn!(path = %partial.display(), error = %e, "failed to chmod dump to 0o600");
    }
    tokio::fs::rename(partial, path).await
}

/// Runs `pg_dump --format=custom --file <path>` against the database, with the
/// connection parameters supplied as `PG*` env vars (never on argv). On
/// non-zero exit the pg_dump stderr is logged and a generic `internal` error
/// is returned (the stderr text never reaches a client-facing body — this is a
/// background task — but the same discipline applies for defense in depth).
pub(crate) async fn perform_backup(database_url: &str, dir: &str) -> Result<PathBuf, RtDbError> {
    let pg = parse_pg_env(database_url)?;
    sweep_partials_once(dir).await;
    let path = backup_path(dir, now_ms()).await?;
    let partial = partial_path(&path);

    let mut cmd = tokio::process::Command::new("pg_dump");
    cmd.arg("--format=custom");
    cmd.arg("--file");
    cmd.arg(&partial);
    apply_pg_env(&mut cmd, &pg, pg.database.as_deref());
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::null());
    cmd.stderr(Stdio::piped());

    let output = match cmd.output().await {
        Ok(output) => output,
        Err(e) => {
            tracing::error!(error = %e, "failed to spawn pg_dump");
            let _ = tokio::fs::remove_file(&partial).await;
            return Err(RtDbError::internal(
                "failed to spawn pg_dump; see server logs",
            ));
        }
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        tracing::error!(
            stderr = %stderr,
            code = ?output.status.code(),
            "pg_dump failed"
        );
        let _ = tokio::fs::remove_file(&partial).await;
        return Err(RtDbError::internal("pg_dump failed; see server logs"));
    }
    if let Err(e) = publish_dump(&partial, &path).await {
        tracing::error!(error = %e, "failed to finalize dump");
        let _ = tokio::fs::remove_file(&partial).await;
        return Err(RtDbError::internal(
            "failed to finalize dump; see server logs",
        ));
    }
    tracing::info!(path = %path.display(), "backup completed");
    Ok(path)
}

/// Sets the `PG*` env vars on `cmd` from the parsed connection URL, overriding
/// the database to `db_override`. Credentials travel via env, never argv.
/// `db_override = None` means "do not set PGDATABASE".
fn apply_pg_env(cmd: &mut tokio::process::Command, pg: &PgEnv, db_override: Option<&str>) {
    let port = pg.port.map(|p| p.to_string());
    for (name, value) in [
        ("PGUSER", pg.user.as_deref()),
        ("PGPASSWORD", pg.password.as_deref()),
        ("PGHOST", pg.host.as_deref()),
        ("PGHOSTADDR", pg.hostaddr.as_deref()),
        ("PGPORT", port.as_deref()),
        ("PGDATABASE", db_override),
        ("PGSSLMODE", pg.sslmode.as_deref()),
        ("PGSSLROOTCERT", pg.sslrootcert.as_deref()),
        ("PGSSLCERT", pg.sslcert.as_deref()),
        ("PGSSLKEY", pg.sslkey.as_deref()),
        ("PGOPTIONS", pg.options.as_deref()),
    ] {
        if let Some(value) = value {
            cmd.env(name, value);
        }
    }
}

/// `dropdb <target>` — cleans up a half-populated restore target after a FAILED
/// `pg_restore`, and pre-drops an existing target at the start of a retry so the
/// restore is idempotent (drop-and-recreate). Best-effort: failures are logged;
/// the caller maps nothing because a leftover target is not fatal (the next
/// `createdb` will surface the conflict with the manual recovery step). It never
/// forces the target's connections off: a target somebody else holds must fail
/// the retry with that step, not disappear under them.
async fn drop_restore_target(pg: &PgEnv, target: &str) -> Result<(), RtDbError> {
    let mut cmd = tokio::process::Command::new("dropdb");
    apply_pg_env(&mut cmd, pg, pg.database.as_deref());
    cmd.arg(target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let out = cmd.output().await.map_err(|e| {
        tracing::error!(error = %e, "failed to spawn dropdb");
        RtDbError::internal("failed to spawn dropdb; see server logs")
    })?;
    if !out.status.success() {
        tracing::warn!(
            stderr = %String::from_utf8_lossy(&out.stderr),
            target,
            "dropdb failed"
        );
    }
    Ok(())
}

/// `dropdb --force <target>` — ends a restore that a server stop cut short,
/// once that restore has made its target. Forced, unlike
/// [`drop_restore_target`]: the backend of the `pg_restore` killed with the
/// restore may still be closing, and nothing else connects to a target that was
/// never handed out.
async fn drop_made_restore_target(pg: &PgEnv, target: &str) {
    let mut cmd = tokio::process::Command::new("dropdb");
    apply_pg_env(&mut cmd, pg, pg.database.as_deref());
    cmd.arg("--force")
        .arg(target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    match cmd.output().await {
        Ok(out) if out.status.success() => tracing::info!(
            target = %target,
            "restore interrupted by shutdown; target dropped"
        ),
        Ok(out) => tracing::warn!(
            stderr = %String::from_utf8_lossy(&out.stderr),
            target = %target,
            "restore interrupted by shutdown; dropping the target failed"
        ),
        Err(error) => tracing::warn!(
            %error,
            target = %target,
            "restore interrupted by shutdown; spawning dropdb failed"
        ),
    }
}

/// Restores a dump into a freshly-created `rtdb_restored_<stamp>` Postgres DB.
/// The live `rtdb` DB is never touched — the committer and all live connections
/// keep running undisturbed, and the restore never passes `--create` to
/// `pg_restore` (that would recreate the archived db name `rtdb`, colliding with
/// the live one). Returns the target DB name. Only the unit tests call it: a
/// server restore goes through [`restore_to_new_db_unless`].
#[cfg(test)]
pub(crate) async fn restore_to_new_db(
    database_url: &str,
    dir: &str,
    name: &str,
) -> Result<String, RtDbError> {
    restore_to_new_db_unless(database_url, dir, name, std::future::pending()).await
}

/// [`restore_to_new_db`], ended as soon as `stopped` resolves, which a server
/// stop does. Every child of the restore dies with it, so nothing would finish
/// a target the restore made, let alone carry the live hot config into it: the
/// target is dropped instead. A crash or a `kill -9` gets no such chance and
/// leaves the target as it was, until the next restore of the same dump
/// replaces it.
pub(crate) async fn restore_to_new_db_unless(
    database_url: &str,
    dir: &str,
    name: &str,
    stopped: impl std::future::Future<Output = ()>,
) -> Result<String, RtDbError> {
    validate_dump_name(name)?;
    let target = restore_target_name(name);
    tokio::pin!(stopped);

    let mut path = PathBuf::from(dir);
    path.push(name);
    if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
        return Err(RtDbError::not_found("backup file not found"));
    }
    let pg = parse_pg_env(database_url)?;

    // After a cutover the server runs on a `rtdb_restored_<stamp>` database, so
    // the target derived from the dump name can be the live one.
    if pg.database.as_deref() == Some(target.as_str()) {
        return Err(RtDbError::conflict(format!(
            "restore target '{target}' is the database this server runs on; nothing was changed"
        )));
    }

    // Pre-drop an existing target so retrying the same dump is idempotent
    // (drop-and-recreate) instead of dead-ending on a 409. Best-effort: if the
    // drop fails (e.g. an operator still holds a connection to the target),
    // `createdb` below surfaces the conflict with the manual recovery step.
    tokio::select! {
        _ = drop_restore_target(&pg, &target) => {}
        () = &mut stopped => return Err(restore_interrupted()),
    }

    // 1) `createdb <target>` — connects to the original db (PGDATABASE = original)
    //    so it has somewhere to attach. The target name is the only argv. A
    //    stop does not cut it short: whether it made the target decides what
    //    the stop has to drop.
    let mut createdb = tokio::process::Command::new("createdb");
    apply_pg_env(&mut createdb, &pg, pg.database.as_deref());
    createdb
        .arg(&target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let out = createdb.output().await.map_err(|e| {
        tracing::error!(error = %e, "failed to spawn createdb");
        RtDbError::internal("failed to spawn createdb; see server logs")
    })?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        tracing::error!(stderr = %stderr, target = %target, "createdb failed");
        if stderr.contains("already exists") {
            return Err(RtDbError::conflict(
                "restore target database already exists and could not be dropped automatically; close active connections to it or drop it manually (dropdb), then retry. First make sure that no server runs on that database: this process cannot see another server's URL",
            ));
        }
        return Err(RtDbError::internal("createdb failed; see server logs"));
    }

    // 2) From here the target is this call's, and a stop costs it: left alone it
    //    would be filled by a `pg_restore` nobody waits for, and its dump's hot
    //    config would go into a cutover.
    tokio::select! {
        result = fill_restore_target(&pg, &target, &path, database_url) => result?,
        () = &mut stopped => {
            drop_made_restore_target(&pg, &target).await;
            return Err(restore_interrupted());
        }
    }
    Ok(target)
}

fn restore_interrupted() -> RtDbError {
    RtDbError::internal("restore interrupted by shutdown")
}

/// `pg_restore` into `target`, then the live hot config carried over the
/// dump's. A failure drops the target again.
async fn fill_restore_target(
    pg: &PgEnv,
    target: &str,
    path: &std::path::Path,
    database_url: &str,
) -> Result<(), RtDbError> {
    // `pg_restore --no-owner --no-privileges --dbname <target> <path>` —
    //    into the target DB. `--dbname` is what puts pg_restore into "restore
    //    into a live DB" mode; PGDATABASE alone is NOT enough (pg_restore errors
    //    with "one of -d/--dbname and -f/--file must be specified"). No
    //    `--create`: that would recreate the archived db name `rtdb`, colliding
    //    with the live one.
    let mut restore = tokio::process::Command::new("pg_restore");
    restore
        .arg("--no-owner")
        .arg("--no-privileges")
        .arg("--dbname")
        .arg(target)
        .arg(path);
    apply_pg_env(&mut restore, pg, Some(target));
    restore
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let out = restore.output().await.map_err(|e| {
        tracing::error!(error = %e, "failed to spawn pg_restore");
        RtDbError::internal("failed to spawn pg_restore; see server logs")
    })?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        tracing::error!(stderr = %stderr, target = %target, "pg_restore failed");
        let _ = drop_restore_target(pg, target).await; // clean up the partial target
        return Err(RtDbError::internal("pg_restore failed; see server logs"));
    }

    // The dump carries the source deployment's hot-config row (allowed
    // origins, quotas, rate limits). Replace it with this deployment's own so
    // cutting over cannot silently change them.
    if let Err(err) = carry_live_hot_config(database_url, target).await {
        let _ = drop_restore_target(pg, target).await;
        return Err(err);
    }
    Ok(())
}

/// Makes the restored `target` database's `rtdb_config` row equal to the live
/// database's: a row the live database holds is copied over the dump's, and no
/// live row removes the dump's, so the cutover boot seeds from env exactly as
/// the live deployment would. Without this, the persisted row in the dump
/// overrides this deployment's env on every boot.
async fn carry_live_hot_config(database_url: &str, target: &str) -> Result<(), RtDbError> {
    use sqlx::Connection;
    use sqlx::postgres::{PgConnectOptions, PgConnection};
    use std::str::FromStr;

    let fail = |what: &'static str| {
        move |e: sqlx::Error| {
            tracing::error!(error = %e, target, "restore: {what}");
            RtDbError::internal("restore failed to carry the live hot config; see server logs")
        }
    };
    let live_opts = PgConnectOptions::from_str(database_url)
        .map_err(|_| RtDbError::internal("invalid database_url"))?;
    let target_opts = live_opts.clone().database(target);

    let mut live = PgConnection::connect_with(&live_opts)
        .await
        .map_err(fail("connect to the live database"))?;
    let live_row: Option<(serde_json::Value,)> =
        sqlx::query_as("SELECT hot FROM rtdb_config WHERE id = 1")
            .fetch_optional(&mut live)
            .await
            .map_err(fail("read the live rtdb_config row"))?;
    let _ = live.close().await;

    let mut conn = PgConnection::connect_with(&target_opts)
        .await
        .map_err(fail("connect to the restored database"))?;
    let has_table: bool = sqlx::query_scalar("SELECT to_regclass('rtdb_config') IS NOT NULL")
        .fetch_one(&mut conn)
        .await
        .map_err(fail("probe the restored rtdb_config table"))?;
    if has_table {
        sqlx::query("DELETE FROM rtdb_config")
            .execute(&mut conn)
            .await
            .map_err(fail("clear the restored rtdb_config row"))?;
        if let Some((hot,)) = live_row {
            sqlx::query("INSERT INTO rtdb_config (id, hot) VALUES (1, $1)")
                .bind(hot)
                .execute(&mut conn)
                .await
                .map_err(fail("write the live rtdb_config row"))?;
        }
    }
    let _ = conn.close().await;
    Ok(())
}

/// Deletes all but the newest `retention` managed dumps in `dir`, the files
/// named `rtdb-<stamp>.dump` (`retention` 0 keeps every file). Other files are
/// neither counted nor deleted. Dumps
/// are sorted by name descending (ISO-8601 stamps make lexicographic order
/// chronological); everything past the first `retention` is removed. Per-file
/// deletion errors are logged and skipped — a single unreadable file does not
/// abort the sweep.
async fn prune_old(dir: &str, retention: u32) -> Result<(), RtDbError> {
    if retention == 0 {
        return Ok(());
    }
    let mut names: Vec<String> = Vec::new();
    let mut reader = match tokio::fs::read_dir(dir).await {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            tracing::error!(error = %e, "failed to read backup dir");
            return Err(RtDbError::internal(
                "failed to read backup dir; see server logs",
            ));
        }
    };
    while let Some(entry) = reader.next_entry().await.map_err(|e| {
        tracing::error!(error = %e, "failed to read dir entry");
        RtDbError::internal("failed to read dir entry; see server logs")
    })? {
        let name = entry.file_name().to_string_lossy().into_owned();
        if validate_dump_name(&name).is_ok() {
            names.push(name);
        }
    }
    // Newest first (lexicographic = chronological for ISO-8601 stamps).
    names.sort_by(|a, b| b.cmp(a));
    let keep = retention as usize;
    if names.len() <= keep {
        return Ok(());
    }
    for name in names.into_iter().skip(keep) {
        let path = PathBuf::from(dir).join(&name);
        if let Err(e) = tokio::fs::remove_file(&path).await {
            tracing::warn!(error = %e, file = %name, "prune: failed to delete backup");
        }
    }
    Ok(())
}

/// Lists the `rtdb-*.dump` files in `dir` newest-first, with their size in
/// bytes and the timestamp parsed from the name as `createdMs`. A missing dir
/// yields an empty list — `GET /admin/backups` must never 500 just because no
/// backup has run yet.
pub(crate) async fn list_backups(dir: &str) -> Result<Vec<BackupFile>, RtDbError> {
    let mut out: Vec<BackupFile> = Vec::new();
    let mut reader = match tokio::fs::read_dir(dir).await {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => {
            tracing::error!(error = %e, "failed to read backup dir");
            return Err(RtDbError::internal(
                "failed to read backup dir; see server logs",
            ));
        }
    };
    while let Some(entry) = reader.next_entry().await.map_err(|e| {
        tracing::error!(error = %e, "failed to read dir entry");
        RtDbError::internal("failed to read dir entry; see server logs")
    })? {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !(name.starts_with("rtdb-") && name.ends_with(".dump")) {
            continue;
        }
        let stem = &name["rtdb-".len()..name.len() - ".dump".len()];
        // Fall back to 0 when the filename is malformed; size still carries
        // useful info and the entry shouldn't be hidden by a parse miss.
        let created_ms = parse_timestamp_utc(stem).unwrap_or(0);
        let size_bytes = entry.metadata().await.map(|m| m.len()).unwrap_or(0);
        out.push(BackupFile {
            name,
            size_bytes,
            created_ms,
        });
    }
    // Newest first (lexicographic = chronological for ISO-8601 stamps).
    out.sort_by(|a, b| b.name.cmp(&a.name));
    Ok(out)
}

/// One managed-backup file as exposed by `GET /admin/backups`.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BackupFile {
    pub name: String,
    pub size_bytes: u64,
    pub created_ms: i64,
}

#[cfg(test)]
mod tests {
    use crate::test_databases::TestDatabases;

    #[tokio::test]
    async fn partial_dumps_are_unlisted_and_swept() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let done = dir.path().join("rtdb-20260727T030000Z.dump");
        let partial = super::partial_path(&dir.path().join("rtdb-20260728T030000Z.dump"));
        assert!(partial.ends_with("rtdb-20260728T030000Z.dump.partial"));
        tokio::fs::write(&done, b"ok").await.unwrap();
        tokio::fs::write(&partial, b"truncat").await.unwrap();

        let listed = super::list_backups(root).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(super::validate_dump_name("rtdb-20260728T030000Z.dump.partial").is_err());
        // The stamp of an in-flight dump is taken.
        let stamp = super::parse_timestamp_utc("20260728T030000Z").unwrap();
        let next = super::backup_path(root, stamp).await.unwrap();
        assert!(next.ends_with("rtdb-20260728T030001Z.dump"));

        super::sweep_partials(root).await;
        assert!(!partial.exists());
        assert!(done.exists());
    }

    use super::*;

    #[test]
    fn parse_pg_env_basic_postgres_url() {
        let pg = parse_pg_env("postgres://u:p@host:5432/db").unwrap();
        assert_eq!(pg.user.as_deref(), Some("u"));
        assert_eq!(pg.password.as_deref(), Some("p"));
        assert_eq!(pg.host.as_deref(), Some("host"));
        assert_eq!(pg.port, Some(5432));
        assert_eq!(pg.database.as_deref(), Some("db"));
    }

    #[test]
    fn parse_pg_env_accepts_postgresql_scheme() {
        let pg = parse_pg_env("postgresql://u:p@host:5432/db").unwrap();
        assert_eq!(pg.user.as_deref(), Some("u"));
        assert_eq!(pg.database.as_deref(), Some("db"));
    }

    #[test]
    fn parse_pg_env_decodes_url_encoded_credentials() {
        // `p@ss:word` URL-encoded — `url::Url::password` returns it decoded.
        let pg = parse_pg_env("postgres://us%40er:p%40ss%3Aword@h:5433/d").unwrap();
        assert_eq!(pg.user.as_deref(), Some("us@er"));
        assert_eq!(pg.password.as_deref(), Some("p@ss:word"));
        assert_eq!(pg.port, Some(5433));
        assert_eq!(pg.database.as_deref(), Some("d"));
    }

    #[test]
    fn parse_pg_env_handles_missing_port_and_password() {
        let pg = parse_pg_env("postgres://user@host/dbname").unwrap();
        assert_eq!(pg.user.as_deref(), Some("user"));
        assert_eq!(pg.password, None);
        assert_eq!(pg.host.as_deref(), Some("host"));
        assert_eq!(pg.port, None);
        assert_eq!(pg.database.as_deref(), Some("dbname"));
    }

    #[test]
    fn parse_pg_env_handles_missing_database() {
        let pg = parse_pg_env("postgres://u:p@host:5432").unwrap();
        assert_eq!(pg.database, None);
    }

    /// The `PG*` variables a child of this module would be given for `url`.
    fn child_env(url: &str) -> std::collections::BTreeMap<String, String> {
        let pg = parse_pg_env(url).expect("parse");
        let mut cmd = tokio::process::Command::new("pg_dump");
        apply_pg_env(&mut cmd, &pg, pg.database.as_deref());
        cmd.as_std()
            .get_envs()
            .filter_map(|(k, v)| {
                Some((
                    k.to_string_lossy().into_owned(),
                    v?.to_string_lossy().into_owned(),
                ))
            })
            .collect()
    }

    fn env_of(pairs: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn parse_pg_env_takes_a_socket_directory_from_query_or_host() {
        let expected = env_of(&[
            ("PGUSER", "u"),
            ("PGPASSWORD", "p"),
            ("PGHOST", "/var/run/pg"),
            ("PGPORT", "5433"),
            ("PGDATABASE", "d"),
        ]);
        for url in [
            "postgres://u:p@localhost/d?host=/var/run/pg&port=5433",
            "postgres://u:p@%2Fvar%2Frun%2Fpg:5433/d",
            // sqlx keeps the socket whatever host name follows it.
            "postgres://u:p@%2Fvar%2Frun%2Fpg:5433/d?host=elsewhere",
        ] {
            assert_eq!(child_env(url), expected, "{url}");
        }
    }

    #[test]
    fn parse_pg_env_applies_the_query_over_the_authority() {
        let url = "postgres://a:b@h:1/d?user=u&password=p%20w&dbname=e&host=db.internal\
                   &sslmode=VERIFY-FULL&sslrootcert=/ca.pem&sslcert=/c.pem&sslkey=/k.pem\
                   &options=-c%20geqo%3Doff&options[search_path]=a%20b";
        assert_eq!(
            child_env(url),
            env_of(&[
                ("PGUSER", "u"),
                ("PGPASSWORD", "p w"),
                ("PGHOST", "db.internal"),
                ("PGPORT", "1"),
                ("PGDATABASE", "e"),
                ("PGSSLMODE", "verify-full"),
                ("PGSSLROOTCERT", "/ca.pem"),
                ("PGSSLCERT", "/c.pem"),
                ("PGSSLKEY", "/k.pem"),
                ("PGOPTIONS", "-c geqo=off -c search_path=a\\ b"),
            ])
        );
        let aliased = child_env(
            "postgres://h/d?ssl-mode=require&ssl-ca=/ca&ssl-cert=/c&ssl-key=/k&hostaddr=10.0.0.1",
        );
        assert_eq!(
            aliased,
            env_of(&[
                ("PGHOST", "h"),
                ("PGHOSTADDR", "10.0.0.1"),
                ("PGDATABASE", "d"),
                ("PGSSLMODE", "require"),
                ("PGSSLROOTCERT", "/ca"),
                ("PGSSLCERT", "/c"),
                ("PGSSLKEY", "/k"),
            ])
        );
        assert_eq!(child_env("postgres://[::1]/d")["PGHOST"], "::1");
    }

    // `host` names the server the certificate is verified against; `hostaddr`
    // only says where to connect.
    #[test]
    fn parse_pg_env_keeps_hostaddr_beside_the_host() {
        for url in [
            "postgres://db.example/d?sslmode=verify-full&hostaddr=10.0.0.1",
            "postgres:///d?host=db.example&hostaddr=10.0.0.1&sslmode=verify-full",
            "postgres:///d?hostaddr=10.0.0.1&host=db.example&sslmode=verify-full",
        ] {
            assert_eq!(
                child_env(url),
                env_of(&[
                    ("PGHOST", "db.example"),
                    ("PGHOSTADDR", "10.0.0.1"),
                    ("PGDATABASE", "d"),
                    ("PGSSLMODE", "verify-full"),
                ]),
                "{url}"
            );
        }
        // libpq would connect over TCP to hostaddr; sqlx stays on the socket.
        for url in [
            "postgres:///d?host=/var/run/pg&hostaddr=10.0.0.1",
            "postgres:///d?hostaddr=10.0.0.1&host=/var/run/pg",
            "postgres://%2Fvar%2Frun%2Fpg/d?hostaddr=10.0.0.1",
        ] {
            assert_eq!(
                child_env(url),
                env_of(&[("PGHOST", "/var/run/pg"), ("PGDATABASE", "d")]),
                "{url}"
            );
        }
    }

    #[test]
    fn parse_pg_env_rejects_non_postgres_scheme() {
        assert!(parse_pg_env("mysql://u:p@h/db").is_err());
        assert!(parse_pg_env("not a url").is_err());
    }

    #[test]
    fn timestamp_format_round_trips() {
        // 2026-07-28T14:30:45Z. Derive the epoch-ms via the same code path
        // `parse_timestamp_utc` uses (chrono) so the assertion is on the
        // round-trip, not a hand-computed magic number.
        let dt = NaiveDateTime::parse_from_str("2026-07-28T14:30:45", "%Y-%m-%dT%H:%M:%S").unwrap();
        let ms = Utc.from_utc_datetime(&dt).timestamp_millis();
        let stamp = format_timestamp_utc(ms);
        assert_eq!(stamp, "20260728T143045Z");
        assert_eq!(parse_timestamp_utc(&stamp).unwrap(), ms);
    }

    #[test]
    fn parse_timestamp_utc_rejects_garbage() {
        assert!(parse_timestamp_utc("not-a-stamp").is_none());
        assert!(parse_timestamp_utc("20260728143045").is_none()); // missing T
    }

    #[test]
    fn validate_dump_name_accepts_well_formed() {
        assert!(validate_dump_name("rtdb-20260728T143045Z.dump").is_ok());
    }

    #[test]
    fn validate_dump_name_rejects_traversal_and_garbage() {
        // path traversal attempts
        assert!(validate_dump_name("../etc/passwd").is_err());
        assert!(validate_dump_name("rtdb-../../x.dump").is_err());
        assert!(validate_dump_name("rtdb-20260728T143045Z.dump/../../x").is_err());
        assert!(validate_dump_name("rtdb-2026/0728.dump").is_err());
        // wrong shape
        assert!(validate_dump_name("rtdb-20260728143045.dump").is_err()); // missing T/Z
        assert!(validate_dump_name("other-20260728T143045Z.dump").is_err()); // wrong prefix
        assert!(validate_dump_name("rtdb-20260728T143045Z").is_err()); // missing .dump
        assert!(validate_dump_name("").is_err());
    }

    #[test]
    fn restore_target_name_is_scoped_stamp() {
        assert_eq!(
            restore_target_name("rtdb-20260728T143045Z.dump"),
            "rtdb_restored_20260728t143045z"
        );
    }

    #[test]
    fn backup_filenames_sort_chronologically() {
        // Newest-first lexicographic ordering is chronological for ISO-8601
        // stamps — `prune_old` and the admin listing rely on this.
        let mut names = vec![
            "rtdb-20260728T030000Z.dump",
            "rtdb-20260727T030000Z.dump",
            "rtdb-20260729T030000Z.dump",
        ];
        names.sort_by(|a, b| b.cmp(a));
        assert_eq!(
            names,
            vec![
                "rtdb-20260729T030000Z.dump",
                "rtdb-20260728T030000Z.dump",
                "rtdb-20260727T030000Z.dump",
            ]
        );
    }

    #[tokio::test]
    async fn backup_path_advances_past_same_second_collision() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();
        const MS: i64 = 1_785_249_000_000; // 2026-07-28T14:30:00Z
        let first = backup_path(&dir_path, MS).await.unwrap();
        assert_eq!(
            first.file_name().unwrap().to_string_lossy(),
            "rtdb-20260728T143000Z.dump"
        );
        tokio::fs::write(&first, b"dump").await.unwrap();
        // A second backup in the same second must not overwrite: the stamp
        // advances one second and the filename grammar stays intact.
        let second = backup_path(&dir_path, MS).await.unwrap();
        assert_eq!(
            second.file_name().unwrap().to_string_lossy(),
            "rtdb-20260728T143001Z.dump"
        );
        assert_ne!(first, second);
    }

    #[test]
    fn next_fire_reuse_returns_sane_future_for_default_cron() {
        // The default backup cron is `0 3 * * *` (daily 03:00 UTC). The next
        // fire must be strictly after `now` and at most ~1 day away.
        let now = now_ms();
        let next = scheduler::next_fire("0 3 * * *", now, None).unwrap();
        assert!(next > now);
        assert!(next - now <= 24 * 60 * 60 * 1000 + 60 * 1000);
    }

    #[tokio::test]
    async fn prune_old_keeps_newest_retention_and_deletes_rest() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        // Seed five backups (one per day). Names are ISO-stamped so the sort
        // is chronological.
        for day in 20..=24u32 {
            let stamp = format!("202607{:02}T030000Z", day); // 2026-07-20..24
            let path = dir.path().join(format!("rtdb-{stamp}.dump"));
            tokio::fs::write(&path, b"x")
                .await
                .expect("write fake dump");
        }
        // Add a non-matching file to confirm the filter skips it.
        tokio::fs::write(dir.path().join("README.txt"), b"nope")
            .await
            .unwrap();
        // And a `.dump` that doesn't match the prefix.
        tokio::fs::write(dir.path().join("other-20260725T030000Z.dump"), b"nope")
            .await
            .unwrap();

        // Retention = 2 → keep 2026-07-23 and 2026-07-24; delete the other 3.
        prune_old(&dir_path, 2).await.expect("prune ok");

        let mut remaining: Vec<String> = Vec::new();
        let mut reader = tokio::fs::read_dir(&dir_path).await.unwrap();
        while let Some(entry) = reader.next_entry().await.unwrap() {
            remaining.push(entry.file_name().to_string_lossy().into_owned());
        }
        remaining.sort();
        assert_eq!(
            remaining,
            vec![
                "README.txt".to_string(),
                "other-20260725T030000Z.dump".to_string(),
                "rtdb-20260723T030000Z.dump".to_string(),
                "rtdb-20260724T030000Z.dump".to_string(),
            ]
        );
    }

    // 0 means "keep every dump", as it does for the audit-log and webhook
    // retention settings.
    #[tokio::test]
    async fn prune_old_with_retention_zero_keeps_every_dump() {
        let dir = std::env::temp_dir().join(format!("rtdb-keep-{}", uuid::Uuid::now_v7().simple()));
        tokio::fs::create_dir_all(&dir).await.expect("mkdir");
        for name in ["rtdb-20260101T000000Z.dump", "rtdb-20260102T000000Z.dump"] {
            tokio::fs::write(dir.join(name), b"d").await.expect("write");
        }
        let dir_path = dir.to_string_lossy().into_owned();

        prune_old(&dir_path, 0).await.expect("prune ok");

        let left = list_backups(&dir_path).await.expect("list").len();
        tokio::fs::remove_dir_all(&dir).await.expect("cleanup");
        assert_eq!(left, 2);
    }

    #[tokio::test]
    async fn prune_old_missing_dir_is_ok() {
        // A missing backup dir is normal (no run has happened yet); prune is a
        // no-op rather than an error.
        prune_old("/nonexistent/rtdb-backup-test-dir", 7)
            .await
            .expect("missing dir is ok");
    }

    #[tokio::test]
    async fn list_backups_missing_dir_is_empty() {
        let listed = list_backups("/nonexistent/rtdb-backup-test-dir")
            .await
            .expect("missing dir is ok");
        assert!(listed.is_empty());
    }

    #[tokio::test]
    async fn list_backups_returns_newest_first_with_parsed_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();
        tokio::fs::write(dir.path().join("rtdb-20260727T030000Z.dump"), b"aa")
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("rtdb-20260729T030000Z.dump"), b"c")
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("rtdb-20260728T030000Z.dump"), b"bbb")
            .await
            .unwrap();
        // Non-matching files are filtered out.
        tokio::fs::write(dir.path().join("README.txt"), b"x")
            .await
            .unwrap();

        let listed = list_backups(&dir_path).await.expect("list ok");
        assert_eq!(listed.len(), 3);
        // Expected createdMs derived via chrono so the assertion is on the
        // parse, not a hand-computed magic number.
        let expected_ms = |s: &str| {
            let ndt = NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S").unwrap();
            Utc.from_utc_datetime(&ndt).timestamp_millis()
        };
        // Newest first.
        assert_eq!(listed[0].name, "rtdb-20260729T030000Z.dump");
        assert_eq!(listed[0].size_bytes, 1);
        assert_eq!(listed[0].created_ms, expected_ms("2026-07-29T03:00:00"));
        assert_eq!(listed[1].name, "rtdb-20260728T030000Z.dump");
        assert_eq!(listed[1].size_bytes, 3);
        assert_eq!(listed[2].name, "rtdb-20260727T030000Z.dump");
        assert_eq!(listed[2].size_bytes, 2);
    }

    /// Major version from a tool `--version` line or `server_version` —
    /// `"pg_dump (PostgreSQL) 16.4 (Ubuntu …)"` → 16. The first
    /// whitespace-delimited token starting with a digit is the version.
    fn version_major(text: &str) -> Option<u32> {
        text.split_whitespace()
            .find(|t| t.starts_with(|c: char| c.is_ascii_digit()))
            .and_then(|t| t.split('.').next()?.parse::<u32>().ok())
    }

    /// Shared prelude for the end-to-end pg-tool tests: returns the base URL
    /// and its parsed `PgEnv`, or `None` after an eprintln (the historical
    /// probe style) when the test must self-skip — a pg tool missing from
    /// PATH, the dev Postgres unreachable (`cargo test --lib` without
    /// `make dev-db-up` must stay green), or a pg_dump client older than the
    /// server (an older pg_dump hard-fails against a newer server; CI images
    /// can ship older clients than the pg17 dev DB).
    async fn pg_tool_env() -> Option<(String, PgEnv)> {
        let out = match tokio::process::Command::new("pg_dump")
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .output()
            .await
        {
            Ok(o) if o.status.success() => o,
            _ => {
                eprintln!("skipping: pg_dump not found on PATH");
                return None;
            }
        };
        let client_version = String::from_utf8_lossy(&out.stdout).into_owned();
        let client_major = match version_major(&client_version) {
            Some(m) => m,
            None => {
                eprintln!("skipping: cannot parse pg_dump version from {client_version:?}");
                return None;
            }
        };
        for tool in ["pg_restore", "createdb", "dropdb"] {
            let probe = tokio::process::Command::new(tool)
                .arg("--version")
                .stderr(Stdio::null())
                .stdout(Stdio::null())
                .status()
                .await;
            if !matches!(probe, Ok(s) if s.success()) {
                eprintln!("skipping: {tool} not found on PATH");
                return None;
            }
        }

        let base_url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let pool = match sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(2))
            .connect(&base_url)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                eprintln!("skipping: dev postgres unreachable at {base_url}: {e}");
                return None;
            }
        };
        let server_version: Result<(i64,), _> =
            sqlx::query_as("SELECT current_setting('server_version_num')::bigint / 10000")
                .fetch_one(&pool)
                .await;
        let server_major = match server_version {
            Ok((major,)) => major as u32,
            Err(e) => {
                eprintln!("skipping: cannot read server version: {e}");
                pool.close().await;
                return None;
            }
        };
        pool.close().await;
        if client_major < server_major {
            eprintln!(
                "skipping: pg_dump client v{client_major} is older than server v{server_major}; \
                 pg_dump would refuse the newer server"
            );
            return None;
        }
        let pg = parse_pg_env(&base_url).expect("url parses — it just connected");
        Some((base_url, pg))
    }

    /// `createdb <name>` through the module's PG-env discipline (credentials
    /// via env, never argv) — the same spawn shape `restore_to_new_db` uses.
    async fn createdb(pg: &PgEnv, name: &str) {
        let mut cmd = tokio::process::Command::new("createdb");
        apply_pg_env(&mut cmd, pg, pg.database.as_deref());
        cmd.arg(name)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let out = cmd.output().await.expect("spawn createdb");
        assert!(
            out.status.success(),
            "createdb {name} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// End-to-end `perform_backup` against the dev Postgres, dumping a
    /// DEDICATED throwaway database — never the shared `rtdb` DB, which every
    /// concurrently-running test binary mutates (a pg_dump racing their DDL
    /// can fail mid-dump; that nondeterminism is why this test was originally
    /// `#[ignore]`d). Self-skips via `pg_tool_env`.
    #[tokio::test]
    async fn perform_backup_against_dev_postgres() {
        let Some((base_url, pg)) = pg_tool_env().await else {
            return;
        };

        // `t<uuid-v7>` is merge_test.rs's throwaway-physical-DB convention: a
        // uuid suffix keeps parallel runs distinct. Note dev-db-clean reaps
        // schemas inside `rtdb`, not physical DBs — the guard below is the
        // real cleanup; this name only keeps the artifact in the recognizable
        // test namespace if a hard kill leaks it.
        let src = format!("t{}", uuid::Uuid::now_v7().simple());
        createdb(&pg, &src).await;
        let mut dbs = TestDatabases::new(&base_url);
        dbs.track(&src);

        let src_url = url_with_db(&base_url, &src);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&src_url)
            .await
            .expect("connect dedicated source db");
        crate::db::bootstrap(&pool)
            .await
            .expect("bootstrap rtdb_auth in source db");
        // One seeded registry row so the dump provably carries data, not just
        // bootstrap DDL.
        sqlx::query("INSERT INTO rtdb_auth.databases (name, created_at) VALUES ($1, $2)")
            .bind(format!("src_marker_{}", uuid::Uuid::now_v7().simple()))
            .bind(crate::db::now_ms())
            .execute(&pool)
            .await
            .expect("seed marker row");
        pool.close().await;

        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();
        let path = perform_backup(&src_url, &dir_path)
            .await
            .expect("backup ok");
        assert!(
            path.exists(),
            "dump file should exist at {}",
            path.display()
        );
        assert!(
            tokio::fs::metadata(&path)
                .await
                .map(|m| m.len() > 0)
                .unwrap_or(false),
            "dump file should be non-empty"
        );
        // SEC-133: dump is a full copy of every tenant DB incl. rtdb_auth, so
        // it must be hardened to 0o600 right after pg_dump writes it. `mode &
        // 0o777` drops the file-type bits, leaving the permission bits.
        let mode = tokio::fs::metadata(&path)
            .await
            .expect("metadata for mode")
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "dump should be 0o600 (SEC-133), got {:o}",
            mode & 0o777
        );
    }

    /// End-to-end dump → restore round-trip from a DEDICATED throwaway source
    /// database (same rationale as `perform_backup_against_dev_postgres`),
    /// proving CONTENT survival — not just schema: the restored
    /// `rtdb_restored_*` DB must carry `rtdb_auth` and the seeded registry
    /// row verbatim. Also pins the retry contract: restoring the same dump
    /// twice pre-drops the existing target and succeeds (idempotent
    /// drop-and-recreate); when the pre-drop cannot run (a connection still
    /// open on the target), the retry fails with `Conflict` naming the manual
    /// recovery step. Self-skips via `pg_tool_env`.
    #[tokio::test]
    async fn restore_to_new_db_against_dev_postgres() {
        let Some((base_url, pg)) = pg_tool_env().await else {
            return;
        };

        // `t<uuid-v7>` throwaway physical DB — see the backup test's note.
        let src = format!("t{}", uuid::Uuid::now_v7().simple());
        createdb(&pg, &src).await;
        let mut dbs = TestDatabases::new(&base_url);
        dbs.track(&src);

        let src_url = url_with_db(&base_url, &src);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&src_url)
            .await
            .expect("connect dedicated source db");
        crate::db::bootstrap(&pool)
            .await
            .expect("bootstrap rtdb_auth in source db");
        // bootstrap seeds nothing into rtdb_auth.databases (only
        // db::create_database inserts registry rows), so this is the ONLY row
        // — a fixed created_at gives an exact-value assertion after restore.
        let marker_db = format!("marker_{}", uuid::Uuid::now_v7().simple());
        const MARKER_CREATED_AT: i64 = 1_234_567_890_123;
        sqlx::query("INSERT INTO rtdb_auth.databases (name, created_at) VALUES ($1, $2)")
            .bind(&marker_db)
            .bind(MARKER_CREATED_AT)
            .execute(&pool)
            .await
            .expect("seed marker row");
        pool.close().await;

        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        // Make a real dump of the dedicated source first.
        let dumped = perform_backup(&src_url, &dir_path)
            .await
            .expect("backup ok");
        let name = dumped.file_name().unwrap().to_string_lossy().into_owned();

        // Restore into a fresh target DB.
        let target = restore_to_new_db(&src_url, &dir_path, &name)
            .await
            .expect("restore ok");
        dbs.track(&target);
        assert_eq!(target, restore_target_name(&name));
        assert!(target.starts_with("rtdb_restored_"));

        // Content proof: rtdb_auth exists in the target (the query itself
        // fails otherwise) and the seeded row survived verbatim — exactly one
        // registry row, with its exact created_at.
        let target_url = url_with_db(&base_url, &target);
        let tpool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&target_url)
            .await
            .expect("connect restored db");
        let (count,): (i64,) = sqlx::query_as("SELECT count(*) FROM rtdb_auth.databases")
            .fetch_one(&tpool)
            .await
            .expect("rtdb_auth.databases must exist in the restored db");
        assert_eq!(
            count, 1,
            "restored registry must carry exactly the seeded row"
        );
        let (created_at,): (i64,) =
            sqlx::query_as("SELECT created_at FROM rtdb_auth.databases WHERE name = $1")
                .bind(&marker_db)
                .fetch_one(&tpool)
                .await
                .expect("marker row must survive the round-trip");
        assert_eq!(
            created_at, MARKER_CREATED_AT,
            "seeded value must survive verbatim"
        );
        tpool.close().await;

        // IMP-020: the dump's rtdb_config row belongs to the source
        // deployment. The restored db must carry the LIVE deployment's row
        // instead (here: the row as it stands after the dump), and no row at
        // all when the live deployment has none.
        let live_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&src_url)
            .await
            .expect("connect live source db");
        sqlx::query("INSERT INTO rtdb_config (id, hot) VALUES (1, $1)")
            .bind(serde_json::json!({"allowedOrigins": ["https://dump-origin.example"]}))
            .execute(&live_pool)
            .await
            .expect("seed the row the dump will carry");
        live_pool.close().await;
        let dumped2 = perform_backup(&src_url, &dir_path)
            .await
            .expect("second backup ok");
        let name2 = dumped2.file_name().unwrap().to_string_lossy().into_owned();
        let live_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&src_url)
            .await
            .expect("reconnect live source db");
        sqlx::query("UPDATE rtdb_config SET hot = $1 WHERE id = 1")
            .bind(serde_json::json!({"allowedOrigins": ["https://live-origin.example"]}))
            .execute(&live_pool)
            .await
            .expect("diverge the live row from the dump");
        let hot_target = restore_to_new_db(&src_url, &dir_path, &name2)
            .await
            .expect("restore of the second dump ok");
        dbs.track(&hot_target);
        let hpool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url_with_db(&base_url, &hot_target))
            .await
            .expect("connect restored db with hot row");
        let (hot,): (serde_json::Value,) =
            sqlx::query_as("SELECT hot FROM rtdb_config WHERE id = 1")
                .fetch_one(&hpool)
                .await
                .expect("restored db must carry the live rtdb_config row");
        assert_eq!(
            hot,
            serde_json::json!({"allowedOrigins": ["https://live-origin.example"]}),
            "the dump's hot config must not override the live deployment's"
        );
        hpool.close().await;
        sqlx::query("DELETE FROM rtdb_config")
            .execute(&live_pool)
            .await
            .expect("remove the live row");
        live_pool.close().await;
        let hot_target = restore_to_new_db(&src_url, &dir_path, &name2)
            .await
            .expect("restore with no live row ok");
        let hpool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url_with_db(&base_url, &hot_target))
            .await
            .expect("reconnect restored db");
        let (rows,): (i64,) = sqlx::query_as("SELECT count(*) FROM rtdb_config")
            .fetch_one(&hpool)
            .await
            .expect("count restored rtdb_config rows");
        assert_eq!(rows, 0, "no live row means no carried row either");
        hpool.close().await;

        // Retry with the same dump: the existing target is pre-dropped and the
        // restore is an idempotent drop-and-recreate into the same target name.
        let retried = restore_to_new_db(&src_url, &dir_path, &name)
            .await
            .expect("retry restore ok");
        assert_eq!(retried, target, "retry must recreate the same target");

        // When the pre-drop cannot run — a connection still open on the target
        // — the retry fails with Conflict naming the manual recovery step
        // instead of dead-ending the operator.
        let held = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&target_url)
            .await
            .expect("connect to hold the target open");
        sqlx::query("SELECT 1")
            .execute(&held)
            .await
            .expect("open the backend session");
        let err = restore_to_new_db(&src_url, &dir_path, &name)
            .await
            .expect_err("restore over a held target must fail");
        assert_eq!(err.code, crate::error::ErrorCode::Conflict);
        assert!(
            err.message.contains("already exists"),
            "got: {}",
            err.message
        );
        assert!(
            err.message.contains("dropdb"),
            "conflict must name the manual recovery step, got: {}",
            err.message
        );
        held.close().await;
    }

    /// A well-formed name whose file is absent fails `not_found` before any pg
    /// tool is spawned (the exists-check precedes `parse_pg_env` and every
    /// child process), so this needs no probes and always runs.
    #[tokio::test]
    async fn restore_to_new_db_missing_dump_is_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();
        let err = restore_to_new_db(
            "postgres://u:p@127.0.0.1:55434/rtdb",
            &dir_path,
            "rtdb-20260728T143045Z.dump",
        )
        .await
        .expect_err("missing dump must be rejected");
        assert_eq!(err.code, crate::error::ErrorCode::NotFound);
        assert_eq!(err.message, "backup file not found");
    }

    /// r2-lifecycle-02: retention counts and deletes managed dumps only.
    #[tokio::test]
    async fn retention_covers_stamped_dumps_only() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        for name in [
            "rtdb-20260727T030000Z.dump",
            "rtdb-20260728T030000Z.dump",
            "rtdb-before-upgrade.dump",
        ] {
            tokio::fs::write(dir.path().join(name), b"x").await.unwrap();
        }

        prune_old(root, 1).await.unwrap();

        let names: Vec<String> = list_backups(root)
            .await
            .unwrap()
            .into_iter()
            .map(|f| f.name)
            .collect();
        assert_eq!(
            names,
            ["rtdb-before-upgrade.dump", "rtdb-20260728T030000Z.dump"]
        );
    }

    /// r2-lifecycle-2-02: after a cutover the server runs on a
    /// `rtdb_restored_*` database, and restoring its dump must leave it alone.
    #[tokio::test]
    async fn restore_onto_the_database_in_use_changes_nothing() {
        let Some((base_url, pg)) = pg_tool_env().await else {
            return;
        };
        // A stamp no other test can produce: the target name is cluster-wide.
        let random = i64::from(uuid::Uuid::now_v7().as_u128() as u32);
        let name = format!("rtdb-{}.dump", format_timestamp_utc(random * 100));
        let live = restore_target_name(&name);
        createdb(&pg, &live).await;
        let mut dbs = TestDatabases::new(&base_url);
        dbs.track(&live);
        let live_url = url_with_db(&base_url, &live);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&live_url)
            .await
            .expect("connect live db");
        sqlx::query("CREATE TABLE kept AS SELECT 1 AS n")
            .execute(&pool)
            .await
            .expect("seed rows");
        // No session is left on it, so only the refusal can save it.
        pool.close().await;
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join(&name), b"not a dump")
            .await
            .unwrap();

        let err = restore_to_new_db(&live_url, dir.path().to_str().unwrap(), &name)
            .await
            .expect_err("restore onto the live database must be refused");

        assert_eq!(err.code, crate::error::ErrorCode::Conflict);
        assert!(err.message.contains(&live), "got: {}", err.message);
        assert!(
            err.message.contains("nothing was changed"),
            "{}",
            err.message
        );
        assert!(!err.message.contains("dropdb"), "{}", err.message);
        assert!(!err.message.contains("drop it manually"), "{}", err.message);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&live_url)
            .await
            .expect("the database still exists");
        let (rows,): (i64,) = sqlx::query_as("SELECT count(*) FROM kept")
            .fetch_one(&pool)
            .await
            .expect("its rows are intact");
        assert_eq!(rows, 1);
        pool.close().await;
    }

    /// Helper for the test: swap the dbname in a postgres:// URL.
    fn url_with_db(url: &str, db: &str) -> String {
        let mut u = url::Url::parse(url).unwrap();
        u.set_path(db);
        u.to_string()
    }
}
