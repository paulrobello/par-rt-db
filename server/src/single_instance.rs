//! Single-instance boot guard (RT-073): with `RTDB_MULTI_INSTANCE` off, every
//! server process is its own writer for every database, so a second process on
//! the same Postgres silently splits the committer, the op-feed and the
//! realtime pushes. The guard takes one session-level advisory lock on a
//! dedicated connection for the process lifetime; a second process fails boot
//! instead of serving.
//!
//! The lock key is the first 8 bytes of the SHA-256 of
//! `rtdb-single-instance \0 <database name> \0 <RTDB_PUBLIC_URL without a
//! trailing slash>`. The namespace prefix keeps it apart from the per-database
//! ownership and quiesce keys, and no secret feeds it because advisory-lock
//! keys are visible in `pg_locks`. Two processes of one deployment share the
//! key; two deployments on one Postgres differ by database name or public URL.

use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection};
use std::str::FromStr;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// How often [`supervise`] probes the lock connection.
pub const LIVENESS_INTERVAL: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// Tries at re-taking a lock whose backend just died: Postgres releases an
/// advisory lock while the dying backend tears down, so a failed first try is
/// not yet proof that another process holds it.
const REACQUIRE_ATTEMPTS: u32 = 4;
const REACQUIRE_GAP: Duration = Duration::from_millis(500);

/// Parses `database_url` into connect options.
pub fn parse_options(database_url: &str) -> Result<PgConnectOptions, sqlx::Error> {
    PgConnectOptions::from_str(database_url)
}

/// The advisory-lock key for the deployment identified by the connection's
/// database name and `public_url`.
pub fn lock_key(options: &PgConnectOptions, public_url: &str) -> i64 {
    let database = options
        .get_database()
        .unwrap_or_else(|| options.get_username());
    let identity = format!(
        "rtdb-single-instance\0{database}\0{}",
        public_url.trim_end_matches('/')
    );
    let hex = crate::db::sha256_hex(&identity);
    u64::from_str_radix(&hex[..16], 16).unwrap_or(0) as i64
}

/// What a liveness probe found.
#[derive(Debug, PartialEq, Eq)]
pub enum Liveness {
    /// The lock connection still holds the lock.
    Held,
    /// The lock was lost and this process took it back on a fresh connection.
    Reacquired,
    /// The lock was lost and another process holds it now: the caller must
    /// stop serving.
    Conflict,
    /// Postgres could not be reached to re-check; the next probe retries.
    Unreachable,
}

/// The held lock plus what is needed to take it again.
pub struct SingleInstanceGuard {
    options: PgConnectOptions,
    key: i64,
    conn: Option<PgConnection>,
    pid: i32,
}

impl SingleInstanceGuard {
    /// Takes the lock on a fresh dedicated connection. `Ok(None)` means another
    /// process holds it.
    pub async fn acquire(
        options: &PgConnectOptions,
        key: i64,
    ) -> Result<Option<Self>, sqlx::Error> {
        let options = options
            .clone()
            .application_name("rtdb-single-instance-guard");
        Ok(try_lock(&options, key).await?.map(|(conn, pid)| Self {
            options,
            key,
            conn: Some(conn),
            pid,
        }))
    }

    /// The Postgres backend pid holding the lock.
    pub fn backend_pid(&self) -> i32 {
        self.pid
    }

    /// Closes the lock connection, releasing the lock.
    pub async fn release(mut self) {
        self.close_conn().await;
    }

    /// Confirms this backend still holds the lock; on loss re-acquires on a
    /// fresh connection or reports that another process holds it now.
    pub async fn check(&mut self) -> Liveness {
        if self.holds_lock().await {
            return Liveness::Held;
        }
        // Close the old connection first so a half-dead backend cannot keep
        // the lock and make the re-acquire look like a conflict.
        self.close_conn().await;
        for attempt in 0..REACQUIRE_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(REACQUIRE_GAP).await;
            }
            match try_lock(&self.options, self.key).await {
                Ok(Some((conn, pid))) => {
                    self.conn = Some(conn);
                    self.pid = pid;
                    return Liveness::Reacquired;
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "single-instance guard: re-acquire could not reach Postgres");
                    return Liveness::Unreachable;
                }
            }
        }
        Liveness::Conflict
    }

    async fn holds_lock(&mut self) -> bool {
        let key = self.key;
        let Some(conn) = self.conn.as_mut() else {
            return false;
        };
        sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM pg_locks
                WHERE locktype = 'advisory'
                  AND pid = pg_backend_pid()
                  AND granted
                  AND ((classid::bigint << 32) | objid::bigint) = $1
            )",
        )
        .bind(key)
        .fetch_one(conn)
        .await
        .unwrap_or(false)
    }

    async fn close_conn(&mut self) {
        if let Some(conn) = self.conn.take() {
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, conn.close()).await;
        }
    }
}

async fn try_lock(
    options: &PgConnectOptions,
    key: i64,
) -> Result<Option<(PgConnection, i32)>, sqlx::Error> {
    let mut conn = tokio::time::timeout(CONNECT_TIMEOUT, PgConnection::connect_with(options))
        .await
        .map_err(|_| sqlx::Error::PoolTimedOut)??;
    crate::db::bound_dead_peer(&mut conn).await;
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(key)
        .fetch_one(&mut conn)
        .await?;
    if !acquired {
        return Ok(None);
    }
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await?;
    Ok(Some((conn, pid)))
}

/// Probes the lock every `interval` until `shutdown` fires. On a conflict it
/// cancels `lost` and returns, so the caller starts its graceful shutdown with
/// a non-zero exit instead of serving unlocked.
pub async fn supervise(
    mut guard: SingleInstanceGuard,
    interval: Duration,
    shutdown: CancellationToken,
    lost: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.tick().await;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => {
                guard.release().await;
                return;
            }
            _ = ticker.tick() => {}
        }
        match guard.check().await {
            Liveness::Held => {}
            Liveness::Reacquired => tracing::warn!(
                "single-instance guard: the lock connection was lost and the lock was re-acquired"
            ),
            Liveness::Unreachable => {}
            Liveness::Conflict => {
                tracing::error!(
                    "single-instance guard: the lock connection was lost and another server \
                     process now holds this deployment's lock; running two servers on one \
                     Postgres without RTDB_MULTI_INSTANCE=true splits writes and realtime \
                     pushes, so this process is shutting down"
                );
                lost.cancel();
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_url() -> String {
        std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into())
    }

    fn options() -> PgConnectOptions {
        parse_options(&test_url()).unwrap()
    }

    #[tokio::test]
    async fn the_guard_session_bounds_a_vanished_peer() {
        let (mut conn, _) = try_lock(&options(), unique_key()).await.unwrap().unwrap();
        assert_eq!(
            crate::db::dead_peer_settings(&mut conn).await,
            crate::db::BOUNDED_DEAD_PEER_SETTINGS
        );
    }

    fn unique_key() -> i64 {
        lock_key(
            &options(),
            &format!("http://single-instance-{}", uuid::Uuid::now_v7().simple()),
        )
    }

    async fn terminate(pid: i32) {
        let mut conn = PgConnection::connect_with(&options()).await.unwrap();
        let ok: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(pid)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert!(ok, "pg_terminate_backend should signal the guard's backend");
    }

    #[test]
    fn key_is_stable_per_deployment_and_differs_across_deployments() {
        let a = parse_options("postgres://u:p@h:5432/dbone").unwrap();
        let other_db = parse_options("postgres://u:p@h:5432/dbtwo").unwrap();
        let url = "https://rtdb.example.com";
        assert_eq!(lock_key(&a, url), lock_key(&a, url));
        assert_eq!(lock_key(&a, url), lock_key(&a, "https://rtdb.example.com/"));
        assert_ne!(lock_key(&a, url), lock_key(&other_db, url));
        assert_ne!(lock_key(&a, url), lock_key(&a, "https://other.example.com"));
    }

    #[test]
    fn key_ignores_credentials_and_host() {
        let a = parse_options("postgres://u:secret@h1:5432/dbone").unwrap();
        let b = parse_options("postgres://v:other@h2:6432/dbone").unwrap();
        let url = "https://rtdb.example.com";
        assert_eq!(lock_key(&a, url), lock_key(&b, url));
    }

    #[tokio::test]
    async fn second_guard_is_refused_until_the_first_releases() {
        let key = unique_key();
        let first = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("first guard takes the lock");
        assert!(
            SingleInstanceGuard::acquire(&options(), key)
                .await
                .unwrap()
                .is_none(),
            "a second guard on another connection must be refused"
        );
        first.release().await;
        let second = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("the lock is free once the first guard is released");
        second.release().await;
    }

    #[tokio::test]
    async fn guard_reacquires_after_its_backend_is_killed() {
        let key = unique_key();
        let mut guard = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("guard takes the lock");
        assert_eq!(guard.check().await, Liveness::Held);
        let old_pid = guard.backend_pid();
        terminate(old_pid).await;
        let mut outcome = guard.check().await;
        for _ in 0..20 {
            if outcome != Liveness::Held {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            outcome = guard.check().await;
        }
        assert_eq!(outcome, Liveness::Reacquired);
        assert_ne!(guard.backend_pid(), old_pid);
        assert_eq!(guard.check().await, Liveness::Held);
        guard.release().await;
    }

    #[tokio::test]
    async fn guard_reports_conflict_when_another_guard_took_the_lock() {
        let key = unique_key();
        let mut guard = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("guard takes the lock");
        terminate(guard.backend_pid()).await;
        let mut usurper = None;
        for _ in 0..50 {
            usurper = SingleInstanceGuard::acquire(&options(), key).await.unwrap();
            if usurper.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let usurper = usurper.expect("the killed guard's lock is released");
        assert_eq!(guard.check().await, Liveness::Conflict);
        usurper.release().await;
    }

    #[tokio::test]
    async fn supervise_cancels_lost_on_conflict_and_releases_on_shutdown() {
        let key = unique_key();
        let guard = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("guard takes the lock");
        let pid = guard.backend_pid();
        let (shutdown, lost) = (CancellationToken::new(), CancellationToken::new());
        let task = tokio::spawn(supervise(
            guard,
            Duration::from_millis(100),
            shutdown.clone(),
            lost.clone(),
        ));
        terminate(pid).await;
        let usurper = loop {
            if let Some(g) = SingleInstanceGuard::acquire(&options(), key).await.unwrap() {
                break g;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        tokio::time::timeout(Duration::from_secs(10), lost.cancelled())
            .await
            .expect("supervise reports the conflict");
        task.await.unwrap();
        usurper.release().await;

        let guard = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("the lock is free again");
        let (shutdown2, lost2) = (CancellationToken::new(), CancellationToken::new());
        let task = tokio::spawn(supervise(
            guard,
            Duration::from_millis(100),
            shutdown2.clone(),
            lost2.clone(),
        ));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!lost2.is_cancelled());
        shutdown2.cancel();
        task.await.unwrap();
        drop(shutdown);
        let again = SingleInstanceGuard::acquire(&options(), key)
            .await
            .unwrap()
            .expect("shutdown released the lock");
        again.release().await;
    }
}
