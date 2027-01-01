//! Schema-DDL admission gate: bounds how many schema-DDL passes (push, migrate,
//! restore) may hold pool connections at once, and serializes them against
//! `pg_dump` backups.
//!
//! 2026-11-05 incident: tenant schema pushes re-issuing `ADD COLUMN IF NOT
//! EXISTS` queued ~15s each (one 125s) behind a 03:00Z physical backup's
//! ACCESS SHARE locks. Every queued ALTER held a sqlx pool connection, the
//! shared query pool exhausted (2,153 acquire timeouts), and ordinary API
//! queries 500'd fleet-wide for ~9 minutes while Postgres itself stayed
//! healthy. Three bounds close that failure mode:
//!
//! 1. **Concurrency cap** — at most [`MAX_CONCURRENT_SCHEMA_DDL`] DDL passes
//!    execute at once server-wide, so lock waits can hold only that many pool
//!    connections no matter how many databases are mid-migration. Late
//!    pushers wait at most `DDL_PERMIT_WAIT` for a slot and then get a
//!    retryable 409 instead of piling on.
//! 2. **Backup gate** — a backup (cron or manual) sets `backup_in_flight`
//!    BEFORE draining the permits, so new DDL defers with a clear retryable
//!    409 while in-flight DDL finishes first. Either direction of the
//!    collision is closed: DDL never queues behind a running dump's table
//!    locks, and the dump never starts on top of a half-applied migration.
//!    A no-op schema push (tables map already matches — see
//!    `ddl::push_schema_gated`) skips this gate entirely, so unchanged
//!    re-pushes keep succeeding during a backup.
//! 3. **`lock_timeout`** — gated DDL transactions pin
//!    [`DDL_LOCK_TIMEOUT`] via `SET LOCAL`, so even the passes that do run
//!    cannot hold a permit + connection indefinitely behind a stuck lock.
//!
//! The permits and the flag are per-process (`AppState::runtime`). Under
//! `RTDB_MULTI_INSTANCE` the dump and the DDL may run on different replicas, so
//! the gate also uses two advisory keys of the Postgres database:
//!
//! - **backup window** (`BACKUP_LOCK_KEY`): a dump holds it SHARED, on a
//!   connection of its own, until it ends. Dumps do not exclude each other.
//! - **DDL window** (`DDL_LOCK_KEY`): every gated DDL transaction try-locks it
//!   SHARED, then answers 409 if the backup key is held
//!   ([`SchemaGate::fence_ddl`]). A starting dump takes it exclusively and
//!   releases it at once, which waits out the DDL open on every replica.
//!
//! A lost connection releases the locks, so nothing needs cleanup at boot.
//! Single-instance mode takes neither key and opens no connection.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{Connection, PgPool};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::RtDbError;

/// Server-wide cap on concurrently-executing schema-DDL passes. 2 keeps a
/// multi-database deploy moving (two passes in flight) while guaranteeing that
/// lock waits can pin at most 2 of the pool's connections during a collision.
pub const MAX_CONCURRENT_SCHEMA_DDL: usize = 2;

/// How long a schema change waits for a DDL slot before failing with a
/// retryable 409. Generous against a slow-but-legit pass; short enough that a
/// stuck pair surfaces an error rather than queueing committer turns forever.
const DDL_PERMIT_WAIT: Duration = Duration::from_secs(30);

/// How long a starting backup waits for in-flight DDL passes to drain before
/// proceeding anyway. If DDL is still stuck after this, skipping the backup is
/// worse than running it: the concurrency cap (not the gate) is what bounds
/// pool damage, so the dump proceeds with an error log.
const BACKUP_DRAIN_WAIT: Duration = Duration::from_secs(15 * 60);

/// `lock_timeout` pinned inside gated DDL transactions (`SET LOCAL`, so it is
/// transaction-scoped and pool-safe). Bounds how long one pass may wait on a
/// table lock — the incident's 125s ALTER wait — after which the client gets
/// a retryable `409 CONFLICT` and retries instead of the server holding the
/// connection.
pub const DDL_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// Advisory key a running dump holds SHARED (multi-instance only).
const BACKUP_LOCK_KEY: i64 = 727_003;

/// Advisory key every gated DDL transaction holds SHARED (multi-instance only).
const DDL_LOCK_KEY: i64 = 727_004;

const BACKUP_IN_FLIGHT: &str =
    "schema change deferred: a backup is in flight; retry after it completes";

fn deferred_for_backup() -> RtDbError {
    tracing::warn!("{BACKUP_IN_FLIGHT}");
    RtDbError::conflict(BACKUP_IN_FLIGHT)
}

/// `SET LOCAL lock_timeout` statement for a gated DDL transaction. The value
/// is the compile-time constant above — never client input. The explicit `s`
/// suffix matters: a bare number is milliseconds in Postgres time GUCs.
pub fn set_local_lock_timeout_sql() -> String {
    format!("SET LOCAL lock_timeout = '{}s'", DDL_LOCK_TIMEOUT.as_secs())
}

pub struct SchemaGate {
    permits: Arc<Semaphore>,
    backup_in_flight: AtomicBool,
    /// How to reach the database shared with the other replicas; `None` in
    /// single-instance mode.
    replicas: Option<Arc<PgConnectOptions>>,
}

impl Default for SchemaGate {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaGate {
    pub fn new() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(MAX_CONCURRENT_SCHEMA_DDL)),
            backup_in_flight: AtomicBool::new(false),
            replicas: None,
        }
    }

    /// The multi-instance gate: dumps and DDL also exclude each other across
    /// the replicas sharing `pool`'s database.
    pub fn for_replicas(pool: &PgPool) -> Self {
        Self {
            replicas: Some(pool.connect_options()),
            ..Self::new()
        }
    }

    /// Admits one DDL transaction against the dumps of every replica; call it
    /// first in the transaction. A no-op in single-instance mode. Neither step
    /// waits, so it takes part in no lock cycle.
    pub async fn fence_ddl(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ) -> Result<(), RtDbError> {
        if self.replicas.is_none() {
            return Ok(());
        }
        let admitted: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared($1)")
            .bind(DDL_LOCK_KEY)
            .fetch_one(&mut **tx)
            .await?;
        if !admitted {
            return Err(deferred_for_backup());
        }
        // A bigint key shows in pg_locks as classid (high half) and objid.
        let dumping: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database \
             WHERE d.datname = current_database() AND l.locktype = 'advisory' AND l.granted \
             AND l.classid = 0 AND l.objid::bigint = $1 AND l.objsubid = 1)",
        )
        .bind(BACKUP_LOCK_KEY)
        .fetch_one(&mut **tx)
        .await?;
        if dumping {
            return Err(deferred_for_backup());
        }
        Ok(())
    }

    /// Schema-DDL passes currently holding a slot (0..=MAX). Test and
    /// observability seam.
    pub fn ddl_in_flight(&self) -> usize {
        MAX_CONCURRENT_SCHEMA_DDL.saturating_sub(self.permits.available_permits())
    }

    /// Whether a backup currently holds the gate (new DDL defers).
    pub fn backup_active(&self) -> bool {
        self.backup_in_flight.load(Ordering::Acquire)
    }

    /// Admits one schema-DDL pass. Fails fast with a retryable 409 while a
    /// backup holds the gate; otherwise waits up to `DDL_PERMIT_WAIT` for a
    /// slot. The flag check before the acquire is race-safe: a backup that
    /// sets the flag after this check is still draining permits, so this
    /// pass's acquire blocks until the backup completes — it runs after the
    /// dump, never during it. (Sole exception: a backup whose drain timed out
    /// is running without holding the permits; the cap still bounds that
    /// pass to one of 2 connections — see `BACKUP_DRAIN_WAIT`.)
    pub async fn begin_ddl(&self) -> Result<tokio::sync::SemaphorePermit<'_>, RtDbError> {
        if self.backup_in_flight.load(Ordering::Acquire) {
            return Err(deferred_for_backup());
        }
        let permit = tokio::time::timeout(DDL_PERMIT_WAIT, self.permits.acquire())
            .await
            .map_err(|_| {
                tracing::warn!(
                    in_flight = self.ddl_in_flight(),
                    "schema change admitted too slow: DDL slots busy; retry"
                );
                RtDbError::conflict(
                    "schema operations are busy (concurrent schema changes in flight); retry",
                )
            })?
            .map_err(|_| RtDbError::internal("schema DDL semaphore closed"))?;
        Ok(permit)
    }

    /// Marks the backup in flight, then drains every DDL slot so the dump does
    /// not start on top of a half-applied migration. New DDL defers (409) from
    /// the flag onward; the returned hold keeps the slots until dropped. If
    /// draining exceeds `BACKUP_DRAIN_WAIT` the backup proceeds anyway —
    /// see the constant's doc.
    pub async fn begin_backup(self: &Arc<Self>) -> BackupHold {
        self.backup_in_flight.store(true, Ordering::Release);
        tracing::info!("backup window open: schema DDL deferred until it completes");
        let drained = tokio::time::timeout(
            BACKUP_DRAIN_WAIT,
            Arc::clone(&self.permits).acquire_many_owned(MAX_CONCURRENT_SCHEMA_DDL as u32),
        )
        .await;
        let permits = match drained {
            Ok(Ok(permits)) => Some(permits),
            // The semaphore is never closed; map defensively anyway.
            Ok(Err(_)) => None,
            Err(_) => {
                tracing::error!(
                    "backup drain timed out after {}s with DDL still in flight; \
                     proceeding — DDL concurrency stays capped, so pool damage is bounded",
                    BACKUP_DRAIN_WAIT.as_secs()
                );
                None
            }
        };
        BackupHold {
            gate: Arc::clone(self),
            _permits: permits,
            _window: self.open_replica_window().await,
        }
    }

    /// Takes the backup key for the length of a dump, then waits out the DDL
    /// open on any replica. A failure is logged and the dump runs anyway.
    async fn open_replica_window(&self) -> Option<PgConnection> {
        let options = self.replicas.as_ref()?;
        let mut conn = match PgConnection::connect_with(options).await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::error!(error = %e, "backup window: no connection; other replicas may run DDL");
                return None;
            }
        };
        crate::db::bound_dead_peer(&mut conn).await;
        if let Err(e) = lock_replica_window(&mut conn).await {
            tracing::error!(error = %e, "backup window: cross-replica drain failed; proceeding");
        }
        Some(conn)
    }
}

async fn lock_replica_window(conn: &mut PgConnection) -> Result<(), sqlx::Error> {
    // Const-derived literal; the server ends the wait, so the connection stays
    // usable and keeps the backup key.
    let set_timeout = format!("SET lock_timeout = '{}s'", BACKUP_DRAIN_WAIT.as_secs());
    sqlx::query(sqlx::AssertSqlSafe(set_timeout))
        .execute(&mut *conn)
        .await?;
    for (sql, key) in [
        ("SELECT pg_advisory_lock_shared($1)", BACKUP_LOCK_KEY),
        ("SELECT pg_advisory_lock($1)", DDL_LOCK_KEY),
        ("SELECT pg_advisory_unlock($1)", DDL_LOCK_KEY),
    ] {
        sqlx::query(sql).bind(key).execute(&mut *conn).await?;
    }
    Ok(())
}

/// RAII hold on the backup gate: clearing the flag and releasing the drained
/// DDL slots on drop, so a panic in the backup path cannot wedge DDL off.
/// The flag clears before the permits release: once DDL is admitted again it
/// may proceed even if the dump's tail is still finishing — harmless next to
/// the alternative (spurious 409s for a backup that has stopped reading).
pub struct BackupHold {
    gate: Arc<SchemaGate>,
    _permits: Option<OwnedSemaphorePermit>,
    /// Closing it releases the backup key.
    _window: Option<PgConnection>,
}

impl Drop for BackupHold {
    fn drop(&mut self) {
        self.gate.backup_in_flight.store(false, Ordering::Release);
        tracing::info!("backup window closed: schema DDL re-admitted");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_backup_window_session_bounds_a_vanished_peer() {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let gate = SchemaGate::for_replicas(&pool);
        let mut conn = gate.open_replica_window().await.unwrap();
        assert_eq!(
            crate::db::dead_peer_settings(&mut conn).await,
            crate::db::BOUNDED_DEAD_PEER_SETTINGS
        );
    }

    #[tokio::test]
    async fn begin_ddl_admits_up_to_cap_then_waits() {
        let gate = SchemaGate::new();
        let p1 = gate.begin_ddl().await.expect("first permit");
        let p2 = gate.begin_ddl().await.expect("second permit");
        assert_eq!(gate.ddl_in_flight(), MAX_CONCURRENT_SCHEMA_DDL);
        // Third admission does not resolve while both permits are held.
        let mut third = std::pin::pin!(gate.begin_ddl());
        for _ in 0..20 {
            assert!(
                tokio::time::timeout(Duration::from_millis(5), third.as_mut())
                    .await
                    .is_err()
            );
        }
        drop(p2);
        let p3 = third
            .as_mut()
            .await
            .expect("third admitted after a release");
        assert_eq!(gate.ddl_in_flight(), MAX_CONCURRENT_SCHEMA_DDL);
        drop(p3);
        drop(p1);
        assert_eq!(gate.ddl_in_flight(), 0);
    }

    #[tokio::test]
    async fn backup_defers_new_ddl_and_drains_in_flight() {
        let gate = Arc::new(SchemaGate::new());
        let permit = gate.begin_ddl().await.expect("in-flight DDL permit");

        let gate_arc = Arc::clone(&gate);
        let mut hold = std::pin::pin!(gate_arc.begin_backup());
        // First poll sets the flag (new DDL defers from here on) and starts
        // draining; the hold cannot finish while the in-flight permit lives.
        for _ in 0..20 {
            assert!(
                tokio::time::timeout(Duration::from_millis(5), hold.as_mut())
                    .await
                    .is_err(),
                "backup hold must not finish while DDL is in flight"
            );
        }
        assert!(gate.backup_active());
        let err = gate.begin_ddl().await.expect_err("deferred during backup");
        assert!(err.to_string().contains("backup is in flight"));
        drop(permit);
        let hold = hold.await;
        assert_eq!(gate.ddl_in_flight(), MAX_CONCURRENT_SCHEMA_DDL); // backup holds all slots
        drop(hold);
        assert!(!gate.backup_active());
        let _re_admitted = gate.begin_ddl().await.expect("re-admitted after backup");
    }
}
