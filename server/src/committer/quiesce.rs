//! Per-database quiesce (admin backup/surgery fence): the barrier that drains
//! queued work, the quiesce flag plus its advisory lock, and the release
//! paths. Methods stay on `Committers`, so callers are unchanged (ARC-305).

use super::*;

impl Committers {
    /// Stop admitting new client-plane writes, then place a barrier behind all
    /// work already queued for this database. Multi-instance coordination is
    /// deliberately refused until the quiesce generation is shared across
    /// replicas; callers must not mistake a local barrier for global proof.
    pub async fn barrier(&self, db: &str) -> Result<(), RtDbError> {
        if self.multi_instance {
            return Err(RtDbError::conflict(
                "per-database quiesce requires coordinated replica support",
            ));
        }
        let (sender, _) = self.channel_for(db, false).await?;
        let (reply, reply_rx) = oneshot::channel();
        self.send_and_evict(db, sender, CommitterRequest::Quiesce { reply })
            .await?;
        reply_rx
            .await
            .map_err(|_| RtDbError::internal("quiesce barrier dropped"))?
    }

    pub async fn quiesce(&self, db: &str) -> Result<i64, RtDbError> {
        if self.multi_instance {
            return Err(RtDbError::conflict(
                "per-database quiesce requires coordinated replica support",
            ));
        }
        let mut leases = self.quiesce_leases.lock().await;
        if leases.contains_key(db) {
            return Err(RtDbError::conflict(
                "database is already quiesced by this instance",
            ));
        }
        let generation = crate::db::quiesce_database(&self.pool, db)
            .await?
            .ok_or_else(|| RtDbError::not_found("database is not registered"))?;
        if let Err(error) = self.barrier(db).await {
            self.rollback_quiesce(db, generation).await;
            return Err(error);
        }
        let lease = match crate::db::acquire_quiesce_lock(&self.pool, db).await {
            Ok(lease) => lease,
            Err(error) => {
                self.rollback_quiesce(db, generation).await;
                return Err(error);
            }
        };
        leases.insert(db.to_owned(), lease);
        Ok(generation)
    }

    /// Undo a `quiesce` that failed after it flagged the database. The caller
    /// is already returning its own error, so a failed clear is logged rather
    /// than propagated: it leaves the database quiesced until an operator
    /// calls `unquiesce` with this generation.
    async fn rollback_quiesce(&self, db: &str, generation: i64) {
        if let Err(error) = crate::db::clear_quiesce(&self.pool, db, generation).await {
            tracing::error!(
                db = %db,
                generation,
                error = %error,
                "quiesce rollback failed; database may remain quiesced"
            );
        }
    }

    pub async fn unquiesce(&self, db: &str, generation: i64) -> Result<(), RtDbError> {
        let mut leases = self.quiesce_leases.lock().await;
        // Validate and clear while still holding the lease that guards this
        // database: the locally held connection when this instance owns the
        // quiesce, otherwise a transient take of the Postgres advisory lock.
        // The recovery path serves releases after a process restart or a
        // cancelled quiesce — the owning Postgres session is gone, so the
        // lock is free; `pg_try_advisory_lock` takes it only when no other
        // owner still holds it, preserving cross-instance mutual exclusion.
        let held_locally = leases.contains_key(db);
        let mut lease = match leases.remove(db) {
            Some(lease) => lease,
            None => crate::db::try_acquire_quiesce_lock(&self.pool, db)
                .await?
                .ok_or_else(|| RtDbError::conflict("quiesce lease is held by another owner"))?,
        };
        let current: Option<(bool, i64)> = sqlx::query_as(
            "SELECT quiesced, quiesce_generation FROM rtdb_auth.databases WHERE name = $1",
        )
        .bind(db)
        .fetch_optional(&mut lease)
        .await?;
        let valid = current == Some((true, generation)) || current == Some((false, generation));
        let cleared = if !valid {
            None
        } else if current == Some((true, generation)) {
            Some(crate::db::clear_quiesce_on_connection(&mut lease, db, generation).await?)
        } else {
            Some(true)
        };
        match (cleared, held_locally) {
            (Some(true), true) => crate::db::release_quiesce_lock(lease, db).await,
            (Some(true), false) => {
                log_quiesce_lock_release_failure(db, generation, lease).await;
                Ok(())
            }
            // Validation failed or the generation moved under the clear: a
            // local lease stays recorded for its owner; a transient recovery
            // lease is handed straight back.
            (Some(false), true) | (None, true) => {
                leases.insert(db.to_owned(), lease);
                Err(RtDbError::conflict(
                    "quiesce generation is stale or database is not quiesced",
                ))
            }
            (Some(false), false) | (None, false) => {
                log_quiesce_lock_release_failure(db, generation, lease).await;
                Err(RtDbError::conflict(
                    "quiesce generation is stale or database is not quiesced",
                ))
            }
        }
    }
}

/// Hand back a transient recovery lease taken by `unquiesce`. The caller's
/// outcome does not depend on the release, so a failure is logged. The
/// connection is dropped with the failed call, which ends its Postgres session
/// and frees the advisory lock.
async fn log_quiesce_lock_release_failure(db: &str, generation: i64, lease: sqlx::PgConnection) {
    if let Err(error) = crate::db::release_quiesce_lock(lease, db).await {
        tracing::error!(
            db = %db,
            generation,
            error = %error,
            "quiesce lock release failed; the lock stays held until its connection closes"
        );
    }
}
