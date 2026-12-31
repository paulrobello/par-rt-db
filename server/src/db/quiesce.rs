//! The quiesce/admission-epoch fence: advisory-lock-ordered write admission,
//! generation-checked freeze flags, and the per-database quiesce lock
//! lifecycle used by migrations, deletes, and the committer's admission
//! preamble.

#![warn(missing_docs)]

use sqlx::{Connection, PgConnection, PgPool};

use super::bootstrap::BOOTSTRAP_LOCK_KEY;
use crate::error::RtDbError;
use crate::util::sha256_hex;

/// Freezes `name` for a maintenance operation: sets `quiesced`, bumps the
/// per-database `quiesce_generation`, and stamps the database with a freshly
/// bumped global admission epoch so writes admitted before the freeze are
/// fenced out. Serialized against bootstrap by an advisory lock. Returns the new
/// generation, or `None` when the database does not exist.
///
/// # Errors
///
/// `CONFLICT` when the database is already quiesced.
pub async fn quiesce_database(pool: &PgPool, name: &str) -> Result<Option<i64>, RtDbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(BOOTSTRAP_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let exists: Option<(bool,)> =
        sqlx::query_as("SELECT quiesced FROM rtdb_auth.databases WHERE name = $1 FOR UPDATE")
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((quiesced,)) = exists else {
        tx.rollback().await?;
        return Ok(None);
    };
    if quiesced {
        tx.rollback().await?;
        return Err(RtDbError::conflict("database is already quiesced"));
    }
    let epoch: i64 = sqlx::query_scalar(
        "UPDATE rtdb_auth.bootstrap_meta SET value = (value::bigint + 1)::text WHERE key = 'rtdb_admission_epoch' RETURNING value::bigint",
    )
    .fetch_one(&mut *tx)
    .await?;
    let generation: i64 = sqlx::query_scalar(
        "UPDATE rtdb_auth.databases SET quiesced = TRUE, quiesce_generation = quiesce_generation + 1, admission_fence_epoch = $2 WHERE name = $1 RETURNING quiesce_generation",
    )
    .bind(name)
    .bind(epoch)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(generation))
}

/// Lifts the quiesce flag, but only when `generation` is still the current
/// one, so a stale holder cannot release a newer freeze. Returns whether a row
/// was updated.
pub async fn clear_quiesce(pool: &PgPool, name: &str, generation: i64) -> Result<bool, RtDbError> {
    Ok(sqlx::query(
        "UPDATE rtdb_auth.databases SET quiesced = FALSE WHERE name = $1 AND quiesced = TRUE AND quiesce_generation = $2",
    )
    .bind(name)
    .bind(generation)
    .execute(pool)
    .await?
    .rows_affected()
        == 1)
}

/// Reads `(quiesced, quiesce_generation)` for `name`, or `None` when the
/// database is not registered.
pub async fn quiesce_state(pool: &PgPool, name: &str) -> Result<Option<(bool, i64)>, RtDbError> {
    Ok(sqlx::query_as(
        "SELECT quiesced, quiesce_generation FROM rtdb_auth.databases WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await?)
}

/// The advisory-lock key for `name`'s quiesce mutex, derived from a SHA-256 of
/// `quiesce:{name}`.
pub fn quiesce_key(name: &str) -> i64 {
    // Keep the quiesce mutex in a separate advisory-key namespace from the
    // multi-instance ownership lease. Both locks may be held by the owner
    // while a scheduler or client write takes the transactional quiesce lock.
    let hex = sha256_hex(&format!("quiesce:{name}"));
    u64::from_str_radix(&hex[..16], 16).unwrap_or(0) as i64
}

/// Takes the per-database quiesce advisory lock on a dedicated, detached
/// connection, waiting for any current holder. The caller owns the returned
/// connection and must pass it to [`release_quiesce_lock`].
pub async fn acquire_quiesce_lock(pool: &PgPool, name: &str) -> Result<PgConnection, RtDbError> {
    let mut connection = pool.acquire().await?.detach();
    super::bound_dead_peer(&mut connection).await;
    if let Err(error) = sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(quiesce_key(name))
        .execute(&mut connection)
        .await
    {
        let _ = connection.close().await;
        return Err(error.into());
    }
    Ok(connection)
}

/// Unlocks the quiesce advisory lock and closes the connection returned by
/// [`acquire_quiesce_lock`].
pub async fn release_quiesce_lock(
    mut connection: PgConnection,
    name: &str,
) -> Result<(), RtDbError> {
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(quiesce_key(name))
        .execute(&mut connection)
        .await?;
    connection.close().await?;
    Ok(())
}

/// Non-blocking counterpart to [`acquire_quiesce_lock`] for release recovery:
/// returns `None` when another live session still holds the quiesce lease, so
/// the caller reports a conflict instead of queueing behind an active owner.
pub async fn try_acquire_quiesce_lock(
    pool: &PgPool,
    name: &str,
) -> Result<Option<PgConnection>, RtDbError> {
    let mut connection = pool.acquire().await?.detach();
    super::bound_dead_peer(&mut connection).await;
    let acquired: (bool,) = sqlx::query_as("SELECT pg_try_advisory_lock($1)")
        .bind(quiesce_key(name))
        .fetch_one(&mut connection)
        .await?;
    if acquired.0 {
        Ok(Some(connection))
    } else {
        let _ = connection.close().await;
        Ok(None)
    }
}

/// [`clear_quiesce`] run on an existing connection, so the release can happen
/// on the connection that holds the quiesce lock. Returns whether a row was
/// updated.
pub async fn clear_quiesce_on_connection(
    connection: &mut PgConnection,
    name: &str,
    generation: i64,
) -> Result<bool, RtDbError> {
    Ok(sqlx::query(
        "UPDATE rtdb_auth.databases SET quiesced = FALSE WHERE name = $1 AND quiesced = TRUE AND quiesce_generation = $2",
    )
    .bind(name)
    .bind(generation)
    .execute(connection)
    .await?
    .rows_affected()
        == 1)
}

/// Whether `name` is currently quiesced at exactly `generation`. A missing
/// database is `false`.
pub async fn quiesce_matches(
    pool: &PgPool,
    name: &str,
    generation: i64,
) -> Result<bool, RtDbError> {
    Ok(sqlx::query_scalar(
        "SELECT quiesced AND quiesce_generation = $2 FROM rtdb_auth.databases WHERE name = $1",
    )
    .bind(name)
    .bind(generation)
    .fetch_optional(pool)
    .await?
    .unwrap_or(false))
}

/// Whether `name` is currently quiesced. A missing database is `false`.
pub async fn is_quiesced(pool: &PgPool, name: &str) -> Result<bool, RtDbError> {
    Ok(sqlx::query_scalar(
        "SELECT COALESCE((SELECT quiesced FROM rtdb_auth.databases WHERE name = $1), FALSE)",
    )
    .bind(name)
    .fetch_one(pool)
    .await?)
}

/// The `(quiesced, quiesce_generation)` pair used by write admission. A missing
/// database reads as `(false, 0)`.
pub async fn quiesce_admission(pool: &PgPool, name: &str) -> Result<(bool, i64), RtDbError> {
    Ok(sqlx::query_as(
        "SELECT quiesced, quiesce_generation FROM rtdb_auth.databases WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await?
    .unwrap_or((false, 0)))
}

/// The current global admission epoch.
///
/// # Errors
///
/// `INTERNAL` when the epoch row is missing from `rtdb_auth.bootstrap_meta`.
pub async fn admission_epoch(pool: &PgPool) -> Result<i64, RtDbError> {
    let epoch: Option<i64> = sqlx::query_scalar(
        "SELECT value::bigint FROM rtdb_auth.bootstrap_meta WHERE key = 'rtdb_admission_epoch'",
    )
    .fetch_optional(pool)
    .await?;
    epoch.ok_or_else(|| RtDbError::internal("admission epoch metadata is missing"))
}

/// Rejects a write whose `admission_epoch` is older than the database's
/// admission fence, which means the write was admitted before a quiesce.
///
/// # Errors
///
/// `NOT_FOUND` for an unknown database, `READ_ONLY` for a fenced-out write.
pub async fn ensure_admission_epoch(
    connection: &mut PgConnection,
    name: &str,
    admission_epoch: i64,
) -> Result<(), RtDbError> {
    let fence: Option<i64> =
        sqlx::query_scalar("SELECT admission_fence_epoch FROM rtdb_auth.databases WHERE name = $1")
            .bind(name)
            .fetch_optional(&mut *connection)
            .await?;
    let Some(fence) = fence else {
        return Err(RtDbError::not_found("unknown database"));
    };
    if admission_epoch < fence {
        return Err(RtDbError::read_only());
    }
    Ok(())
}

/// Rejects the write when the database is quiesced. An unknown database counts
/// as quiesced.
///
/// # Errors
///
/// `READ_ONLY` when the database is quiesced or missing.
pub async fn ensure_quiesce_open(
    connection: &mut PgConnection,
    name: &str,
) -> Result<(), RtDbError> {
    let quiesced: bool = sqlx::query_scalar(
        "SELECT COALESCE((SELECT quiesced FROM rtdb_auth.databases WHERE name = $1), TRUE)",
    )
    .bind(name)
    .fetch_one(&mut *connection)
    .await?;
    if quiesced {
        return Err(RtDbError::read_only());
    }
    Ok(())
}

/// Confirms the database is not quiesced and is still at `generation`, so a
/// write that began under one freeze generation cannot land under another.
///
/// # Errors
///
/// `READ_ONLY` when the database is quiesced or the generation changed.
pub async fn ensure_quiesce_generation(
    connection: &mut PgConnection,
    name: &str,
    generation: i64,
) -> Result<(), RtDbError> {
    let (quiesced, current): (bool, i64) = sqlx::query_as(
        "SELECT COALESCE((SELECT quiesced FROM rtdb_auth.databases WHERE name = $1), FALSE), COALESCE((SELECT quiesce_generation FROM rtdb_auth.databases WHERE name = $1), 0)",
    )
    .bind(name)
    .fetch_one(connection)
    .await?;
    if quiesced || current != generation {
        return Err(RtDbError::read_only());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_quiesce_lock_sessions_bound_a_vanished_peer() {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let pool = PgPool::connect(&url).await.unwrap();
        let name = format!("tkeepalive{}", uuid::Uuid::now_v7().simple());
        let mut waited = acquire_quiesce_lock(&pool, &name).await.unwrap();
        let mut tried = try_acquire_quiesce_lock(&pool, &format!("{name}b"))
            .await
            .unwrap()
            .unwrap();
        for conn in [&mut waited, &mut tried] {
            assert_eq!(
                crate::db::dead_peer_settings(conn).await,
                crate::db::BOUNDED_DEAD_PEER_SETTINGS
            );
        }
    }
}
