//! Removes abandoned anonymous users. `POST /auth/anonymous` inserts a
//! `rtdb_auth.users` row per mint, so without this the table only grows.
//! Documents and blobs a removed guest owned stay under the old owner id.

use sqlx::PgPool;

use crate::db::now_ms;
use crate::error::RtDbError;

/// How long after expiry a guest's session row, and so the guest, is still
/// kept: `POST /admin/merge-users` needs the user row.
const GUEST_RETENTION_DAYS: i64 = 30;
const DAY_MS: i64 = 86_400_000;
const BATCH: i64 = 1000;

/// One bounded pass: deletes anonymous users' sessions that expired more than
/// `GUEST_RETENTION_DAYS` ago, then anonymous users older than the session
/// TTL plus that time that have no session row. Returns the rows deleted.
pub async fn sweep_abandoned_guests(pool: &PgPool, ttl_days: i64) -> Result<u64, RtDbError> {
    let now = now_ms();
    let sessions = sqlx::query(
        "DELETE FROM rtdb_auth.sessions WHERE token_hash IN ( \
             SELECT s.token_hash FROM rtdb_auth.users u \
             JOIN rtdb_auth.sessions s ON s.user_id = u.id \
             WHERE u.anonymous AND s.expires_at < $1 LIMIT $2)",
    )
    .bind(now - GUEST_RETENTION_DAYS * DAY_MS)
    .bind(BATCH)
    .execute(pool)
    .await?;
    let users = sqlx::query(
        "DELETE FROM rtdb_auth.users WHERE id IN ( \
             SELECT u.id FROM rtdb_auth.users u \
             WHERE u.anonymous AND u.created_at < $1 \
             AND NOT EXISTS (SELECT 1 FROM rtdb_auth.sessions s WHERE s.user_id = u.id) \
             LIMIT $2)",
    )
    .bind(now - (ttl_days + GUEST_RETENTION_DAYS) * DAY_MS)
    .bind(BATCH)
    .execute(pool)
    .await?;
    Ok(sessions.rows_affected() + users.rows_affected())
}
