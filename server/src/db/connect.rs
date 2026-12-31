//! Operator-facing text for a failed boot-time Postgres connect, and the
//! settings of a session that holds a lock.

use sqlx::PgConnection;

/// SQLSTATEs Postgres answers when the credentials in the connection URL are
/// refused: `28P01` invalid_password, `28000` invalid_authorization_specification.
const AUTH_FAILURE_SQLSTATES: [&str; 2] = ["28P01", "28000"];

/// True when Postgres refused the credentials in the connection URL.
pub fn is_auth_failure(err: &sqlx::Error) -> bool {
    matches!(
        err,
        sqlx::Error::Database(db)
            if db.code().is_some_and(|code| AUTH_FAILURE_SQLSTATES.contains(&code.as_ref()))
    )
}

/// The line printed when the boot connect to Postgres fails. A rejected
/// password is the common operator mistake, and sqlx's own text for it carries
/// protocol internals (`... at line N`), so it is replaced by a message naming
/// the variable to fix. The message never echoes the URL, which embeds the
/// password. Any other failure keeps sqlx's text, which is the only clue to a
/// refused socket or an unknown host.
pub fn connect_failure_message(err: &sqlx::Error) -> String {
    if is_auth_failure(err) {
        "failed to connect to the database: Postgres rejected the username or password in \
         RTDB_DATABASE_URL. Check the credentials in RTDB_DATABASE_URL against the Postgres \
         role's password"
            .to_string()
    } else {
        format!("failed to connect to database: {err}")
    }
}

/// Settings that make Postgres give up on a session whose peer vanished after
/// about 25 s, not the kernel default of about two hours. A process that is only
/// stopped still has a kernel that answers, so it keeps its session.
const DEAD_PEER_SETTINGS: [&str; 4] = [
    "SET tcp_keepalives_idle = 10",
    "SET tcp_keepalives_interval = 5",
    "SET tcp_keepalives_count = 3",
    "SET tcp_user_timeout = '25s'",
];

/// Applies [`DEAD_PEER_SETTINGS`] to a dedicated session that holds an advisory
/// lock, so the lock is freed soon after its holder's host is lost. A failed
/// `SET` is logged and the session is used as it is.
pub(crate) async fn bound_dead_peer(conn: &mut PgConnection) {
    for sql in DEAD_PEER_SETTINGS {
        if let Err(err) = sqlx::query(sql).execute(&mut *conn).await {
            tracing::warn!(error = %err, sql, "could not bound a lock session's dead peer");
        }
    }
}

/// The four dead-peer settings of `conn`'s session, and what a bounded one
/// reports. Test support for every holder of a dedicated lock session.
#[cfg(test)]
pub(crate) async fn dead_peer_settings(conn: &mut PgConnection) -> [String; 4] {
    let mut out: [String; 4] = Default::default();
    for (value, sql) in out.iter_mut().zip([
        "SHOW tcp_keepalives_idle",
        "SHOW tcp_keepalives_interval",
        "SHOW tcp_keepalives_count",
        "SHOW tcp_user_timeout",
    ]) {
        *value = sqlx::query_scalar(sql)
            .fetch_one(&mut *conn)
            .await
            .expect("show setting");
    }
    out
}

#[cfg(test)]
pub(crate) const BOUNDED_DEAD_PEER_SETTINGS: [&str; 4] = ["10", "5", "3", "25000"];

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct SqlStateError(&'static str);

    impl std::fmt::Display for SqlStateError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(
                f,
                "password authentication failed for user \"rtdb\" at line 1234 ({})",
                self.0
            )
        }
    }

    impl std::error::Error for SqlStateError {}

    impl sqlx::error::DatabaseError for SqlStateError {
        fn message(&self) -> &str {
            "password authentication failed for user \"rtdb\""
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(self.0))
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn db_error(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(SqlStateError(code)))
    }

    #[test]
    fn password_mismatch_names_the_variable_and_hides_sqlx_text() {
        for code in AUTH_FAILURE_SQLSTATES {
            let msg = connect_failure_message(&db_error(code));
            assert!(msg.contains("RTDB_DATABASE_URL"), "{msg}");
            assert!(!msg.contains("at line"), "{msg}");
            assert!(!msg.contains("sqlx"), "{msg}");
            assert!(!msg.contains("Database("), "{msg}");
        }
    }

    #[test]
    fn other_connect_failures_keep_the_underlying_text() {
        let msg = connect_failure_message(&sqlx::Error::PoolTimedOut);
        assert!(msg.starts_with("failed to connect to database: "), "{msg}");
        let msg = connect_failure_message(&db_error("3D000"));
        assert!(msg.contains("at line 1234"), "{msg}");
    }
}
