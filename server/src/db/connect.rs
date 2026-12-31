//! Operator-facing text for a failed boot-time Postgres connect.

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
