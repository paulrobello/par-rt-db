//! Error model — the `RtDbError` envelope and the `ErrorCode` enum. Every
//! failure surfaces to clients as `{code, message}`; `ErrorCode` maps to an HTTP
//! status via `IntoResponse`. Client-facing 500s carry a generic message — never
//! stringify a sqlx/serde error into the body (log it via `tracing`). The codes
//! and statuses here are the contract the six client SDKs mirror.

#![warn(missing_docs)]

use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// The closed set of wire error codes. Serializes as `SCREAMING_SNAKE_CASE`
/// (`NotFound` is `NOT_FOUND`), and each variant maps to one HTTP status in
/// [`RtDbError::status`]. `wire-corpus/error-codes.json` pins the code and
/// status pairs, and every client SDK mirrors the set, so adding or changing a
/// variant means updating that fixture and all six clients in the same change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    /// Missing, invalid, expired or revoked credential (HTTP 401).
    Unauthorized,
    /// Authenticated, but the principal may not perform the operation, such as
    /// a per-row `ownerField`, `collaboratorsField` or `authorize` denial
    /// (HTTP 403).
    Forbidden,
    /// The database, table, row, blob or route does not exist, or is not
    /// visible to the caller (HTTP 404).
    NotFound,
    /// A pushed schema or a written document violates the schema (HTTP 422).
    SchemaViolation,
    /// An `expectVersion`, `expectAbsent`, `expectFields` or `expectBefore`
    /// guard failed, so the transaction rolled back (HTTP 409).
    PreconditionFailed,
    /// Malformed request, DSL, cursor or parameter (HTTP 400).
    BadRequest,
    /// Server-side failure with a generic client-facing message. The cause is
    /// logged, never put in the body (HTTP 500).
    Internal,
    /// A per-token, per-database or per-IP rate limit was hit. The only code
    /// that carries `retryAfter` (HTTP 429).
    RateLimited,
    /// A `unique` index violation or another state conflict (HTTP 409).
    Conflict,
    /// A per-database quota (tables, storage bytes or subscriptions) was
    /// exceeded. Carries no `retryAfter` (HTTP 507).
    QuotaExceeded,
    /// ARC-013: a client requested a `protocolVersion` (WS `Auth` frame or
    /// the HTTP one-shot API's `X-Rtdb-Protocol` header) greater than this
    /// build's `protocol::PROTOCOL_VERSION`. Wire code `UNSUPPORTED_PROTOCOL`.
    UnsupportedProtocol,
    /// Change feed: the caller's cursor cannot be served — older than the
    /// retention window, or ahead of the log (wrong/rewound database). Wire
    /// code `CURSOR_EXPIRED`, HTTP 410: resync from `since = 0`; an empty
    /// success would be silent data loss.
    CursorExpired,
    /// Per-database read-only freeze: the database's operator has frozen it
    /// via `PATCH /admin/db/{db}/readonly`, so client-plane document writes
    /// are rejected. HTTP 409: the request is well-formed and permitted in
    /// principle — the database's current state refuses it. Wire code
    /// `READ_ONLY`.
    ReadOnly,
    /// Server unavailable: the connection pool could not hand out a connection
    /// within its acquire timeout (pool saturation, typically a backing
    /// Postgres stall), or the backing Postgres itself is unreachable —
    /// connection refused, dropped mid-request, or shutting down — or a write
    /// raced the multi-instance single-writer ownership lease (RT-041: the
    /// lease-contested answer used to be a CONFLICT, which invited no retry).
    /// HTTP 503: the request is well-formed and authorized, the server lacks
    /// capacity right now, so clients retry with backoff. A 503 on a write
    /// does not say whether it committed (the connection can drop after the
    /// commit was sent, and the lease race leaves the outcome unknown);
    /// an `idempotencyKey` makes the retry safe. The envelope carries
    /// no `retryAfter` hint: unlike a rate-limit denial there is no per-client
    /// budget to compute one from. Wire code `OVERLOADED`.
    Overloaded,
    /// The path matches a route, but not with the request's HTTP method.
    /// Raised by the router's method-not-allowed fallback so a wrong-method
    /// request gets the same envelope as every other rejection instead of
    /// axum's empty-bodied 405 (HTTP 405). HTTP-only: the WebSocket transport
    /// has no methods. Wire code `METHOD_NOT_ALLOWED`.
    MethodNotAllowed,
    /// An upload exceeded the configured size limit (`RTDB_MAX_FILE_SIZE`,
    /// clamped to `HARD_MAX_FILE_SIZE`); the message names the limit in bytes
    /// (HTTP 413). HTTP-only: it is raised by the storage upload routes. Wire
    /// code `PAYLOAD_TOO_LARGE`.
    PayloadTooLarge,
    /// An optional integration is configured OFF — today the OAuth login
    /// surface with no provider credentials (auth round 1 RT-036). HTTP 503:
    /// the request is well-formed but the server cannot serve it until an
    /// operator configures the feature; a server-state condition, not a
    /// client bug and not a server fault.
    NotConfigured,
    /// IMP-004: an idempotency key was reused with a DIFFERENT payload — the
    /// stored dedup row carries a request fingerprint that does not match
    /// this request, so replaying the cached result would answer the wrong
    /// mutation. HTTP 409: the key's commit conflicts with this payload;
    /// the fix is a NEW key (or re-checking what was sent under the old
    /// one), not a retry. The message names the key. Wire code
    /// `IDEMPOTENCY_MISMATCH`.
    IdempotencyMismatch,
}

/// Optional `Retry-After` hint, in seconds, attached to a `RateLimited` error.
/// Only set when `code == RateLimited`; absent on every other code (and absent
/// on the wire shape — `#[serde(skip_serializing_if)]` keeps existing error
/// envelopes byte-identical). Parsed back in via `#[serde(default)]` so older
/// clients/tests that produce an error envelope without this field still
/// deserialize.
#[derive(Debug, thiserror::Error, Clone, serde::Serialize, serde::Deserialize)]
#[error("{code:?}: {message}")]
pub struct RtDbError {
    /// The wire error code; fixes the HTTP status via [`RtDbError::status`].
    pub code: ErrorCode,
    /// Human-readable explanation. Generic for `INTERNAL`, never a stringified
    /// driver error.
    pub message: String,
    /// Seconds the client should wait before retrying. Set only for
    /// `RATE_LIMITED`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "retryAfter"
    )]
    pub retry_after_secs: Option<u32>,
}

const COMMITTER_GONE_MESSAGE: &str = "committer task is no longer running";
const COMMITTER_DROPPED_REPLY_MESSAGE: &str = "committer task dropped the reply";

impl RtDbError {
    /// Builds an error with `code` and `msg` and no `retryAfter`.
    pub fn new(code: ErrorCode, msg: impl Into<String>) -> Self {
        Self {
            code,
            message: msg.into(),
            retry_after_secs: None,
        }
    }

    /// Malformed request, DSL, cursor or parameter (HTTP 400).
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::BadRequest, msg)
    }

    /// A pushed schema or written document violates the schema (HTTP 422).
    pub fn schema(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::SchemaViolation, msg)
    }

    /// Missing, invalid, expired or revoked credential (HTTP 401).
    pub fn unauthorized(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unauthorized, msg)
    }

    /// Authenticated but not permitted to perform the operation (HTTP 403).
    pub fn forbidden(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, msg)
    }

    /// The database, table, row, blob or route does not exist or is not
    /// visible to the caller (HTTP 404).
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, msg)
    }

    /// A transaction guard (`expectVersion`, `expectAbsent`, `expectFields`,
    /// `expectBefore`) failed (HTTP 409).
    pub fn precondition(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::PreconditionFailed, msg)
    }

    /// Server-side failure (HTTP 500). Keep `msg` generic: log the cause with
    /// `tracing` instead of putting it in the body.
    pub fn internal(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, msg)
    }

    /// The committer task for a database was gone when a request reached it:
    /// the send met a closed channel, so the request provably never entered
    /// the queue and did not execute. Safe to retry.
    pub fn committer_gone() -> Self {
        Self::internal(COMMITTER_GONE_MESSAGE)
    }

    /// A committer task accepted a request and then dropped its reply
    /// channel. The task panicked or was torn down mid-request, so whether
    /// the request executed is unknown. NOT safe to retry blindly.
    pub fn committer_dropped_reply() -> Self {
        Self::internal(COMMITTER_DROPPED_REPLY_MESSAGE)
    }

    /// True for the error [`Self::committer_gone`] builds.
    pub fn is_committer_gone(&self) -> bool {
        self.code == ErrorCode::Internal && self.message == COMMITTER_GONE_MESSAGE
    }

    /// True for the error [`Self::committer_dropped_reply`] builds.
    pub fn is_committer_dropped_reply(&self) -> bool {
        self.code == ErrorCode::Internal && self.message == COMMITTER_DROPPED_REPLY_MESSAGE
    }

    /// Rate-limit denial. `retry_after_secs` is surfaced to the client via the
    /// HTTP `Retry-After` header (seconds) and on the wire body's `retryAfter`
    /// field — the rest of the error envelope is unchanged.
    pub fn rate_limited(retry_after_secs: u32) -> Self {
        Self {
            code: ErrorCode::RateLimited,
            message: "rate limit exceeded".to_string(),
            retry_after_secs: Some(retry_after_secs),
        }
    }

    /// A uniqueness / conflict violation (HTTP 409). Used for a Postgres
    /// `unique_violation` (SQLSTATE 23505) on a `UNIQUE` index, both at
    /// `CREATE UNIQUE INDEX` time and on a colliding write inside `execute_txn`.
    pub fn conflict(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, msg)
    }

    /// A per-database resource quota was exceeded (HTTP 507). Used for
    /// table-count, storage-byte, and concurrent-subscription caps; the message
    /// identifies which. Wire code `QUOTA_EXCEEDED`.
    pub fn quota_exceeded(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::QuotaExceeded, msg)
    }

    /// A client requested a `protocolVersion` newer than this build supports
    /// (HTTP 400). Wire code `UNSUPPORTED_PROTOCOL`.
    pub fn unsupported_protocol(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::UnsupportedProtocol, msg)
    }

    /// The database refuses writes: it is frozen read-only
    /// (`PATCH /admin/db/{db}/readonly`) or quiesced
    /// (`DELETE /admin/db/{db}/quiesce` ends that). Both states share this
    /// error, so the message names both (HTTP 409). Wire code `READ_ONLY`.
    pub fn read_only() -> Self {
        Self::new(
            ErrorCode::ReadOnly,
            "database is frozen read-only or quiesced; an operator can unfreeze it via \
             PATCH /admin/db/{db}/readonly, or end a quiesce via \
             DELETE /admin/db/{db}/quiesce",
        )
    }

    /// Server unavailable: the connection pool is saturated (backing Postgres
    /// stall or pool exhaustion) and no connection could be acquired within
    /// the pool's acquire timeout, or the backing Postgres is unreachable
    /// (HTTP 503). The message is static — pool and driver internals never
    /// leak into client-facing bodies; the underlying error is logged via
    /// tracing at the match site.
    pub fn overloaded() -> Self {
        Self::new(
            ErrorCode::Overloaded,
            "server is overloaded; retry with backoff",
        )
    }

    /// The path matches a route but not with the request's method (HTTP 405).
    pub fn method_not_allowed() -> Self {
        Self::new(ErrorCode::MethodNotAllowed, "method not allowed")
    }

    /// A request body exceeded its size limit; `msg` should name the limit
    /// (HTTP 413).
    pub fn payload_too_large(msg: impl Into<String>) -> Self {
        Self::new(ErrorCode::PayloadTooLarge, msg)
    }

    /// The HTTP status for this error's code.
    pub fn status(&self) -> StatusCode {
        match self.code {
            ErrorCode::Unauthorized => StatusCode::UNAUTHORIZED,
            ErrorCode::Forbidden => StatusCode::FORBIDDEN,
            ErrorCode::NotFound => StatusCode::NOT_FOUND,
            ErrorCode::SchemaViolation => StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::PreconditionFailed => StatusCode::CONFLICT,
            ErrorCode::BadRequest => StatusCode::BAD_REQUEST,
            ErrorCode::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::Conflict => StatusCode::CONFLICT,
            ErrorCode::QuotaExceeded => StatusCode::INSUFFICIENT_STORAGE,
            ErrorCode::UnsupportedProtocol => StatusCode::BAD_REQUEST,
            ErrorCode::CursorExpired => StatusCode::GONE,
            ErrorCode::ReadOnly => StatusCode::CONFLICT,
            ErrorCode::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            ErrorCode::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            ErrorCode::NotConfigured => StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::IdempotencyMismatch => StatusCode::CONFLICT,
        }
    }
}

/// SQLSTATEs for which the backing Postgres could not serve the request:
/// connection exceptions (class `08`) and the connection-terminating operator
/// commands — `57P01` admin_shutdown, `57P02` crash_shutdown, `57P03`
/// cannot_connect_now. Every other class-57 code (such as `57014`
/// statement_timeout) is a request outcome, not an outage.
fn is_unavailable_sqlstate(code: &str) -> bool {
    code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03")
}

/// SQLSTATE `54000` raised because a caller's value does not fit an index: a
/// btree entry or a tsvector. The routine is checked because `54000` also
/// reports a NUL in SQL text, which stays a server error.
fn is_index_size_limit(code: &str, routine: Option<&str>) -> bool {
    code == "54000"
        && matches!(
            routine,
            Some(
                "index_form_tuple_context"
                    | "_bt_check_third_page"
                    | "make_tsvector"
                    | "tsvector_concat"
            )
        )
}

impl RtDbError {
    /// The error of a btree `CREATE INDEX`. A `where` whose catalog row does
    /// not fit a page is the caller's; the same SQLSTATE and routine on any
    /// other statement is not about an index.
    pub(crate) fn from_create_index(err: sqlx::Error, index: &str) -> Self {
        let too_large = err
            .as_database_error()
            .and_then(|db| db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>())
            .is_some_and(|pg| {
                pg.code() == "54000" && pg.routine() == Some("RelationGetBufferForTuple")
            });
        if too_large {
            tracing::debug!(error = %err, "index predicate too large for the catalog");
            return Self::bad_request(format!("where of index '{index}' is too large"));
        }
        err.into()
    }
}

/// SQLSTATE raised when a bound string contains U+0000, which Postgres cannot
/// store: `22021` character_not_in_repertoire (a `text` bind) and `22P05`
/// untranslatable_character (a `jsonb` `\u0000` escape). Only client input
/// reaches here — every `String` this server binds is valid UTF-8, so no
/// other byte can trip `22021`. `54000` (`null character not permitted`) is
/// deliberately absent: it means a NUL got into the SQL *text*, i.e. a value
/// was interpolated instead of bound — a server bug that must stay a 500.
fn is_nul_sqlstate(code: &str) -> bool {
    matches!(code, "22021" | "22P05")
}

/// Fixed message for a NUL in a bound string. Static on purpose: it names the
/// caller's own input, so there is nothing to explain from the driver side.
pub(crate) const NUL_MESSAGE: &str =
    "string contains a NUL character (\\u0000), which cannot be stored";

/// True for a sqlx error that means no Postgres connection could serve the
/// request: the server is unreachable (`Io`, `Tls`), a live connection broke
/// (`Protocol`, `WorkerCrashed`), or the pool is closed.
fn is_unavailable(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(_)
        | sqlx::Error::PoolClosed
        | sqlx::Error::Tls(_)
        | sqlx::Error::WorkerCrashed
        | sqlx::Error::Protocol(_) => true,
        _ => err
            .as_database_error()
            .and_then(|db| db.code())
            .is_some_and(|code| is_unavailable_sqlstate(&code)),
    }
}

impl From<sqlx::Error> for RtDbError {
    fn from(err: sqlx::Error) -> Self {
        if let Some(db) = err.as_database_error()
            && db.code().is_some_and(|code| is_nul_sqlstate(&code))
        {
            // The caller's own string is unusable, so this is a client error,
            // not a server fault: no error-level log, nothing from the driver.
            tracing::debug!(error = %err, "NUL in a bound string");
            return Self::bad_request(NUL_MESSAGE);
        }
        if let Some(db) = err.as_database_error()
            && let Some(pg) = db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
            && is_index_size_limit(pg.code(), pg.routine())
        {
            tracing::debug!(error = %err, "value too large for its index");
            return Self::bad_request("an indexed value is too large");
        }
        if let Some(db) = err.as_database_error()
            && db.code().as_deref() == Some("23505")
        {
            let constraint = db
                .constraint()
                .map(|c| format!(" '{c}'"))
                .unwrap_or_default();
            return Self::conflict(format!("unique constraint{constraint} violated"));
        }
        // Postgres cannot carry U+0000 in text/jsonb; a value that slipped
        // past the DSL checks surfaces here as a client error instead of a
        // 500.
        if let Some(db) = err.as_database_error()
            && db.code().as_deref() == Some("22021")
        {
            return Self::bad_request(
                "value contains NUL (0x00), which Postgres text cannot store",
            );
        }
        // A finite double that overflows a float8 aggregate or a float4
        // vector column is a data-driven range failure, not a server fault
        // (RT-014 avg overflow).
        if let Some(db) = err.as_database_error()
            && db.code().as_deref() == Some("22003")
        {
            return Self::bad_request("value out of range");
        }
        // A gated DDL transaction pins `lock_timeout`: 55P03 means another
        // session held a table or advisory lock for that long (a reader, a
        // dump), which is a state to retry, not a server fault.
        if let Some(db) = err.as_database_error()
            && db.code().as_deref() == Some("55P03")
        {
            tracing::warn!(error = %err, "lock wait timed out; responding CONFLICT");
            return Self::conflict("database is busy; retry");
        }
        if matches!(err, sqlx::Error::PoolTimedOut) {
            // Fast-fail the acquire timeout as a distinct capacity code
            // instead of the generic Internal catch-all below: clients can
            // branch on it (retry with backoff) without parsing messages.
            tracing::warn!(
                error = %err,
                "pool acquire timed out; responding OVERLOADED"
            );
            return Self::overloaded();
        }
        if is_unavailable(&err) {
            // A backing-store outage is an availability condition, not a
            // server bug: same retryable code as the pool timeout above, so
            // clients retry instead of dropping writes on a 500.
            tracing::warn!(
                error = %err,
                "postgres unavailable; responding OVERLOADED"
            );
            return Self::overloaded();
        }
        tracing::error!(error = %err, "sqlx error");
        // For non-conflict errors, never leak Postgres error text
        // (relation/column names); the CONFLICT branch above intentionally
        // surfaces the constraint name as a schema identifier. The full
        // error is already logged above.
        Self::internal("internal error")
    }
}

impl IntoResponse for RtDbError {
    fn into_response(self) -> Response {
        let status = self.status();
        // `Retry-After` only on `RateLimited`; pull it out before `Json(self)`
        // moves the error so the header and body stay consistent.
        let retry_after = self.retry_after_secs;
        let mut resp = (status, Json(self)).into_response();
        if let Some(secs) = retry_after
            && let Ok(value) = HeaderValue::from_str(&secs.to_string())
        {
            resp.headers_mut().insert(header::RETRY_AFTER, value);
        }
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use serde_json::json;

    #[test]
    fn schema_error_serializes_to_wire_envelope() {
        let err = RtDbError::schema("x");
        assert_eq!(
            serde_json::to_value(&err).unwrap(),
            json!({"code": "SCHEMA_VIOLATION", "message": "x"})
        );
    }

    #[test]
    fn schema_error_round_trips() {
        let err = RtDbError::schema("x");
        let value = serde_json::to_value(&err).unwrap();
        let restored: RtDbError = serde_json::from_value(value).unwrap();
        assert_eq!(restored.code, err.code);
        assert_eq!(restored.message, err.message);
    }

    #[test]
    fn status_maps_each_code_to_expected_http_status() {
        assert_eq!(
            RtDbError::unauthorized("x").status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(RtDbError::forbidden("x").status(), StatusCode::FORBIDDEN);
        assert_eq!(RtDbError::not_found("x").status(), StatusCode::NOT_FOUND);
        assert_eq!(
            RtDbError::schema("x").status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(RtDbError::precondition("x").status(), StatusCode::CONFLICT);
        assert_eq!(
            RtDbError::bad_request("x").status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            RtDbError::internal("x").status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(RtDbError::read_only().status(), StatusCode::CONFLICT);
        assert_eq!(
            RtDbError::rate_limited(30).status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(RtDbError::conflict("x").status(), StatusCode::CONFLICT);
    }

    #[test]
    fn rate_limited_carries_retry_after_and_round_trips() {
        let err = RtDbError::rate_limited(42);
        assert_eq!(err.code, ErrorCode::RateLimited);
        assert_eq!(err.retry_after_secs, Some(42));
        // Wire shape: code + message + retryAfter (camelCase, present when set).
        let v = serde_json::to_value(&err).unwrap();
        assert_eq!(
            v,
            json!({"code": "RATE_LIMITED", "message": "rate limit exceeded", "retryAfter": 42})
        );
        // Round-trip preserves the field.
        let restored: RtDbError = serde_json::from_value(v).unwrap();
        assert_eq!(restored.code, ErrorCode::RateLimited);
        assert_eq!(restored.retry_after_secs, Some(42));
    }

    #[test]
    fn non_rate_limited_errors_omit_retry_after_on_the_wire() {
        // Existing error envelope stays byte-identical for every other code:
        // the new field is skipped when None, so this test guards a wire-shape
        // regression on all pre-existing error responses.
        let v = serde_json::to_value(RtDbError::bad_request("x")).unwrap();
        assert_eq!(v, json!({"code": "BAD_REQUEST", "message": "x"}));
    }

    // RT-035: a wrong-method request used to get axum's empty-bodied 405, the
    // one rejection that never carried the envelope.
    #[test]
    fn method_not_allowed_maps_to_http_405() {
        let err = RtDbError::method_not_allowed();
        assert_eq!(err.code, ErrorCode::MethodNotAllowed);
        assert_eq!(err.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(err.retry_after_secs, None);
        assert_eq!(
            serde_json::to_value(&err).unwrap(),
            json!({"code": "METHOD_NOT_ALLOWED", "message": "method not allowed"})
        );
    }

    // IMP-012: an upload over the limit used to answer 400 BAD_REQUEST, the
    // same code as a malformed request, so a client could not tell them apart.
    #[test]
    fn payload_too_large_maps_to_http_413() {
        let err = RtDbError::payload_too_large("upload exceeds max file size of 1024 bytes");
        assert_eq!(err.code, ErrorCode::PayloadTooLarge);
        assert_eq!(err.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            serde_json::to_value(&err).unwrap(),
            json!({"code": "PAYLOAD_TOO_LARGE", "message": "upload exceeds max file size of 1024 bytes"})
        );
    }

    // A quiesce fence and a freeze share this error, so its text must name the
    // route that lifts each one.
    #[test]
    fn read_only_message_names_both_states_and_their_routes() {
        let err = RtDbError::read_only();
        assert_eq!(err.code, ErrorCode::ReadOnly);
        for needle in [
            "frozen read-only",
            "PATCH /admin/db/{db}/readonly",
            "quiesced",
            "DELETE /admin/db/{db}/quiesce",
        ] {
            assert!(err.message.contains(needle), "{needle}: {}", err.message);
        }
    }

    #[test]
    fn only_index_size_routines_make_54000_a_client_error() {
        for routine in [
            "index_form_tuple_context",
            "_bt_check_third_page",
            "make_tsvector",
            "tsvector_concat",
        ] {
            assert!(is_index_size_limit("54000", Some(routine)), "{routine}");
            assert!(!is_index_size_limit("XX000", Some(routine)), "{routine}");
        }
        // A NUL in SQL text is also 54000 and stays a server error.
        assert!(!is_index_size_limit("54000", Some("scanner_yyerror")));
        assert!(!is_index_size_limit("54000", None));
    }

    #[test]
    fn conflict_error_maps_to_http_409() {
        assert_eq!(RtDbError::conflict("dup").status(), StatusCode::CONFLICT);
    }

    #[test]
    fn conflict_error_serializes_to_wire_envelope() {
        let err = RtDbError::conflict("unique index 'i_t_by_email' violated");
        assert_eq!(
            serde_json::to_value(&err).unwrap(),
            json!({"code": "CONFLICT", "message": "unique index 'i_t_by_email' violated"})
        );
    }

    #[test]
    fn quota_exceeded_maps_to_507() {
        let err = RtDbError::quota_exceeded("db over cap");
        assert_eq!(err.code, ErrorCode::QuotaExceeded);
        assert_eq!(err.status(), StatusCode::INSUFFICIENT_STORAGE);
        let json = serde_json::to_value(&err).unwrap();
        assert_eq!(json["code"], "QUOTA_EXCEEDED");
        assert_eq!(json["message"], "db over cap");
    }

    /// The P1-stall residual: a pool-acquire timeout is a capacity event, not
    /// a server bug — it fast-fails as OVERLOADED/503 (retry with backoff)
    /// instead of the generic Internal 500 catch-all.
    #[test]
    fn pool_timeout_maps_to_overloaded_503() {
        let err = RtDbError::from(sqlx::Error::PoolTimedOut);
        assert_eq!(err.code, ErrorCode::Overloaded);
        assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
        // Static message: pool internals never leak into client-facing bodies.
        let v = serde_json::to_value(&err).unwrap();
        assert_eq!(
            v,
            json!({"code": "OVERLOADED", "message": "server is overloaded; retry with backoff"})
        );
        assert_eq!(err.retry_after_secs, None);
    }

    /// A database error that carries only a SQLSTATE, so the
    /// `From<sqlx::Error>` classification can be exercised without inducing a
    /// live fault.
    #[derive(Debug)]
    struct SqlStateError(&'static str);

    impl std::fmt::Display for SqlStateError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "synthetic database error {}", self.0)
        }
    }

    impl std::error::Error for SqlStateError {}

    impl sqlx::error::DatabaseError for SqlStateError {
        fn message(&self) -> &str {
            "synthetic database error"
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

    fn from_sqlstate(code: &'static str) -> RtDbError {
        RtDbError::from(sqlx::Error::Database(Box::new(SqlStateError(code))))
    }

    // RT-020: a Postgres outage (server stopped, connection dropped) used to
    // land in the Internal catch-all and answer 500, which clients treat as a
    // non-retryable bug. It is an availability condition, so it answers the
    // same retryable OVERLOADED/503 as a pool-acquire timeout.
    #[test]
    fn connection_class_sqlx_errors_map_to_overloaded_503() {
        let errors = vec![
            sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "connection refused",
            )),
            sqlx::Error::PoolClosed,
            sqlx::Error::Tls("handshake failed".into()),
            sqlx::Error::WorkerCrashed,
            sqlx::Error::Protocol("unexpected message".into()),
        ];
        for err in errors {
            let mapped = RtDbError::from(err);
            assert_eq!(mapped.code, ErrorCode::Overloaded);
            assert_eq!(mapped.status(), StatusCode::SERVICE_UNAVAILABLE);
            // Static message: driver internals never reach the body.
            assert_eq!(mapped.message, "server is overloaded; retry with backoff");
            assert_eq!(mapped.retry_after_secs, None);
        }
    }

    #[test]
    fn outage_sqlstates_map_to_overloaded_503() {
        for code in [
            "08000", "08001", "08003", "08004", "08006", "08007", "08P01", "57P01", "57P02",
            "57P03",
        ] {
            let mapped = from_sqlstate(code);
            assert_eq!(mapped.code, ErrorCode::Overloaded, "sqlstate {code}");
            assert_eq!(
                mapped.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "sqlstate {code}"
            );
        }
    }

    /// Only an outage is OVERLOADED: a statement that failed on a healthy
    /// connection (division by zero, statement timeout, too many connections)
    /// is still a server-side 500 with the generic message.
    #[test]
    fn request_outcome_sqlstates_stay_internal() {
        for code in [
            "22012", "22P02", "23514", "57014", "53300", "42P01", "25P02",
        ] {
            let mapped = from_sqlstate(code);
            assert_eq!(mapped.code, ErrorCode::Internal, "sqlstate {code}");
            assert_eq!(
                mapped.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "sqlstate {code}"
            );
            assert_eq!(mapped.message, "internal error", "sqlstate {code}");
        }
        assert_eq!(from_sqlstate("23505").code, ErrorCode::Conflict);
    }

    // r4-sql-schema-01: a gated DDL transaction pins `lock_timeout`, so a
    // push blocked by another session's table lock ends in 55P03. Another
    // session is holding the table, which is a retryable state — the answer
    // the bounded quiesce waits already give — not a server fault. It used to
    // land in the catch-all as 500 INTERNAL.
    #[test]
    fn lock_timeout_sqlstate_maps_to_conflict_409() {
        let mapped = from_sqlstate("55P03");
        assert_eq!(mapped.code, ErrorCode::Conflict);
        assert_eq!(mapped.status(), StatusCode::CONFLICT);
        assert_eq!(mapped.message, "database is busy; retry");
    }

    // RT-016: a NUL in a bound string (text → 22021, jsonb → 22P05) is the
    // caller's own input. It used to answer 500 INTERNAL with an ERROR log
    // line, so any client could raise server-error alerts at will.
    #[test]
    fn nul_sqlstates_map_to_bad_request() {
        for code in ["22021", "22P05"] {
            let mapped = from_sqlstate(code);
            assert_eq!(mapped.code, ErrorCode::BadRequest, "sqlstate {code}");
            assert_eq!(mapped.status(), StatusCode::BAD_REQUEST, "sqlstate {code}");
            assert_eq!(mapped.message, NUL_MESSAGE, "sqlstate {code}");
        }
        // A NUL that reached the SQL text itself is a server bug, not input.
        assert_eq!(from_sqlstate("54000").code, ErrorCode::Internal);
    }

    /// ARC-017: `{code, httpStatus}` for every `ErrorCode` variant, regenerated
    /// from the enum. `wire_str` is an EXHAUSTIVE match (no catch-all) over
    /// `ErrorCode` — adding a variant fails this function to compile until a
    /// row is added here; `RtDbError::status` (used for the HTTP status half)
    /// is exhaustive the same way, so both halves of a new variant must be
    /// filled in before the crate builds. `ALL` is a plain array and is not
    /// itself compiler-enforced complete — the paired
    /// `error_codes_match_wire_corpus` test below is what actually catches a
    /// variant present in the enum but missing from `ALL` or from
    /// `wire-corpus/error-codes.json`.
    fn generate_error_code_table() -> Vec<(&'static str, u16)> {
        const ALL: [ErrorCode; 18] = [
            ErrorCode::Unauthorized,
            ErrorCode::Forbidden,
            ErrorCode::NotFound,
            ErrorCode::SchemaViolation,
            ErrorCode::PreconditionFailed,
            ErrorCode::BadRequest,
            ErrorCode::Internal,
            ErrorCode::RateLimited,
            ErrorCode::Conflict,
            ErrorCode::QuotaExceeded,
            ErrorCode::UnsupportedProtocol,
            ErrorCode::CursorExpired,
            ErrorCode::ReadOnly,
            ErrorCode::Overloaded,
            ErrorCode::MethodNotAllowed,
            ErrorCode::PayloadTooLarge,
            ErrorCode::NotConfigured,
            ErrorCode::IdempotencyMismatch,
        ];
        fn wire_str(code: ErrorCode) -> &'static str {
            match code {
                ErrorCode::Unauthorized => "UNAUTHORIZED",
                ErrorCode::Forbidden => "FORBIDDEN",
                ErrorCode::NotFound => "NOT_FOUND",
                ErrorCode::SchemaViolation => "SCHEMA_VIOLATION",
                ErrorCode::PreconditionFailed => "PRECONDITION_FAILED",
                ErrorCode::BadRequest => "BAD_REQUEST",
                ErrorCode::Internal => "INTERNAL",
                ErrorCode::RateLimited => "RATE_LIMITED",
                ErrorCode::Conflict => "CONFLICT",
                ErrorCode::QuotaExceeded => "QUOTA_EXCEEDED",
                ErrorCode::UnsupportedProtocol => "UNSUPPORTED_PROTOCOL",
                ErrorCode::CursorExpired => "CURSOR_EXPIRED",
                ErrorCode::ReadOnly => "READ_ONLY",
                ErrorCode::Overloaded => "OVERLOADED",
                ErrorCode::MethodNotAllowed => "METHOD_NOT_ALLOWED",
                ErrorCode::PayloadTooLarge => "PAYLOAD_TOO_LARGE",
                ErrorCode::NotConfigured => "NOT_CONFIGURED",
                ErrorCode::IdempotencyMismatch => "IDEMPOTENCY_MISMATCH",
            }
        }
        ALL.iter()
            .map(|&code| {
                let status = RtDbError::new(code, String::new()).status().as_u16();
                (wire_str(code), status)
            })
            .collect()
    }

    /// Diffs the generated `{code, httpStatus}` table against the committed
    /// `wire-corpus/error-codes.json` — the fixture all four clients also
    /// assert against. A drift here means either the enum changed without the
    /// corpus file being updated, or vice versa.
    #[test]
    fn error_codes_match_wire_corpus() {
        let generated = generate_error_code_table();
        let corpus: serde_json::Value =
            serde_json::from_str(include_str!("../../wire-corpus/error-codes.json"))
                .expect("parse wire-corpus/error-codes.json");
        let entries = corpus["codes"]
            .as_array()
            .expect("wire-corpus/error-codes.json missing 'codes' array");
        let corpus_pairs: Vec<(String, u16)> = entries
            .iter()
            .map(|e| {
                (
                    e["code"].as_str().expect("entry.code").to_string(),
                    e["httpStatus"].as_u64().expect("entry.httpStatus") as u16,
                )
            })
            .collect();
        let generated_pairs: Vec<(String, u16)> = generated
            .into_iter()
            .map(|(code, status)| (code.to_string(), status))
            .collect();
        assert_eq!(
            generated_pairs, corpus_pairs,
            "ErrorCode drifted from wire-corpus/error-codes.json — update the \
             corpus file (and every client's error-code type) after changing \
             ErrorCode"
        );
    }
}
