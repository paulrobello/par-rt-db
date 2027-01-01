//! One-shot HTTP API. Query and mutate routes route mutations through
//! `Committers::mutate` so subscriptions fire regardless of which transport
//! wrote (the WS handler in `ws` is the other transport, with one shared
//! vocabulary — see `protocol`). Also carries the storage upload/serve routes,
//! signed-URL minting, image-transform serving, the admin surface, and
//! per-machine-token / per-db rate limiting
//! (`RTDB_RATE_LIMIT_PER_TOKEN_RPM` / `RTDB_RATE_LIMIT_PER_DB_RPM`; over-limit →
//! 429 `RATE_LIMITED` + `Retry-After`).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{
    DefaultBodyLimit, Form, FromRequest, FromRequestParts, Path, Query, Request, State,
};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Json, Router};

use crate::AppState;
use crate::auth::{Principal, authorize, resolve_bearer};
use crate::error::RtDbError;

/// ARC-013: the request header carrying the client's wire protocol version.
/// Lowercase is load-bearing — `HeaderName::from_static` (used by the CORS
/// layer in `lib`) panics on any uppercase byte.
pub(crate) const PROTOCOL_HEADER: &str = "x-rtdb-protocol";

/// ARC-013: parse the optional `X-Rtdb-Protocol` request header and reject a
/// version newer than this build's `PROTOCOL_VERSION`. Absent is treated as
/// version 1 — mirrors the WS `Auth` frame's `protocolVersion` handling in
/// `ws::authenticate`. A present header must be a positive integer: silently
/// treating `4.0` or `abc` as version 1 would hand a skewed client v1
/// semantics instead of the `UNSUPPORTED_PROTOCOL` that makes skew diagnosable.
///
/// Called from `authed` for the per-db `/api/*` routes and from
/// `admin::require_admin_mw` for the `/admin/*` control plane, so a version
/// skew is diagnosable on both surfaces rather than only the data plane.
pub(crate) fn check_protocol_version(headers: &HeaderMap) -> Result<(), RtDbError> {
    let Some(raw) = headers.get(PROTOCOL_HEADER) else {
        return Ok(());
    };
    let requested = raw
        .to_str()
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| RtDbError::bad_request("X-Rtdb-Protocol must be a positive integer"))?;
    if requested > crate::protocol::PROTOCOL_VERSION {
        return Err(RtDbError::unsupported_protocol(format!(
            "requested protocol version {requested} is newer than this server's {}",
            crate::protocol::PROTOCOL_VERSION
        )));
    }
    Ok(())
}

#[cfg(test)]
mod protocol_header_tests {
    use super::*;
    use crate::error::ErrorCode;
    use axum::http::StatusCode;

    fn headers(value: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(v) = value {
            h.insert(PROTOCOL_HEADER, v.parse().expect("header value"));
        }
        h
    }

    #[test]
    fn absent_header_means_version_1() {
        assert!(check_protocol_version(&headers(None)).is_ok());
    }

    #[test]
    fn every_supported_version_is_accepted() {
        for v in 1..=crate::protocol::PROTOCOL_VERSION {
            assert!(check_protocol_version(&headers(Some(&v.to_string()))).is_ok());
        }
    }

    // IMP-007: a present header that is not a positive integer used to be
    // silently treated as version 1, so a client declaring "4.0" got v1
    // semantics instead of a diagnosable rejection.
    #[test]
    fn malformed_header_is_bad_request() {
        for v in [
            "abc",
            "-1",
            "3, 2",
            "3.0",
            "0",
            "",
            " 3",
            "v3",
            "99999999999",
        ] {
            let err = check_protocol_version(&headers(Some(v)))
                .expect_err("malformed header must be rejected");
            assert_eq!(err.code, ErrorCode::BadRequest, "header {v:?}");
            assert_eq!(err.status(), StatusCode::BAD_REQUEST, "header {v:?}");
        }
    }

    #[test]
    fn newer_version_is_unsupported_protocol() {
        let newer = (crate::protocol::PROTOCOL_VERSION + 1).to_string();
        let err = check_protocol_version(&headers(Some(&newer))).expect_err("newer is rejected");
        assert_eq!(err.code, ErrorCode::UnsupportedProtocol);
    }
}

fn explicit_bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
}

fn bearer_token(headers: &HeaderMap) -> Result<&str, RtDbError> {
    if let Some(v) = explicit_bearer(headers) {
        return Ok(v);
    }
    // SEC-001: dashboard cookie path (HttpOnly `rtdb_session`). Same-origin
    // browser requests carry it automatically; CLI/SDK/machine tokens keep using
    // the Authorization header. Only session tokens resolve via `resolve_bearer`
    // (an admin-key cookie authenticates `/admin/*`, not these per-db routes).
    crate::auth::cookie::session_cookie(headers)
        .ok_or_else(|| RtDbError::unauthorized("missing bearer token"))
}

/// The per-db auth prologue shared by the HTTP query/mutate/manage handlers:
/// extract the bearer token, resolve it to a `Principal`, and authorize it for
/// `db`. Returns the resolved principal so the caller can run per-row checks,
/// rate-limit, or branch on `is_read_only()` — those stay at the call site
/// because they vary per handler. ARC-115: collapses the 11 copy-pasted
/// `bearer_token → resolve_bearer → authorize` triplets into one place.
async fn authed(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    db: &str,
) -> Result<Principal, RtDbError> {
    check_protocol_version(headers)?;
    // SEC-007: CORS gates browser *reads*, not execution — a cross-site POST
    // still runs server-side, and the JSON body's implicit preflight does not
    // cover the preflight-free storage upload. When the ambient session
    // cookie (SEC-001) is the credential, mirror the WS upgrade check
    // (SEC-105): a present Origin must match `allowed_origins` or
    // `public_url`. Absent Origin (CLI/SDK/machine token) and explicit-bearer
    // requests are admitted — the resolve/authorize gates below still
    // validate the credential either way.
    let cookie_credential = explicit_bearer(headers).is_none()
        && crate::auth::cookie::session_cookie(headers).is_some();
    if cookie_credential
        && !crate::origin_allowed(headers, &state.runtime.hot, &state.config.public_url)
    {
        return Err(RtDbError::forbidden("origin not allowed"));
    }
    let token = bearer_token(headers)?;
    let principal = resolve_bearer(&state.pool, token).await?;
    authorize(&state.pool, &principal, db).await?;
    Ok(principal)
}

/// axum's `DefaultBodyLimit` default, which every `ApiJson` route runs under.
const JSON_BODY_LIMIT_BYTES: usize = 2 * 1024 * 1024;

/// Like `axum::Json`, but maps deserialization failures (unknown fields,
/// unknown enum tags, malformed JSON) to the `RtDbError` wire envelope with
/// `BadRequest` (400) instead of axum's default split between 400 and 422.
/// Shared with `admin.rs` so malformed admin bodies get the same envelope.
///
/// A body carrying a JSON string with `\u0000` is rejected here with the
/// field named — EXCEPT when the string sits inside a transaction step's
/// document body (`doc` / `docs` / `fields`, see [`NulSite::in_doc_body`]):
/// there the RT-012 write-path seam (`validate_doc`) answers
/// `SCHEMA_VIOLATION` naming the field, the same code the WebSocket
/// transport already answers (RT-166), and the extractor must not shadow it
/// with `BadRequest`. Postgres cannot store U+0000 in `text` or `jsonb`, so
/// a NUL that slips past both layers still fails at the database
/// (`error::NUL_MESSAGE` backstop) rather than surfacing as a 500.
pub(crate) struct ApiJson<T>(pub(crate) T);

/// The only JSON spelling of an escaped NUL; a raw 0x00 byte is a syntax
/// error in its own right.
const ESCAPED_NUL: &[u8] = b"\\u0000";

/// Where the first NUL-bearing string of a JSON body sits.
struct NulSite {
    /// Dot/bracket path from the body root, e.g. `txn.steps[0].doc.title`.
    path: String,
    /// The NUL is in an object key rather than in a string value.
    is_key: bool,
}

/// Locate the first JSON string containing U+0000 in `body`. `None` when
/// there is none or the body is not valid JSON — the ordinary parse error is
/// then the answer to give.
fn nul_site(body: &[u8]) -> Option<NulSite> {
    if !body
        .windows(ESCAPED_NUL.len())
        .any(|window| window == ESCAPED_NUL)
    {
        return None;
    }
    // The byte scan also hits an escaped backslash followed by `u0000`, which
    // is six literal characters rather than a NUL, so the hit is confirmed on
    // the parsed value.
    let value = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    find_nul(&value, String::new())
}

fn find_nul(value: &serde_json::Value, path: String) -> Option<NulSite> {
    match value {
        serde_json::Value::String(text) => text.contains('\0').then_some(NulSite {
            path,
            is_key: false,
        }),
        serde_json::Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(index, item)| find_nul(item, format!("{path}[{index}]"))),
        serde_json::Value::Object(map) => map.iter().find_map(|(key, item)| {
            if key.contains('\0') {
                return Some(NulSite {
                    path: path.clone(),
                    is_key: true,
                });
            }
            let child = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            find_nul(item, child)
        }),
        _ => None,
    }
}

impl NulSite {
    /// RT-166: true when the site sits inside a transaction step's document
    /// body — the `doc` of insert/replace, the `docs` of insertMany/upsertMany,
    /// or the `fields` of patch. Those shapes re-validate through
    /// `validate_doc` before any bind on the shared write path, which answers
    /// `SCHEMA_VIOLATION` naming the field path — what the WS transport
    /// already answers for the same write. The extractor's generic
    /// `BAD_REQUEST` would shadow that pinned code, so [`ApiJson`] skips its
    /// rejection for these sites and lets the write path answer.
    fn in_doc_body(&self) -> bool {
        let Some(rest) = self.path.strip_prefix("txn.steps[") else {
            return false;
        };
        let Some(close) = rest.find(']') else {
            return false;
        };
        let index = &rest[..close];
        if index.is_empty() || !index.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        let after_step = &rest[close + 1..];
        let Some(segment) = after_step.strip_prefix('.') else {
            return false;
        };
        let (container, tail) = match segment.find(['.', '[']) {
            Some(pos) => (&segment[..pos], &segment[pos..]),
            None => (segment, ""),
        };
        match container {
            "doc" | "fields" => true,
            "docs" => tail.is_empty() || tail.starts_with('['),
            _ => false,
        }
    }

    fn message(&self) -> String {
        // A key is never echoed: it would put the NUL itself into the body.
        let subject = if self.is_key {
            format!("an object key under \"{}\"", or_root(&self.path))
        } else {
            format!("\"{}\"", or_root(&self.path))
        };
        format!("{subject}: {}", crate::error::NUL_MESSAGE)
    }
}

fn or_root(path: &str) -> &str {
    if path.is_empty() { "body" } else { path }
}

#[cfg(test)]
mod nul_site_tests {
    use super::*;

    fn site(body: &str) -> Option<NulSite> {
        nul_site(body.as_bytes())
    }

    const TAIL: &str = "string contains a NUL character (\\u0000), which cannot be stored";

    #[test]
    fn names_the_first_nul_string_by_its_path() {
        let s = site(
            r#"{"txn":{"steps":[{"op":"insert","doc":{"title":"a","tags":["x","b\u0000"]}}]}}"#,
        )
        .expect("NUL found");
        assert_eq!(s.path, "txn.steps[0].doc.tags[1]");
        assert!(!s.is_key);
        assert_eq!(s.message(), format!("\"txn.steps[0].doc.tags[1]\": {TAIL}"));
    }

    #[test]
    fn an_object_key_is_reported_without_being_echoed() {
        let s = site(r#"{"doc":{"k\u0000":1}}"#).expect("NUL found");
        assert!(s.is_key);
        assert_eq!(s.path, "doc");
        let message = s.message();
        assert_eq!(message, format!("an object key under \"doc\": {TAIL}"));
        assert!(
            !message.contains('\0'),
            "the NUL itself must not reach the body"
        );
    }

    #[test]
    fn a_root_level_string_is_called_body() {
        let s = site(r#""a\u0000b""#).expect("NUL found");
        assert_eq!(s.path, "");
        assert_eq!(s.message(), format!("\"body\": {TAIL}"));
    }

    // RT-166: sites inside a txn step's document body (doc / docs / fields)
    // belong to the RT-012 write-path seam (SCHEMA_VIOLATION), not this
    // extractor — every other path keeps the extractor's BAD_REQUEST.
    #[test]
    fn doc_body_sites_are_left_to_the_write_path_seam() {
        for path in [
            "txn.steps[0].doc",
            "txn.steps[0].doc.title",
            "txn.steps[0].doc.tags[1]",
            "txn.steps[12].docs[3]",
            "txn.steps[12].docs[3].title",
            "txn.steps[4].fields",
            "txn.steps[4].fields.title",
        ] {
            let site = NulSite {
                path: path.to_string(),
                is_key: false,
            };
            assert!(site.in_doc_body(), "{path} must be a doc-body site");
        }
        for path in [
            "txn.steps[0].table",
            "txn.steps[0].id",
            "txn.steps[0]",
            "txn.steps[]",
            "txn.steps[a].doc.title",
            "txn.steps[0].docsOnly.title",
            "txn.steps[0].documentation.title",
            "txn",
            "adminKey",
            "",
        ] {
            let site = NulSite {
                path: path.to_string(),
                is_key: true,
            };
            assert!(!site.in_doc_body(), "{path} must NOT be a doc-body site");
        }
    }

    #[test]
    fn clean_and_malformed_bodies_report_nothing() {
        assert!(site(r#"{"a":"b"}"#).is_none());
        // An escaped backslash followed by `u0000`: six literal characters.
        assert!(site(r#"{"a":"\\u0000"}"#).is_none());
        // Truncated JSON and a raw 0x00 byte are syntax errors for `Json`.
        assert!(site(r#"{"a":"b\u0000"#).is_none());
        assert!(site("{\"a\":\"b\0\"}").is_none());
        assert!(site("").is_none());
    }
}

/// Like `axum::extract::Query`, but a query string that does not deserialize
/// answers the `RtDbError` envelope with `BadRequest` (400) instead of axum's
/// plain-text rejection. Every `/api`, `/admin` and `/auth` route that reads
/// query parameters uses it.
pub(crate) struct ApiQuery<T>(pub(crate) T);

impl<T, S> FromRequestParts<S> for ApiQuery<T>
where
    T: serde::de::DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = RtDbError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(RtDbError::bad_request(rejection.to_string())),
        }
    }
}

/// Like `axum::extract::Path`, but a segment that does not deserialize — a
/// non-numeric `{version}`, or bytes that are not valid UTF-8 — answers the
/// `BadRequest` envelope instead of axum's plain-text "Invalid URL" rejection.
pub(crate) struct ApiPath<T>(pub(crate) T);

impl<T, S> FromRequestParts<S> for ApiPath<T>
where
    T: serde::de::DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = RtDbError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(rejection) => Err(RtDbError::bad_request(rejection.body_text())),
        }
    }
}

/// Like `axum::extract::Form`, for the provider callback that posts a
/// URL-encoded body: a missing form content type or a failed parse is the
/// same `BadRequest` envelope rather than axum's plain-text 415/400.
pub(crate) struct ApiForm<T>(pub(crate) T);

impl<T, S> FromRequest<S> for ApiForm<T>
where
    T: serde::de::DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = RtDbError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Form::<T>::from_request(req, state).await {
            Ok(Form(value)) => Ok(Self(value)),
            Err(rejection) => Err(RtDbError::bad_request(rejection.to_string())),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct AdmissionEpoch(pub(crate) i64);

#[cfg(any(test, feature = "test-support"))]
type AdmissionProbe = std::sync::Arc<
    dyn Fn(&Request, i64) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

#[cfg(any(test, feature = "test-support"))]
static ADMISSION_PROBE: std::sync::OnceLock<std::sync::Mutex<Option<AdmissionProbe>>> =
    std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-support"))]
static ADMISSION_PROBE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[cfg(any(test, feature = "test-support"))]
pub struct AdmissionProbeGuard {
    id: u64,
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for AdmissionProbeGuard {
    fn drop(&mut self) {
        if let Some(slot) = ADMISSION_PROBE.get() {
            let mut slot = slot.lock().unwrap_or_else(|error| error.into_inner());
            if self.id == ADMISSION_PROBE_ID.load(std::sync::atomic::Ordering::Relaxed) {
                *slot = None;
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn install_admission_probe(probe: AdmissionProbe) -> AdmissionProbeGuard {
    let id = ADMISSION_PROBE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let slot = ADMISSION_PROBE.get_or_init(|| std::sync::Mutex::new(None));
    *slot.lock().unwrap_or_else(|error| error.into_inner()) = Some(probe);
    ADMISSION_PROBE_ID.store(id, std::sync::atomic::Ordering::Relaxed);
    AdmissionProbeGuard { id }
}

/// The envelope for a body the `Bytes` extractor refused. axum's own answer
/// is plain text, which no route may send.
fn body_buffer_rejection(rejection: axum::extract::rejection::BytesRejection) -> RtDbError {
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        RtDbError::payload_too_large(format!(
            "request body exceeds the {JSON_BODY_LIMIT_BYTES}-byte limit"
        ))
    } else {
        RtDbError::bad_request("Failed to buffer the request body")
    }
}

/// A raw request body, for a route that parses it itself. Over the body limit
/// it is refused in the envelope, naming the limit a route carries by default;
/// `Bytes` would answer axum's plain text.
pub(crate) struct RawBody(pub Bytes);

impl<S: Send + Sync> FromRequest<S> for RawBody {
    type Rejection = RtDbError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        Bytes::from_request(request, state)
            .await
            .map(Self)
            .map_err(body_buffer_rejection)
    }
}

impl<T, S> FromRequest<S> for ApiJson<T>
where
    T: serde::de::DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = RtDbError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        // The `Bytes` extractor applies the route's body limit; buffering the
        // body any other way here would read past it.
        let (parts, body) = req.into_parts();
        let bytes = Bytes::from_request(Request::from_parts(parts.clone(), body), state)
            .await
            .map_err(body_buffer_rejection)?;
        if let Some(site) = nul_site(&bytes)
            && !site.in_doc_body()
        {
            return Err(RtDbError::bad_request(site.message()));
        }
        // `Json` keeps every other decision (content type, parse, unknown
        // fields). Its message is kept too, because it names the offending
        // field, except when the body is not JSON, where it is parser text.
        let req = Request::from_parts(parts, axum::body::Body::from(bytes.clone()));
        let rejection = match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => return Ok(Self(value)),
            Err(rejection) => rejection,
        };
        let malformed = match &rejection {
            JsonRejection::JsonSyntaxError(_) => true,
            // A field error can surface before the parser reaches the broken part.
            JsonRejection::JsonDataError(_) => {
                serde_json::from_slice::<serde::de::IgnoredAny>(&bytes).is_err()
            }
            _ => false,
        };
        if malformed {
            tracing::debug!(error = %rejection, "request body is not valid JSON");
            return Err(RtDbError::bad_request("invalid JSON body"));
        }
        Err(RtDbError::bad_request(rejection.to_string()))
    }
}

/// HTTP one-shot routes, authorized via `Authorization: Bearer <token>`
/// (machine token or user session) resolved and checked per-request. Every
/// answer buffered in memory is held to the write-stall bound `write_stall`
/// (`serve::bound_writes`); the upload, which takes a body of any length
/// before it answers, is not.
pub fn http_api_routes(state: Arc<AppState>, write_stall: Duration) -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/query", post(query_handler))
        .route("/api/query-batch", post(batch_query_handler))
        .route("/api/mutate", post(mutate_handler))
        .route("/api/mutate-batch", post(mutate_batch_handler))
        // ARC-005 background bulk delete: start + status. The start route is
        // a write (mutate-level auth + rate limits); the status route is an
        // authed read.
        .route("/api/bulk/delete", post(bulk_delete_handler))
        .route("/api/bulk/{id}", get(bulk_status_handler))
        .route("/api/schedule", post(schedule_handler))
        .route("/api/schedule/claim", post(claim_schedules_handler))
        .route(
            "/api/schedule/{id}/complete",
            post(complete_schedule_handler),
        )
        .route("/api/schedule/{id}/retry", post(retry_schedule_handler))
        .route("/api/schedule/{id}/fail", post(fail_schedule_handler))
        .route("/api/schedule/{id}/cancel", post(cancel_handler))
        .route("/api/schedule/{id}/pause", post(pause_handler))
        .route("/api/schedule/{id}/resume", post(resume_handler))
        .route("/api/schedules", post(list_schedules_handler))
        .route("/api/workflows", post(start_workflow_handler))
        .route("/api/workflows/list", post(list_workflows_handler))
        .route("/api/workflows/{id}/cancel", post(cancel_workflow_handler))
        .route("/api/workflows/{id}/signal", post(signal_workflow_handler))
        // The pushed SchemaDef for a db, for machine tokens — the admin twin is
        // `/admin/dbs/{db}/schema`. Serves tooling that holds only a data-plane
        // credential (the CLI's `import --dry-run` validates lines against it).
        .route("/api/db/{db}/schema", get(db_schema_handler))
        // The durable per-db change feed (seq-cursor polling for HTTP-only
        // clients). Machine tokens only; see the change-feed design spec.
        .route("/api/db/{db}/changes", get(changes_handler))
        // GET on this path lists the db's files, bearer-authed like every
        // sibling here. The upload POST is registered further down, off the
        // write-stall bound: it bypasses axum's 2 MiB default body limit, and
        // `to_bytes` inside the handler enforces `RTDB_MAX_FILE_SIZE` as the
        // sole ceiling (the disable-limit layer is a POST concern only).
        .route("/api/storage/{db}", get(storage_list_handler))
        // Authed serve lives in `storage_serve_routes` (kept outside the
        // router-wide gzip layer — see that fn's docs); this path stays here
        // for the DELETE twin, which returns JSON.
        .route("/api/storage/{db}/{id}", delete(delete_handler))
        // Metadata — same auth + cross-db isolation as authed serve.
        .route("/api/storage/{db}/{id}/metadata", get(metadata_handler))
        // Per-row public share grants (flag-gated: RTDB_SHARE_GRANTS_ENABLED).
        // Mint/revoke are authed (`authed(db)`); the two GETs are the only
        // unauthenticated document-read routes in the server and are scoped to
        // EXACTLY the granted row/blob by the grant row itself — see
        // `share`'s module docs for the threat model.
        .route("/api/db/{db}/share-grants", post(mint_share_grant_handler))
        .route(
            "/api/db/{db}/share-grants/{token}",
            delete(revoke_share_grant_handler),
        )
        .route("/share/{token}", get(share_read_handler))
        .route("/share/{token}/signed-url", get(share_signed_url_handler))
        // Mint a signed, time-limited URL — same auth as authed serve; the
        // holder fetches via `GET /storage/{id}?exp=&sig=` until expiry.
        .route("/api/storage/{db}/{id}/signed-url", get(signed_url_handler))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            stamp_admission_epoch,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            write_stall,
            crate::serve::bound_writes,
        ))
        .merge(
            Router::new()
                .route(
                    "/api/storage/{db}",
                    post(upload_handler).layer(DefaultBodyLimit::disable()),
                )
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    stamp_admission_epoch,
                )),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            state,
            host_surface_guard,
        ))
        // IMP-027: auth-first ordering on the compressed API router — a request
        // carrying NO credential (no explicit bearer, no session cookie)
        // answers 401 here, before any handler's body extractor can reject a
        // malformed body with 400, mirroring how `/admin/*` answers
        // unauthenticated calls before parsing. Presence only: resolution and
        // authorization stay in `authed`, so a garbage body plus an
        // unresolvable bearer keeps its 400 body-parse answer. The two
        // `/share/{token}` GETs are the exception — the grant token IS the
        // credential.
        .route_layer(axum::middleware::from_fn(require_credential))
}

/// IMP-027: see the `route_layer` wiring in `http_api_routes` — rejects a
/// request that carries no explicit bearer and no session cookie with 401
/// before body parsing, except the public `/share/{token}` GETs.
async fn require_credential(
    request: Request,
    next: axum::middleware::Next,
) -> Result<Response, RtDbError> {
    let headers = request.headers();
    if !request.uri().path().starts_with("/share/")
        && explicit_bearer(headers).is_none()
        && crate::auth::cookie::session_cookie(headers).is_none()
    {
        return Err(RtDbError::unauthorized("missing bearer token"));
    }
    Ok(next.run(request).await)
}

pub(crate) async fn stamp_admission_epoch(
    State(state): State<Arc<AppState>>,
    mut request: Request,
    next: axum::middleware::Next,
) -> Result<Response, RtDbError> {
    let epoch = crate::db::admission_epoch(&state.pool).await?;
    request.extensions_mut().insert(AdmissionEpoch(epoch));
    #[cfg(any(test, feature = "test-support"))]
    if let Some(probe) = ADMISSION_PROBE.get().and_then(|slot| {
        slot.lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }) {
        probe(&request, epoch).await;
    }
    Ok(next.run(request).await)
}

/// Blob byte-serving routes, kept OUT of the router-wide gzip layer in
/// `lib.rs`: range requests and the `Accept-Ranges`/`Content-Length` contract
/// must survive content negotiation, and blob bodies are usually
/// already-compressed media. `host_surface_guard` still applies. The DELETE
/// twin of the authed path stays inside the compressed API router. A download
/// whose write stalls for `write_stall` is cut off (`serve::bound_writes`).
pub fn storage_serve_routes(state: Arc<AppState>, write_stall: Duration) -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/storage/{db}/{id}", get(serve_authed_handler))
        // Public, unauthenticated serve — the one unauthenticated route in the
        // server, by design. The opaque id resolves to its owning db via the
        // global index.
        .route("/storage/{id}", get(serve_public_handler))
        .route_layer(axum::middleware::from_fn_with_state(
            write_stall,
            crate::serve::bound_writes,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            state,
            host_surface_guard,
        ))
}

async fn host_surface_guard(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: axum::middleware::Next,
) -> Result<axum::response::Response, RtDbError> {
    if request.uri().path().starts_with("/storage/") {
        // Public URLs are credential-independent. Only an explicit, resolvable
        // restricted bearer narrows access; ambient cookies never authenticate here.
        if let Some(token) = request
            .headers()
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            && let Ok(principal) = resolve_bearer(&state.pool, token).await
        {
            crate::auth::host_policy::non_document(&principal.row_ctx())?;
        }
        return Ok(next.run(request).await);
    }
    if !matches!(
        request.uri().path(),
        "/api/query" | "/api/query-batch" | "/api/mutate" | "/api/mutate-batch"
    ) && let Ok(token) = bearer_token(request.headers())
    {
        // Only a RESOLVABLE restricted bearer narrows its surface — the check
        // needs the principal. An unresolvable bearer (admin key, garbage,
        // revoked token) is the handler auth's decision, not this guard's:
        // hard-failing here 401'd legitimate admin-key callers of /api
        // storage routes (card 01a18ac4904). Mirrors the soft semantics of
        // the /storage/ branch above.
        if let Ok(principal) = resolve_bearer(&state.pool, token).await {
            crate::auth::host_policy::non_document(&principal.row_ctx())?;
        }
    }
    Ok(next.run(request).await)
}

async fn db_schema_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
) -> Result<Json<crate::schema::SchemaDef>, RtDbError> {
    authed(&state, &headers, &db).await?;
    let schema = state.schemas.get(&state.pool, &db).await?;
    Ok(Json((*schema).clone()))
}

/// Canonical per-IP rate-limit key for an unauthenticated request (SEC-112).
///
/// SEC-201: the forwarding headers below are only consulted when
/// `trusted_proxy` is true (`RTDB_TRUSTED_PROXY`) — i.e. the deploy sits
/// behind a reverse proxy that actually sets them. On a directly reachable
/// port they are caller-controlled, and trusting them would let an attacker
/// mint a fresh rate-limit bucket per request; the peer address wins
/// outright instead.
///
/// Order of preference (trusted-proxy deploys only):
/// 1. `CF-Connecting-IP` — set by the Cloudflare tunnel edge to the connecting
///    client. The deploy runs behind that tunnel, and CF appends (does not
///    replace) this header, so it is the most trustworthy identifier on the
///    route and not spoofable by the caller.
/// 2. **Rightmost** hop of `X-Forwarded-For`. Cloudflare appends the real
///    client IP to whatever chain the caller supplied, so the *leftmost* entry
///    is attacker-controlled and the *rightmost* is CF's observation. The prior
///    implementation took the leftmost and was therefore trivially bypassable
///    by varying the XFF header per request (SEC-004 recurrence). The rightmost
///    hop is used only when it is a bare IP address: a proxy that appends
///    `ip:port`, `[v6]:port` or `unknown` makes every caller behind it share
///    the connection's peer address, rather than the entry the caller wrote.
/// 3. The connection's peer IP, for direct (non-tunneled) calls.
///
/// `Forwarded:` (RFC 7239) is intentionally NOT consulted — its `for=` value
/// has the same spoofing shape as XFF, and the prior implementation parsed it
/// as if it were a comma-separated IP list, which is simply wrong. CF-Connecting-IP
/// + XFF cover every observed deployment shape.
pub(crate) fn client_ip_key(
    headers: &HeaderMap,
    peer: std::net::IpAddr,
    trusted_proxy: bool,
    trusted_cidrs: &[(std::net::IpAddr, u8)],
) -> String {
    if !trusted_proxy {
        return peer.to_string();
    }
    // RT-006: when proxy CIDRs are configured, the forwarding headers are
    // only honored when the TCP peer actually sits inside one of them — on a
    // directly reachable port the caller controls those headers, and without
    // the peer check every request could mint a fresh rate-limit bucket by
    // varying a spoofed CF-Connecting-IP. An empty list preserves the
    // pre-existing behavior (headers trusted from any peer; correct when the
    // tunnel edge is the only thing that can reach the port).
    let headers_trusted = trusted_cidrs.is_empty() || peer_in_trusted_cidrs(peer, trusted_cidrs);
    if headers_trusted
        && let Some(cf) = headers
            .get("cf-connecting-ip")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .and_then(|s| s.parse::<std::net::IpAddr>().ok())
    {
        // RT-006: the header value must parse as an IP — a garbage value is
        // caller-chosen text and must never become the rate-limit key.
        return cf.to_string();
    }
    if headers_trusted
        && let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(last) = xff.split(',').map(str::trim).rfind(|s| !s.is_empty())
        && last.parse::<std::net::IpAddr>().is_ok()
    {
        return last.to_string();
    }
    peer.to_string()
}

/// Whether `peer` falls inside any of the configured trusted-proxy CIDRs.
/// A v4 peer never matches a v6 range and vice versa.
fn peer_in_trusted_cidrs(peer: std::net::IpAddr, cidrs: &[(std::net::IpAddr, u8)]) -> bool {
    cidrs.iter().any(|(base, bits)| match (peer, base) {
        (std::net::IpAddr::V4(p), std::net::IpAddr::V4(b)) => {
            let p = u32::from(p);
            let b = u32::from(*b);
            let mask = if *bits == 0 {
                0
            } else {
                u32::MAX << (32 - *bits)
            };
            p & mask == b & mask
        }
        (std::net::IpAddr::V6(p), std::net::IpAddr::V6(b)) => {
            let p = u128::from(p);
            let b = u128::from(*b);
            let mask = if *bits == 0 {
                0
            } else {
                u128::MAX << (128 - *bits)
            };
            p & mask == b & mask
        }
        _ => false,
    })
}

/// SEC-118: enforce per-row authorization on a stored blob. `blob_owner` is the
/// row's `owner_id` (`None` for system-initiated uploads and rows that predate
/// the column). The rule mirrors document per-row auth:
/// - `blob_owner == None` → allow (system-initiated; anyone authorized for the
///   db may touch it).
/// - `blob_owner == Some(_)` and the caller is a `Machine` token → allow
///   (machine bypass, same as document ownerField).
#[cfg(test)]
mod client_ip_tests {
    use super::client_ip_key;

    fn cidrs(list: &[(&str, u8)]) -> Vec<(std::net::IpAddr, u8)> {
        list.iter()
            .map(|(a, b)| (a.parse().expect("cidr addr"), *b))
            .collect()
    }

    // RT-006 (adversarial round 1, high): with proxy CIDRs configured, a
    // spoofed CF-Connecting-IP only wins when the TCP peer is inside a
    // trusted range — a direct caller can no longer rotate per-IP rate-limit
    // buckets by varying the header per request.
    #[test]
    fn spoofed_forwarding_header_is_ignored_outside_trusted_cidrs() {
        let h = headers_with(&[("cf-connecting-ip", "198.51.100.10")]);
        let trusted = cidrs(&[("127.0.0.0", 8)]);
        let attacker: std::net::IpAddr = "203.0.113.5".parse().unwrap();
        assert_eq!(
            client_ip_key(&h, attacker, true, &trusted),
            "203.0.113.5",
            "direct caller's spoofed header must not become the key"
        );
        let proxy_peer: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        assert_eq!(
            client_ip_key(&h, proxy_peer, true, &trusted),
            "198.51.100.10",
            "in-range peer's forwarded header is honored"
        );
    }

    #[test]
    fn garbage_header_value_never_becomes_the_rate_limit_key() {
        let h = headers_with(&[("cf-connecting-ip", "banana")]);
        let peer: std::net::IpAddr = "203.0.113.5".parse().unwrap();
        assert_eq!(client_ip_key(&h, peer, true, &[]), "203.0.113.5");
        let h2 = headers_with(&[("x-forwarded-for", "banana, also-banana")]);
        assert_eq!(client_ip_key(&h2, peer, true, &[]), "203.0.113.5");
    }

    #[test]
    fn empty_cidr_list_preserves_the_trust_any_peer_behavior() {
        let h = headers_with(&[("cf-connecting-ip", "198.51.100.10")]);
        let peer: std::net::IpAddr = "203.0.113.9".parse().unwrap();
        assert_eq!(client_ip_key(&h, peer, true, &[]), "198.51.100.10");
    }
    use axum::http::{HeaderMap, HeaderValue};

    fn peer() -> std::net::IpAddr {
        "203.0.113.99".parse().unwrap()
    }

    fn headers_with(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    // SEC-112: CF-Connecting-IP wins outright. A varying XFF with a constant
    // CF-Connecting-IP must share one bucket — the spoofable XFF entries are
    // ignored entirely when CF-Connecting-IP is present.
    #[test]
    fn cf_connecting_ip_wins_over_xff() {
        let h = headers_with(&[
            ("cf-connecting-ip", "198.51.100.10"),
            ("x-forwarded-for", "10.1.1.1, 10.2.2.2, 10.3.3.3"),
        ]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), "198.51.100.10");
    }

    // SEC-112: the prior bug took the LEFTMOST XFF entry, which Cloudflare does
    // not set — it appends the real client as the RIGHTMOST hop. So under a
    // spoofed XFF like "fake-attacker-ip, real-client", the rightmost is what
    // Cloudflare observed.
    #[test]
    fn xff_takes_rightmost_hop_not_leftmost() {
        let h = headers_with(&[("x-forwarded-for", "10.4.4.4, 10.5.5.5, 198.51.100.20")]);
        assert_eq!(
            client_ip_key(&h, peer(), true, &[]),
            "198.51.100.20",
            "rightmost XFF hop is Cloudflare's observation"
        );
    }

    // r4-auth-02: the last hop must be a bare address. A proxy that appends
    // "ip:port" leaves the rightmost entry unparsable, and the next one to the
    // left is whatever the caller wrote, so the key is the peer address.
    #[test]
    fn xff_last_hop_with_a_port_falls_back_to_the_peer() {
        let h = headers_with(&[("x-forwarded-for", "1.1.2.3, 1.1.2.4:99")]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), peer().to_string());
    }

    #[test]
    fn xff_last_bracketed_v6_hop_with_a_port_falls_back_to_the_peer() {
        let h = headers_with(&[("x-forwarded-for", "1.1.2.5, [::1]:443")]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), peer().to_string());
    }

    // An empty last entry (a trailing comma) is skipped, not read as a hop.
    #[test]
    fn xff_ignores_an_empty_last_entry() {
        let h = headers_with(&[("x-forwarded-for", "198.51.100.60, 198.51.100.61,")]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), "198.51.100.61");
    }

    // SEC-112: a single-hop XFF (the common case) returns that hop.
    #[test]
    fn xff_single_hop() {
        let h = headers_with(&[("x-forwarded-for", "198.51.100.30")]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), "198.51.100.30");
    }

    // SEC-112: falling back to the connection peer when neither trusted header
    // is present (direct calls, no tunnel).
    #[test]
    fn falls_back_to_peer_when_no_proxy_headers() {
        let h = HeaderMap::new();
        assert_eq!(client_ip_key(&h, peer(), true, &[]), peer().to_string());
    }

    // SEC-112: empty/whitespace CF-Connecting-IP is ignored, not parsed as
    // the bucket key (which would create an empty-string bucket shared by
    // every malformed request).
    #[test]
    fn empty_cf_connecting_ip_falls_through() {
        let h = headers_with(&[
            ("cf-connecting-ip", "  "),
            ("x-forwarded-for", "198.51.100.40"),
        ]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), "198.51.100.40");
    }

    // SEC-112: trailing/leading whitespace is trimmed so "1.2.3.4 " and
    // "1.2.3.4" share a bucket.
    #[test]
    fn cf_connecting_ip_is_trimmed() {
        let h = headers_with(&[("cf-connecting-ip", "  198.51.100.50  ")]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), "198.51.100.50");
    }

    // SEC-112: Forwarded (RFC 7239) is intentionally NOT consulted. The prior
    // implementation parsed it as a comma-list of IPs (wrong) and trusting it
    // reopens the spoofing vector. Confirm it is ignored in favor of peer.
    #[test]
    fn forwarded_header_is_ignored() {
        let h = headers_with(&[("forwarded", "for=198.51.100.99")]);
        assert_eq!(
            client_ip_key(&h, peer(), true, &[]),
            peer().to_string(),
            "Forwarded header must not be trusted — peer fallback wins"
        );
    }

    // SEC-201: with RTDB_TRUSTED_PROXY=false (the code default), the
    // forwarding headers are caller-controlled and must be ignored entirely —
    // the peer address wins, so header rotation cannot mint fresh rate-limit
    // buckets on a directly reachable deploy.
    #[test]
    fn untrusted_proxy_ignores_forwarding_headers() {
        let h = headers_with(&[
            ("cf-connecting-ip", "198.51.100.60"),
            ("x-forwarded-for", "10.6.6.6, 198.51.100.61"),
        ]);
        assert_eq!(
            client_ip_key(&h, peer(), false, &[]),
            peer().to_string(),
            "untrusted deploy must key on the peer address, not spoofable headers"
        );
    }

    // SEC-201: with RTDB_TRUSTED_PROXY=true the header path is active again
    // (the tests above all pass `true` — they cover the trusted-proxy path).
    #[test]
    fn trusted_proxy_reads_cf_connecting_ip() {
        let h = headers_with(&[("cf-connecting-ip", "198.51.100.70")]);
        assert_eq!(client_ip_key(&h, peer(), true, &[]), "198.51.100.70");
    }
}

mod bulk;
pub(crate) mod changes;
mod data;
pub(crate) mod schedule;
mod share;
pub use share::sweep_expired_grants;
mod storage;
pub(crate) mod workflow;

pub(crate) use bulk::{bulk_delete_handler, bulk_status_handler};
pub(crate) use changes::changes_handler;
pub(crate) use data::{batch_query_handler, mutate_batch_handler, mutate_handler, query_handler};

// Test-only: `protocol::tests::http_shapes_fixture_parity` pins the batch
// wire shapes against `wire-corpus/http-shapes.json` by constructing these
// structs; production code consumes them through `data::` directly.
#[cfg(test)]
pub(crate) use data::{
    BatchMutateEntry, BatchMutateOutcome, BatchMutateRequest, BatchMutateResponse,
    BatchQueryOutcome, BatchQueryRequest, BatchQueryResponse,
};
pub(crate) use schedule::{
    cancel_handler, claim_schedules_handler, complete_schedule_handler, fail_schedule_handler,
    list_schedules_handler, pause_handler, resume_handler, retry_schedule_handler,
    schedule_handler,
};
pub(crate) use share::{
    mint_share_grant_handler, revoke_share_grant_handler, share_read_handler,
    share_signed_url_handler,
};
pub(crate) use storage::{
    delete_handler, metadata_handler, serve_authed_handler, serve_public_handler,
    signed_url_handler, storage_list_handler, upload_handler,
};
pub(crate) use workflow::{
    cancel_workflow_handler, list_workflows_handler, signal_workflow_handler,
    start_workflow_handler,
};
