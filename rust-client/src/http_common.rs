//! Shared reqwest response-parsing helpers for the HTTP data-plane
//! ([`crate::http::RtDbHttpClient`]) and admin control-plane
//! ([`crate::admin::RtDbAdminClient`]) clients. Both clients parsed a
//! success/error JSON envelope identically; hoisted here instead of
//! maintaining two copies (QA-013).

use crate::error::{ErrorEnvelope, RtDbError};
use crate::query::parse_result;
use serde::de::DeserializeOwned;

/// Parse `resp` as `T` on success, or as an [`ErrorEnvelope`] (falling back to
/// a generic INTERNAL error when the body doesn't parse) on failure.
pub(crate) async fn deserialize<T: DeserializeOwned>(
    resp: reqwest::Response,
) -> Result<T, RtDbError> {
    let status = resp.status();
    if status.is_success() {
        return resp
            .json::<T>()
            .await
            .map_err(|e| RtDbError::internal(format!("invalid response body: {e}")));
    }
    // Error path: try to parse {code,message}, else INTERNAL.
    match resp.json::<ErrorEnvelope>().await {
        Ok(env) => Err(RtDbError::from_envelope(env)),
        Err(_) => Err(RtDbError::internal(format!(
            "request failed with status {}",
            status.as_u16()
        ))),
    }
}

/// Parse a `{result: <value>}` query-response envelope and decode `result`
/// into `T`.
pub(crate) async fn json_result<T: DeserializeOwned>(
    resp: reqwest::Response,
) -> Result<T, RtDbError> {
    #[derive(serde::Deserialize)]
    struct QueryResponse {
        result: serde_json::Value,
    }
    let parsed = deserialize::<QueryResponse>(resp).await?;
    parse_result::<T>(parsed.result)
}

/// The `reqwest::Client` behind the `new` constructors. A loopback `url` gets a
/// client with every proxy disabled, so `http_proxy` and friends can never
/// receive the bearer token of a request meant to stay on this host. Other hosts
/// keep reqwest's proxy behaviour.
///
/// # Panics
///
/// If the client cannot be built, as `reqwest::Client::new()` does. Falling back
/// to that constructor instead would re-enable the proxy.
pub(crate) fn default_client(url: &str) -> reqwest::Client {
    if !is_loopback_url(url) {
        return reqwest::Client::new();
    }
    match reqwest::Client::builder().no_proxy().build() {
        Ok(client) => client,
        Err(e) => panic!("failed to build the loopback HTTP client: {e}"),
    }
}

/// Whether `url`'s host is `localhost` or a loopback IP literal. Names are not
/// resolved.
fn is_loopback_url(url: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    // `host_str` keeps the brackets around an IPv6 literal.
    let host = host.trim_start_matches('[').trim_end_matches(']');
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) => ip.to_canonical().is_loopback(),
        Err(_) => host.trim_end_matches('.').eq_ignore_ascii_case("localhost"),
    }
}

/// ARC-013: header name carrying the requesting client's protocol version on
/// the one-shot HTTP API — mirrors the WS `Auth` frame's `protocolVersion`.
pub(crate) const PROTOCOL_HEADER: &str = "X-Rtdb-Protocol";

/// The single seam every authorized request in this crate goes through:
/// `Authorization: Bearer <token>` plus the ARC-013 `X-Rtdb-Protocol` header.
///
/// Attaching the version per request rather than as a `reqwest::Client`
/// default keeps it on calls made through
/// [`RtDbAdminClient::from_parts`](crate::admin::RtDbAdminClient::from_parts),
/// which accepts a caller-supplied client. Every request site in `http.rs` and
/// `admin/mod.rs` calls `.authed(..)`; a bare `bearer_auth` outside this file
/// would silently drop the version header.
pub(crate) trait AuthedRequest {
    /// Attach the bearer token and the protocol-version header.
    fn authed(self, token: &str) -> Self;
}

impl AuthedRequest for reqwest::RequestBuilder {
    fn authed(self, token: &str) -> Self {
        self.bearer_auth(token)
            .header(PROTOCOL_HEADER, crate::wire::PROTOCOL_VERSION.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::is_loopback_url;

    #[test]
    fn loopback_urls_are_recognised() {
        for url in [
            "http://127.0.0.1:8300",
            "http://127.8.9.10",
            "http://127.1",
            "http://[::1]:8300",
            "http://[::ffff:127.0.0.1]",
            "http://localhost:8300",
            "http://LocalHost./",
            "https://localhost",
        ] {
            assert!(is_loopback_url(url), "{url}");
        }
        for url in [
            "http://rtdb.example.com",
            "http://10.0.0.5",
            "http://192.168.1.2",
            "http://[2001:db8::1]",
            "http://127.0.0.1.example.com",
            "http://localhost.example.com",
            "http://localhost@example.com",
            "not a url",
        ] {
            assert!(!is_loopback_url(url), "{url}");
        }
    }
}
