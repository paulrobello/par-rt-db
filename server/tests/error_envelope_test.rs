//! RT-035: every error the HTTP surface answers is the `{code, message}` JSON
//! envelope — a wrong method, a missing query parameter, a malformed body, an
//! unknown route. axum's own method and extractor rejections are plain text or
//! an empty body, so the sweep below drives every registered route with every
//! method, with and without credentials, and refuses any 4xx/5xx that is not
//! the envelope.

use std::collections::BTreeSet;
use std::path::Path;

use crate::common::routes::{collect_rs_files, scan_route_paths};
use crate::common::{admin_post, fresh_db, spawn_app, test_state};
use anyhow::Context;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Method, Response, StatusCode};
use serde_json::Value;

/// Routes the credentialed sweep must skip: their handlers act on a request
/// with no meaningful body — `POST /admin/backup` runs a `pg_dump`, and an
/// empty `PATCH /admin/config` re-persists the global hot-config row that
/// other tests read. Their envelopes are covered by their own test files.
const SKIP_WITH_CREDENTIALS: [&str; 2] = ["/admin/backup", "/admin/config"];

const METHODS: [&str; 5] = ["GET", "POST", "PUT", "PATCH", "DELETE"];

fn registered_routes() -> BTreeSet<String> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    collect_rs_files(&src, &mut files);
    let mut routes = BTreeSet::new();
    for file in &files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", file.display()));
        routes.extend(scan_route_paths(&source));
    }
    // The scan must have found the real routers, not nothing.
    for probe in [
        "/api/query",
        "/admin/dbs",
        "/auth/apple/callback",
        "/share/{token}",
        "/storage/{id}",
        "/sync",
    ] {
        assert!(routes.contains(probe), "route scan missed {probe}");
    }
    assert!(routes.len() > 80, "scanned only {} routes", routes.len());
    routes
}

/// The route with every `{param}` replaced by `value`.
fn probe_path(route: &str, value: &str) -> String {
    let mut out = String::new();
    let mut in_param = false;
    for ch in route.chars() {
        match ch {
            '{' => {
                in_param = true;
                out.push_str(value);
            }
            '}' => in_param = false,
            _ if !in_param => out.push(ch),
            _ => {}
        }
    }
    out
}

/// A 4xx/5xx response must be the envelope: JSON, with a string `code` and a
/// string `message`. Success and redirect responses are left alone.
async fn assert_envelope(resp: Response, what: &str) -> anyhow::Result<()> {
    let status = resp.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return Ok(());
    }
    let content_type = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let text = resp.text().await?;
    let body: Value = serde_json::from_str(&text).with_context(|| {
        format!("{what}: status {status} is not the JSON envelope (content-type {content_type:?}, body {text:?})")
    })?;
    assert!(
        content_type.starts_with("application/json"),
        "{what}: status {status} has content-type {content_type:?}"
    );
    assert!(
        body["code"].is_string() && body["message"].is_string(),
        "{what}: status {status} body {body}"
    );
    Ok(())
}

#[tokio::test]
async fn every_route_error_response_is_the_json_envelope() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let client = Client::new();
    let routes = registered_routes();

    let mut checked = 0usize;
    let mut errors_checked = 0usize;
    // Pass 1: no credentials, no body — the gates, the public auth routes'
    // query extractors, and every wrong method.
    // Pass 2: admin bearer and a JSON body — the credentialed routes'
    // extractors and body handling.
    for (credentials, with_body) in [(false, false), (true, true)] {
        for route in &routes {
            if credentials && SKIP_WITH_CREDENTIALS.contains(&route.as_str()) {
                continue;
            }
            let path = probe_path(route, "no-such-id");
            for method in METHODS {
                let mut req = client.request(
                    Method::from_bytes(method.as_bytes())?,
                    format!("http://{addr}{path}"),
                );
                if credentials {
                    req = req.header(AUTHORIZATION, "Bearer test-admin-key");
                }
                if with_body && method != "GET" {
                    req = req.header(CONTENT_TYPE, "application/json").body("{}");
                }
                let resp = req
                    .send()
                    .await
                    .with_context(|| format!("send {method} {route}"))?;
                checked += 1;
                if resp.status().is_client_error() || resp.status().is_server_error() {
                    errors_checked += 1;
                }
                assert_envelope(
                    resp,
                    &format!("{} {route} (credentials={credentials})", method),
                )
                .await?;
            }
        }
    }
    // Pass 3: a path segment that is not valid UTF-8 on every parameterised
    // route — the `Path` extractor's rejection is plain text as well.
    for route in routes.iter().filter(|r| r.contains('{')) {
        let path = probe_path(route, "%FF");
        for credentials in [false, true] {
            if credentials && SKIP_WITH_CREDENTIALS.contains(&route.as_str()) {
                continue;
            }
            let mut req = client.get(format!("http://{addr}{path}"));
            if credentials {
                req = req.header(AUTHORIZATION, "Bearer test-admin-key");
            }
            let resp = req
                .send()
                .await
                .with_context(|| format!("send GET {path}"))?;
            checked += 1;
            errors_checked += 1;
            assert_envelope(resp, &format!("GET {path} (credentials={credentials})")).await?;
        }
    }

    assert!(checked > 500, "sweep sent only {checked} requests");
    assert!(
        errors_checked > 400,
        "sweep checked only {errors_checked} error responses"
    );
    Ok(())
}

/// A body that is not JSON answers one fixed message on every route: the
/// parser's own text ("EOF while parsing ... at line 1 column 5") is internal.
#[tokio::test]
async fn invalid_json_never_echoes_parser_text() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let minted: Value = admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({"db": db.as_str(), "name": "t"}),
    )
    .await
    .json()
    .await?;
    let token = minted["token"].as_str().expect("token").to_string();
    let client = Client::new();

    let mut generic = 0usize;
    for route in &registered_routes() {
        // Ignores its body and would start a dump.
        if route == "/admin/backup" {
            continue;
        }
        let path = probe_path(&route.replace("{db}", &db), "no-such-id");
        let bearer = if route.starts_with("/api/") {
            token.as_str()
        } else {
            "test-admin-key"
        };
        for method in ["POST", "PUT", "PATCH"] {
            let resp = client
                .request(
                    Method::from_bytes(method.as_bytes())?,
                    format!("http://{addr}{path}"),
                )
                .bearer_auth(bearer)
                .header(CONTENT_TYPE, "application/json")
                .body("{\"a\":")
                .send()
                .await
                .with_context(|| format!("send {method} {route}"))?;
            let status = resp.status();
            let text = resp.text().await?;
            for leak in [
                "at line",
                "column",
                "EOF",
                "expected value",
                "Failed to parse",
            ] {
                assert!(!text.contains(leak), "{method} {route}: {status} {text}");
            }
            if text.contains("invalid JSON body") {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {route}");
                generic += 1;
            }
        }
    }
    assert!(generic > 40, "only {generic} routes parsed the body");

    // This route decodes through `serde_json::Value` first, so the sweep above
    // would not notice if its message drifted from the common one.
    let resp = client
        .patch(format!("http://{addr}/admin/token/no-such-id"))
        .bearer_auth("test-admin-key")
        .header(CONTENT_TYPE, "application/json")
        .body("{\"tables\":")
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await?;
    assert_eq!(body["message"], "invalid JSON body", "{body}");

    // A well-formed body still learns which field is wrong.
    let resp = client
        .post(format!("http://{addr}/api/query"))
        .bearer_auth(&token)
        .header(CONTENT_TYPE, "application/json")
        .body("{}")
        .send()
        .await?;
    let body: Value = resp.json().await?;
    assert!(
        body["message"]
            .as_str()
            .expect("message")
            .contains("missing field `db`"),
        "{body}"
    );
    Ok(())
}

// The three rejections named in the finding, asserted on their exact codes.
#[tokio::test]
async fn wrong_method_is_a_json_405() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let client = Client::new();

    for (method, path) in [
        ("PUT", "/api/query"),
        ("POST", "/healthz"),
        ("GET", "/api/mutate"),
        ("POST", "/sync"),
    ] {
        let resp = client
            .request(
                Method::from_bytes(method.as_bytes())?,
                format!("http://{addr}{path}"),
            )
            .send()
            .await?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .with_context(|| format!("{method} {path}: {status}"))?;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
        assert_eq!(
            body,
            serde_json::json!({"code": "METHOD_NOT_ALLOWED", "message": "method not allowed"}),
            "{method} {path}"
        );
    }

    // The admin surface shares the fallback, inside its own router.
    let resp = client
        .put(format!("http://{addr}/admin/dbs"))
        .header(AUTHORIZATION, "Bearer test-admin-key")
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], "METHOD_NOT_ALLOWED");

    Ok(())
}

#[tokio::test]
async fn extractor_rejections_are_a_json_400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let client = Client::new();

    async fn expect_bad_request(resp: Response, what: &str) -> anyhow::Result<Value> {
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .with_context(|| format!("{what}: {status}"))?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {body}");
        assert_eq!(body["code"], "BAD_REQUEST", "{what}");
        Ok(body)
    }

    // Missing `origin` on `/auth/state` and `/auth/login`: axum's plain-text
    // "Failed to deserialize query string: missing field `origin`". RT-036
    // deliberately moved `/auth/github/begin` OFF this list — its `origin` is
    // optional now and an unconfigured provider answers 503 NOT_CONFIGURED
    // before any origin validation (pinned by
    // admin_test::oauth_begin_without_provider_is_not_configured_before_origin).
    for path in ["/auth/state", "/auth/login"] {
        let resp = client.get(format!("http://{addr}{path}")).send().await?;
        let body = expect_bad_request(resp, path).await?;
        assert!(
            body["message"]
                .as_str()
                .expect("message")
                .contains("query string"),
            "{path}: {body}"
        );
    }

    // `{}` to explain: was a plain-text 422 while sibling admin routes
    // answered a JSON 400 for the same mistake.
    let resp = client
        .post(format!("http://{addr}/admin/db/no-such-db/explain"))
        .header(AUTHORIZATION, "Bearer test-admin-key")
        .header(CONTENT_TYPE, "application/json")
        .body("{}")
        .send()
        .await?;
    let body = expect_bad_request(resp, "explain").await?;
    assert!(
        body["message"].as_str().expect("message").contains("query"),
        "{body}"
    );

    // Apple's form_post callback without a form content type: was plain-text 415.
    let resp = client
        .post(format!("http://{addr}/auth/apple/callback"))
        .header(CONTENT_TYPE, "application/json")
        .body("{}")
        .send()
        .await?;
    expect_bad_request(resp, "apple callback").await?;

    // A wrong content type on a JSON route is the same envelope.
    let resp = client
        .post(format!("http://{addr}/admin/create-db"))
        .header(AUTHORIZATION, "Bearer test-admin-key")
        .header(CONTENT_TYPE, "text/plain")
        .body("{}")
        .send()
        .await?;
    expect_bad_request(resp, "create-db content type").await?;

    Ok(())
}

// A plain GET on the WebSocket route (no upgrade headers) used to be axum's
// plain-text 400.
#[tokio::test]
async fn websocket_route_without_upgrade_is_a_json_400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let client = Client::new();

    let resp = client.get(format!("http://{addr}/sync")).send().await?;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    let resp = client
        .get(format!("http://{addr}/admin/stream"))
        .header(AUTHORIZATION, "Bearer test-admin-key")
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    Ok(())
}
