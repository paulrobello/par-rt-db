//! ENH-059: pins every route that answers a credential-less request with
//! anything other than 401/403. Every `(method, path)` pair the live router
//! serves is probed with no credentials; 401/403 means protected, anything
//! else is public and must be listed in [`PUBLIC_ROUTES`] with a reason. A new
//! route that is accidentally public, or a route whose auth regresses, fails
//! this test, and a deliberately public route needs a visible allowlist edit.
//!
//! The probed path set comes from `GET /openapi.json` (the drift gate keeps it
//! equal to the registered routes); the methods come from probing each path
//! with every method and treating 405 as "not registered". `/sync` is probed
//! over a real WebSocket because it authenticates in-band after the upgrade.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use futures_util::SinkExt;
use serde_json::{Value, json};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::common::{connect_and_bootstrap, fresh_db, spawn_app, test_config, test_hot};
use rtdb_server::AppState;

/// `(method, path, why)` for every route that answers without credentials.
/// `POST /auth/anonymous` is absent on purpose: the probe runs with anonymous
/// auth off, where it answers 403. Enabling it makes that route public too.
const PUBLIC_ROUTES: &[(&str, &str, &str)] = &[
    (
        "GET",
        "/healthz",
        "Liveness probe for orchestrators and the tunnel; carries no tenant data.",
    ),
    (
        "GET",
        "/openapi.json",
        "Static API description (shapes, no secrets); every real route keeps its own auth.",
    ),
    (
        "GET",
        "/privacy",
        "Static privacy page linked from OAuth consent screens.",
    ),
    (
        "GET",
        "/storage/{id}",
        "Public blob serve: the opaque blob id or a signed URL is the capability; per-IP rate limited.",
    ),
    (
        "GET",
        "/share/{token}",
        "Per-row share grant: the 256-bit grant token is the capability; flag-gated, reads exactly one row.",
    ),
    (
        "GET",
        "/share/{token}/signed-url",
        "Share grant mints a signed URL for exactly its granted blob; the grant token is the capability.",
    ),
    (
        "POST",
        "/auth/enroll",
        "One-time enrollment grant redemption: the grant secret in the body is the credential.",
    ),
    (
        "POST",
        "/auth/session/verify",
        "Capability pair (sessionId + revokeSecret) is the credential; answers bound or unknown so it leaks no existence. A valid machine token only adds 429 and 503 answers.",
    ),
    (
        "POST",
        "/auth/session/revoke",
        "Capability pair (sessionId + revokeSecret) is the credential; unknown for every non-match.",
    ),
    (
        "POST",
        "/auth/state/revoke",
        "Login cleanup: the state token plus the begin-time revokeSecret is the capability.",
    ),
    (
        "POST",
        "/auth/logout",
        "Idempotent sign-out that acts only on the presented bearer or cookie and is a no-op without one.",
    ),
    (
        "POST",
        "/admin/login",
        "The admin key login is itself the credential check; per-IP rate limited.",
    ),
    (
        "POST",
        "/admin/logout",
        "Clears the admin session cookie; a no-op without one.",
    ),
    (
        "GET",
        "/auth/state",
        "One-shot login poll: the state token plus its cookie or revoke-secret header is the capability.",
    ),
    (
        "GET",
        "/auth/login",
        "CLI login bootstrap: the live state token is the capability; mints the CSRF cookies and redirects.",
    ),
    (
        "GET",
        "/auth/apple/begin",
        "OAuth login start: runs before any session exists; origin allowlist and per-IP rate limit apply.",
    ),
    (
        "GET",
        "/auth/github/begin",
        "OAuth login start: runs before any session exists; origin allowlist and per-IP rate limit apply.",
    ),
    (
        "GET",
        "/auth/gitlab/begin",
        "OAuth login start: runs before any session exists; origin allowlist and per-IP rate limit apply.",
    ),
    (
        "GET",
        "/auth/google/begin",
        "OAuth login start: runs before any session exists; origin allowlist and per-IP rate limit apply.",
    ),
    (
        "GET",
        "/auth/microsoft/begin",
        "OAuth login start: runs before any session exists; origin allowlist and per-IP rate limit apply.",
    ),
    (
        "GET",
        "/auth/oidc/begin",
        "OAuth login start: runs before any session exists; origin allowlist and per-IP rate limit apply.",
    ),
    (
        "GET",
        "/auth/callback",
        "GitHub OAuth callback: authenticated by the single-use state token and the login-CSRF cookie.",
    ),
    (
        "GET",
        "/auth/gitlab/callback",
        "GitLab OAuth callback: authenticated by the single-use state token and the login-CSRF cookie.",
    ),
    (
        "GET",
        "/auth/google/callback",
        "Google OAuth callback: authenticated by the single-use state token and the login-CSRF cookie.",
    ),
    (
        "GET",
        "/auth/microsoft/callback",
        "Microsoft OAuth callback: authenticated by the single-use state token and the login-CSRF cookie.",
    ),
    (
        "GET",
        "/auth/oidc/callback",
        "OIDC OAuth callback: authenticated by the single-use state token and the login-CSRF cookie.",
    ),
    (
        "POST",
        "/auth/apple/callback",
        "Apple form_post callback: authenticated by the single-use state token and the login-CSRF cookie.",
    ),
];

/// WS close code the server sends on an authentication failure.
const CLOSE_AUTH_FAILED: u16 = 4401;

const METHODS: [&str; 5] = ["GET", "POST", "PUT", "PATCH", "DELETE"];

/// A realistic value for a `{param}` path segment, so a 404 means "auth passed
/// and the row was missing" rather than "the id was malformed".
fn param_value(name: &str, path: &str, db: &str, share_token: &str) -> String {
    match name {
        "db" => db.to_string(),
        // A `/share/{token}` path takes a REAL grant: with a bogus token the
        // route answers 401 like a protected one, which would hide that a
        // token holder is served with no other credential.
        "token" if path.starts_with("/share/") => share_token.to_string(),
        "token" => "A".repeat(43),
        "token_hash" => "a".repeat(64),
        "provider" => "github".to_string(),
        "version" => "1".to_string(),
        "name" => "probe-name".to_string(),
        _ => uuid::Uuid::now_v7().to_string(),
    }
}

fn fill_path(template: &str, db: &str, share_token: &str) -> String {
    template
        .split('/')
        .map(
            |seg| match seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                Some(name) => param_value(name, template, db, share_token),
                None => seg.to_string(),
            },
        )
        .collect::<Vec<_>>()
        .join("/")
}

/// Request bodies that get a handler past its body extractor, so the probe
/// reaches the auth check instead of stopping at a 400 parse failure. Paths
/// without a bespoke shape get `{"db": …}`, which is enough for handlers that
/// read only a database name.
fn probe_body(path: &str, db: &str, enroll_grant: &str) -> Value {
    let txn = json!({"steps": [{"op": "insert", "table": "projects", "doc": {"name": "p"}}]});
    match path {
        "/api/query" => json!({"db": db, "query": {"table": "projects"}}),
        "/api/query-batch" => json!({"db": db, "queries": [{"table": "projects"}]}),
        "/api/mutate" => json!({"db": db, "txn": txn}),
        "/api/mutate-batch" => json!({"db": db, "txns": [{"txn": txn}]}),
        "/api/bulk/delete" => json!({
            "db": db, "table": "projects",
            "filter": {"op": "eq", "field": "name", "value": "p"}
        }),
        "/api/schedule" => json!({
            "db": db, "when": {"type": "afterMs", "ms": 3_600_000}, "txn": txn
        }),
        "/api/schedule/{id}/complete" | "/api/schedule/{id}/retry" => json!({"db": db, "lease": 1}),
        "/api/schedule/{id}/fail" => json!({"db": db, "lease": 1, "error": "probe"}),
        "/api/workflows" => json!({
            "db": db,
            "spec": {"name": "probe", "steps": [{"txn": txn}]}
        }),
        "/api/workflows/{id}/signal" => json!({"db": db, "name": "go"}),
        "/api/db/{db}/share-grants" => json!({"table": "projects", "id": "probe"}),
        "/auth/enroll" => json!({"grant": enroll_grant}),
        _ => json!({"db": db}),
    }
}

async fn probe_ws(addr: SocketAddr, db: &str) -> bool {
    let (mut ws, _) = connect_async(format!("ws://{addr}/sync"))
        .await
        .expect("connect websocket");
    ws.send(Message::Text(
        json!({"type": "auth", "db": db}).to_string().into(),
    ))
    .await
    .expect("send auth frame");
    use futures_util::StreamExt;
    while let Some(msg) = ws.next().await {
        match msg {
            Ok(Message::Close(Some(frame))) => return u16::from(frame.code) == CLOSE_AUTH_FAILED,
            Ok(Message::Close(None)) | Err(_) => return false,
            Ok(_) => continue,
        }
    }
    false
}

/// Mints a live share grant over a real row and blob and returns its token.
async fn mint_share_token(state: &std::sync::Arc<AppState>, addr: SocketAddr, db: &str) -> String {
    let bytes = b"probe blob";
    let blob_id = rtdb_server::storage::put(
        &state.pool,
        db,
        &rtdb_server::storage::sha256_hex_bytes(bytes),
        bytes.len() as i64,
        Some("text/plain"),
        None,
        bytes,
    )
    .await
    .expect("seed blob");
    let admin = |path: &'static str, body: Value| crate::common::admin_post(addr, path, body);
    let minted: Value = admin("/admin/mint-token", json!({"db": db, "name": "probe"}))
        .await
        .json()
        .await
        .expect("mint-token body");
    let bearer = format!("Bearer {}", minted["token"].as_str().expect("token"));
    let client = reqwest::Client::new();
    let inserted: Value = client
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", &bearer)
        .json(&json!({"db": db, "txn": {"steps": [{"op": "insert", "table": "projects", "doc": {
            "name": "shared", "description": "d", "status": "active", "tags": [], "updatedAt": 1.0
        }}]}}))
        .send()
        .await
        .expect("insert row")
        .json()
        .await
        .expect("insert body");
    let id = inserted["results"][0]["id"].as_str().expect("row id");
    let grant: Value = client
        .post(format!("http://{addr}/api/db/{db}/share-grants"))
        .header("Authorization", &bearer)
        .json(&json!({"table": "projects", "id": id, "blobId": blob_id}))
        .send()
        .await
        .expect("mint grant")
        .json()
        .await
        .expect("grant body");
    grant["token"].as_str().expect("grant token").to_string()
}

/// Creates a live enrollment grant and returns its secret.
async fn create_enrollment_grant(addr: SocketAddr, db: &str) -> String {
    let grant: Value = crate::common::admin_post(
        addr,
        "/admin/enrollment-grants",
        json!({
            "db": db,
            "name": "probe-host",
            "capability": {"type": "parMeshV1", "host": "probehost"},
            "expiresAt": rtdb_server::db::now_ms() + 60_000,
        }),
    )
    .await
    .json()
    .await
    .expect("enrollment grant body");
    grant["grant"].as_str().expect("grant secret").to_string()
}

async fn spawn_probe_server() -> (std::sync::Arc<AppState>, SocketAddr) {
    let mut config = test_config();
    config.storage.share_grants_enabled = true;
    config.auth_anonymous_enabled = false;
    let pool = connect_and_bootstrap(&config.database_url)
        .await
        .expect("connect to test postgres + bootstrap rtdb_auth");
    let state = AppState::new(pool, config, test_hot());
    let addr = spawn_app(state.clone()).await;
    (state, addr)
}

#[tokio::test]
async fn unauthenticated_routes_match_the_public_allowlist() {
    let (state, addr) = spawn_probe_server().await;
    let db = fresh_db(&state).await;
    let share_token = mint_share_token(&state, addr, db.as_str()).await;
    let enroll_grant = create_enrollment_grant(addr, db.as_str()).await;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build client");

    let doc: Value = client
        .get(format!("http://{addr}/openapi.json"))
        .send()
        .await
        .expect("fetch openapi")
        .json()
        .await
        .expect("parse openapi");
    let paths = doc["paths"].as_object().expect("openapi paths object");
    let documented: BTreeSet<(String, String)> = paths
        .iter()
        .flat_map(|(path, item)| {
            item.as_object()
                .into_iter()
                .flat_map(|o| o.keys().cloned().collect::<Vec<_>>())
                .filter(|k| matches!(k.as_str(), "get" | "post" | "put" | "patch" | "delete"))
                .map(|k| (k.to_uppercase(), path.clone()))
                .collect::<Vec<_>>()
        })
        .collect();

    let mut exercised: BTreeSet<(String, String)> = BTreeSet::new();
    let mut public: BTreeSet<(String, String)> = BTreeSet::new();
    let mut detail: Vec<String> = Vec::new();

    for path in paths.keys() {
        if path == "/sync" {
            exercised.insert(("GET".into(), path.clone()));
            if !probe_ws(addr, db.as_str()).await {
                public.insert(("GET".into(), path.clone()));
            }
            continue;
        }
        // `GET /api/bulk/{id}` reads `db` from the query string before auth.
        let query = if path == "/api/bulk/{id}" {
            format!("?db={}", db.as_str())
        } else {
            String::new()
        };
        let url = format!(
            "http://{addr}{}{query}",
            fill_path(path, db.as_str(), &share_token)
        );
        for method in METHODS {
            let mut req = client.request(method.parse().expect("method"), &url);
            if matches!(method, "POST" | "PUT" | "PATCH") {
                req = req.json(&probe_body(path, db.as_str(), &enroll_grant));
            }
            let resp = req.send().await.expect("send probe");
            let status = resp.status().as_u16();
            if status == 405 {
                continue;
            }
            let key = (method.to_string(), path.clone());
            exercised.insert(key.clone());
            detail.push(format!("{method} {path} -> {status}"));
            if !matches!(status, 401 | 403) {
                public.insert(key);
            }
        }
    }

    // Every documented operation must be a registered one, or the probe is
    // not exercising the documented surface.
    let unreachable: Vec<_> = documented.difference(&exercised).collect();
    assert!(
        unreachable.is_empty(),
        "documented operations the router answered 405 for: {unreachable:?}"
    );
    println!("exercised {} route-method pairs", exercised.len());
    assert!(
        exercised.len() >= 100,
        "only {} route-method pairs exercised — the probe is broken",
        exercised.len()
    );

    for (method, path, why) in PUBLIC_ROUTES {
        assert!(
            !why.trim().is_empty(),
            "PUBLIC_ROUTES entry {method} {path} has no reason"
        );
    }
    let allowed: BTreeSet<(String, String)> = PUBLIC_ROUTES
        .iter()
        .map(|(m, p, _)| (m.to_string(), p.to_string()))
        .collect();
    let newly_public: Vec<_> = public.difference(&allowed).collect();
    let now_protected: Vec<_> = allowed.difference(&public).collect();
    if std::env::var("PRINT_PROBE").is_ok() {
        for line in &detail {
            println!("{line}");
        }
    }
    assert!(
        newly_public.is_empty(),
        "routes answering a credential-less request with something other than 401/403 \
         that are not in PUBLIC_ROUTES (accidentally public, or add them with a reason): \
         {newly_public:#?}"
    );
    assert!(
        now_protected.is_empty(),
        "PUBLIC_ROUTES entries that are no longer public (remove them): {now_protected:#?}"
    );
}

/// Storage upload routes authenticate before any body byte is read or parsed:
/// a malformed or oversized body sent without valid credentials must answer
/// 401/403, never a body-level 400/413/422. `upload_handler` calls `authed`
/// first and streams the body last; the admin route is gated by
/// `require_admin_mw` before `admin_storage_upload` runs `to_bytes`.
#[tokio::test]
async fn storage_uploads_authenticate_before_reading_the_body() {
    let (state, addr) = spawn_probe_server().await;
    let db = fresh_db(&state).await;
    let client = reqwest::Client::new();

    let garbage: Vec<u8> = (0..4096u32).map(|i| (i * 31 % 251) as u8).collect();
    // Above axum's 2 MiB default body limit, which both routes disable.
    let oversized = vec![0xffu8; 3 * 1024 * 1024];
    let malformed_multipart =
        b"--nope\r\nContent-Disposition: form-data; name=\"f\"\r\n\r\nx".to_vec();

    let urls = [
        format!("http://{addr}/api/storage/{}", db.as_str()),
        format!("http://{addr}/admin/db/{}/storage", db.as_str()),
    ];
    let credentials: [(&str, Option<&str>); 2] = [
        ("none", None),
        ("invalid bearer", Some("Bearer not-a-real-token")),
    ];
    let bodies: [(&str, &str, &Vec<u8>); 4] = [
        ("garbage octet-stream", "application/octet-stream", &garbage),
        ("garbage json", "application/json", &garbage),
        (
            "malformed multipart",
            "multipart/form-data; boundary=missing",
            &malformed_multipart,
        ),
        (
            "oversized octet-stream",
            "application/octet-stream",
            &oversized,
        ),
    ];

    let mut failures: Vec<String> = Vec::new();
    for url in &urls {
        for (cred_name, auth) in credentials {
            for (body_name, content_type, body) in bodies {
                let mut req = client
                    .post(url)
                    .header("Content-Type", content_type)
                    .body(body.clone());
                if let Some(value) = auth {
                    req = req.header("Authorization", value);
                }
                let status = req
                    .send()
                    .await
                    .expect("send upload probe")
                    .status()
                    .as_u16();
                if !matches!(status, 401 | 403) {
                    failures.push(format!("POST {url} [{cred_name}, {body_name}] -> {status}"));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "unauthenticated storage uploads must answer 401/403 regardless of body: {failures:#?}"
    );
}
