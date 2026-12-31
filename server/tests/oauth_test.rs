use std::net::SocketAddr;
use std::sync::Arc;

use crate::common::{admin_post, fresh_db, spawn_app, test_config, test_state};
use futures_util::{SinkExt, StreamExt};
use rtdb_server::{AppState, db};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Like `oauth_state`, but lets a test disable the login-CSRF check (kill-switch).
async fn oauth_state_with_csrf(mock: &MockServer, csrf: bool) -> (Arc<AppState>, SocketAddr) {
    let mut cfg = test_config();
    cfg.oauth.github.base_url = mock.uri();
    cfg.oauth.github.api_url = mock.uri();
    cfg.oauth.github.client_id = Some("test-client".into());
    cfg.oauth.github.client_secret = Some("test-secret".into());
    cfg.oauth_login_csrf = csrf;

    let pool = crate::common::test_pool(&cfg.database_url)
        .await
        .expect("connect to test postgres");
    db::bootstrap(&pool).await.expect("bootstrap rtdb_auth");

    let state = AppState::new(pool, cfg, crate::common::test_hot());
    let addr = spawn_app(state.clone()).await;
    (state, addr)
}

/// Builds an `AppState` whose GitHub URLs point at `mock`, with OAuth
/// credentials configured, and spawns it. Bootstrap runs on a fresh
/// connection to the shared test Postgres, matching `test_state()`'s setup.
async fn oauth_state(mock: &MockServer) -> (Arc<AppState>, SocketAddr) {
    oauth_state_with_csrf(mock, true).await
}

/// Mounts the three GitHub endpoints the callback hits, each asserting the
/// exact headers the brief requires and expected to be called exactly once —
/// if the handler ever omits `Accept`/`User-Agent`/`Authorization`, or
/// re-fetches after a replay, `MockServer`'s drop-time verification fails
/// the test.
async fn mount_github_mocks(mock: &MockServer, email_body: Value) {
    mount_github_user_mocks(mock, unique_github_id(), "paul", email_body).await;
}

/// A per-test email. Emails link accounts across providers and allowlists key
/// on them, so parallel tests sharing a literal address race on one user row.
fn unique_email() -> String {
    format!("u-{}@example.com", db::new_id())
}

/// Parameterized variant of `mount_github_mocks` for tests that assert on the
/// GitHub identity. `mount_github_mocks` draws a fresh `github_id` per call,
/// since a shared id would collide in the `rtdb_auth.users` table across
/// parallel tests.
async fn mount_github_user_mocks(
    mock: &MockServer,
    github_id: i64,
    login: &str,
    email_body: Value,
) {
    Mock::given(method("POST"))
        .and(path("/login/oauth/access_token"))
        .and(header("accept", "application/json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "gh-access-token",
            "token_type": "bearer"
        })))
        .expect(1)
        .mount(mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/user"))
        .and(header("user-agent", "par-rt-db"))
        .and(header("authorization", "Bearer gh-access-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": github_id,
            "login": login,
            "name": "Paul"
        })))
        .expect(1)
        .mount(mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/user/emails"))
        .and(header("user-agent", "par-rt-db"))
        .and(header("authorization", "Bearer gh-access-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(email_body))
        .expect(1)
        .mount(mock)
        .await;
}

fn extract_query_param(url: &str, key: &str) -> String {
    let query = url.split('?').nth(1).expect("query string");
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
        {
            return v.to_string();
        }
    }
    panic!("missing query param {key} in {url}");
}

/// SEC-001 phase 2: the session token rides the `Set-Cookie: rtdb_session=...`
/// header, not the callback HTML.
fn extract_token_from_cookie(set_cookie: &str) -> String {
    let prefix = "rtdb_session=";
    let start = set_cookie.find(prefix).expect("rtdb_session in Set-Cookie") + prefix.len();
    let rest = &set_cookie[start..];
    let end = rest.find(';').unwrap_or(rest.len());
    rest[..end].to_string()
}

fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_store(true)
        .build()
        .expect("build client")
}

async fn begin_login(client: &reqwest::Client, addr: SocketAddr, origin: &str) -> String {
    let resp = client
        .get(format!("http://{addr}/auth/github/begin?origin={origin}"))
        .send()
        .await
        .expect("send github begin");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("begin json");
    body["state"]
        .as_str()
        .expect("state field in begin response")
        .to_string()
}

async fn callback_with(
    client: &reqwest::Client,
    addr: SocketAddr,
    state: &str,
    code: &str,
) -> reqwest::Response {
    client
        .get(format!(
            "http://{addr}/auth/callback?code={code}&state={state}"
        ))
        .send()
        .await
        .expect("send callback")
}

async fn callback(
    client: &reqwest::Client,
    addr: SocketAddr,
    state_token: &str,
) -> reqwest::Response {
    callback_with(client, addr, state_token, "abc").await
}

/// Drives a full `begin -> callback -> poll` round trip. The callback returns
/// the SEC-001 close HTML + `Set-Cookie` (no token in the body), and the poll
/// returns `complete` with the one-shot token (the entry is then gone).
async fn login_flow(addr: SocketAddr, origin: &str) -> String {
    let client = no_redirect_client();
    let state_token = begin_login(&client, addr, origin).await;
    let resp = callback(&client, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert!(
        resp.headers()
            .get(reqwest::header::CONTENT_TYPE)
            .expect("content-type header")
            .to_str()
            .expect("utf8")
            .starts_with("text/html")
    );
    assert_eq!(
        resp.headers()
            .get("content-security-policy")
            .expect("csp header")
            .to_str()
            .expect("utf8"),
        "default-src 'none'; script-src 'sha256-Wn5wULmWNAS84lRO4JMQ9jE/kYWz1ADWjWy4z2jjosA='"
    );

    // SEC-001 phase 2: the token is in the Set-Cookie header, not the body.
    let set_cookie = resp
        .headers()
        .get(reqwest::header::SET_COOKIE)
        .expect("set-cookie header")
        .to_str()
        .expect("utf8");
    let token = extract_token_from_cookie(set_cookie);

    let body = resp.text().await.expect("read callback body");
    assert!(!body.contains(&token), "token leaked into callback HTML");

    // SEC-012: the poll returns the token (one-shot) and the entry is then gone.
    let poll = client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await
        .expect("poll");
    let pv: Value = poll.json().await.expect("poll json");
    assert_eq!(pv["status"], "complete");
    assert_eq!(pv["token"].as_str(), Some(token.as_str()));
    assert!(pv["user"]["email"].as_str().is_some());

    token
}

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn ws_connect(addr: SocketAddr) -> WsStream {
    let (ws, _) = connect_async(format!("ws://{addr}/sync"))
        .await
        .expect("connect websocket");
    ws
}

async fn ws_send_json(ws: &mut WsStream, msg: Value) {
    ws.send(WsMessage::Text(msg.to_string().into()))
        .await
        .expect("send frame");
}

async fn ws_recv_json(ws: &mut WsStream) -> Value {
    loop {
        break match ws.next().await.expect("stream ended").expect("frame ok") {
            WsMessage::Text(text) => serde_json::from_str(&text).expect("parse json"),
            WsMessage::Ping(_) => continue,
            other => panic!("expected text frame, got {other:?}"),
        };
    }
}

async fn ws_auth(ws: &mut WsStream, token: &str, db: &str) -> Value {
    ws_send_json(ws, json!({"type": "auth", "token": token, "db": db})).await;
    ws_recv_json(ws).await
}

fn verified_primary_email(email: &str) -> Value {
    json!([{"email": email, "primary": true, "verified": true}])
}

/// A pseudo-random positive `i64` for `github_id`, unique across parallel tests
/// sharing the `rtdb_auth.users` table (which enforces `github_id` uniqueness).
/// 15 hex nibbles max out well under `i64::MAX`.
fn unique_github_id() -> i64 {
    i64::from_str_radix(&db::random_token()[..15], 16).expect("parse hex as i64")
}

fn insert_work_item_txn() -> Value {
    json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
        "projectId": "0".repeat(32),
        "title": "item",
        "status": "backlog",
        "order": 1.0,
        "completedAt": null
    }}]})
}

// (b) /auth/me with the session token -> email correct, plus the GitHub
// identity (login + id) surfaced from the resolved session's user row.
#[tokio::test]
async fn me_with_session_token_returns_email() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    let github_id = unique_github_id();
    mount_github_user_mocks(&mock, github_id, "paul", verified_primary_email(&email)).await;
    let (_state, addr) = oauth_state(&mock).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["user"]["kind"], json!("user"));
    assert_eq!(body["user"]["email"], json!(email));
    assert_eq!(body["user"]["githubLogin"], json!("paul"));
    assert_eq!(body["user"]["githubId"], json!(github_id));
    Ok(())
}

// (b1) the provider's display name is stored at sign-in and returned on the
// identity surfaces: `/auth/me` over HTTP and the WS `authOk` frame. The
// mocked GitHub `/user` payload carries `"name": "Paul"`, so a null here means
// the name was never extracted, never persisted, or never read back onto the
// resolved principal — both surfaces serialize that same principal.
#[tokio::test]
async fn display_name_is_returned_by_me_and_the_ws_auth_ok_frame() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (state, addr) = oauth_state(&mock).await;
    let db_name = fresh_db(&state).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["user"]["name"], json!("Paul"));

    let add_resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db_name, "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add_resp.status(), reqwest::StatusCode::OK);

    let mut ws = ws_connect(addr).await;
    let msg = ws_auth(&mut ws, &token, &db_name).await;
    assert_eq!(msg["type"], json!("authOk"));
    assert_eq!(msg["user"]["name"], json!("Paul"));
    Ok(())
}

// (b2) /auth/validate with a real session token returns the authed user with
// GitHub identity — same machinery as /auth/me, but available to a trusted
// backend validating a player's token rather than the connection's own.
#[tokio::test]
async fn validate_with_session_token_returns_user() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    let github_id = unique_github_id();
    mount_github_user_mocks(&mock, github_id, "paul", verified_primary_email(&email)).await;
    let (_state, addr) = oauth_state(&mock).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/validate"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["user"]["kind"], json!("user"));
    assert_eq!(body["user"]["email"], json!(email));
    assert_eq!(body["user"]["githubLogin"], json!("paul"));
    assert_eq!(body["user"]["githubId"], json!(github_id));
    Ok(())
}

// (b3) /auth/validate rejects an invalid/expired token with the standard
// Unauthorized envelope rather than a 500, keeping 500s generic. No OAuth
// flow is exercised, so no GitHub mocks are mounted.
#[tokio::test]
async fn validate_rejects_invalid_token() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/validate"))
        .header("Authorization", "Bearer not-a-real-token")
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("UNAUTHORIZED"));
    Ok(())
}

// (b4) /auth/validate requires a bearer token — missing header is a 401, not a 500.
#[tokio::test]
async fn validate_rejects_missing_token() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/validate"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    Ok(())
}

// (c) allowlist the OAuth'd email -> WS auth with the session token succeeds
// with user.kind == "user"; remove from the allowlist -> new WS auth -> authErr FORBIDDEN.
#[tokio::test]
async fn session_token_authorizes_ws_only_while_allowlisted() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (state, addr) = oauth_state(&mock).await;
    let db_name = fresh_db(&state).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let add_resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db_name, "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add_resp.status(), reqwest::StatusCode::OK);

    let mut ws = ws_connect(addr).await;
    let msg = ws_auth(&mut ws, &token, &db_name).await;
    assert_eq!(msg["type"], json!("authOk"));
    assert_eq!(msg["user"]["kind"], json!("user"));

    let remove_resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db_name, "action": "remove", "email": email}),
    )
    .await;
    assert_eq!(remove_resp.status(), reqwest::StatusCode::OK);

    let mut ws2 = ws_connect(addr).await;
    let msg2 = ws_auth(&mut ws2, &token, &db_name).await;
    assert_eq!(msg2["type"], json!("authErr"));
    assert_eq!(msg2["error"]["code"], json!("FORBIDDEN"));
    Ok(())
}

// (c2) A3: live authz on every WS op. Subscribe and mutate succeed while allowlisted;
// after an admin allowlist removal, a mutate on the SAME open connection gets mutateErr
// FORBIDDEN (not a close) and the connection stays usable (a following ping still pongs).
#[tokio::test]
async fn allowlist_removal_mid_session_fails_mutate_without_closing_connection()
-> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (state, addr) = oauth_state(&mock).await;
    let db_name = fresh_db(&state).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let add_resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db_name, "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add_resp.status(), reqwest::StatusCode::OK);

    let mut ws = ws_connect(addr).await;
    let auth_msg = ws_auth(&mut ws, &token, &db_name).await;
    assert_eq!(auth_msg["type"], json!("authOk"));

    ws_send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let sub_msg = ws_recv_json(&mut ws).await;
    assert_eq!(sub_msg["type"], json!("queryUpdate"));

    ws_send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_mutate_ok = false;
    for _ in 0..2 {
        let msg = ws_recv_json(&mut ws).await;
        if msg["type"] == json!("mutateOk") {
            assert_eq!(msg["mutId"], json!("m1"));
            saw_mutate_ok = true;
        }
    }
    assert!(saw_mutate_ok, "expected mutateOk before allowlist removal");

    let remove_resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db_name, "action": "remove", "email": email}),
    )
    .await;
    assert_eq!(remove_resp.status(), reqwest::StatusCode::OK);

    ws_send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": insert_work_item_txn()}),
    )
    .await;
    let err_msg = ws_recv_json(&mut ws).await;
    assert_eq!(err_msg["type"], json!("mutateErr"));
    assert_eq!(err_msg["mutId"], json!("m2"));
    assert_eq!(err_msg["error"]["code"], json!("FORBIDDEN"));

    // Connection stays open (not closed by the authz failure): a subsequent
    // ping still round-trips.
    ws_send_json(&mut ws, json!({"type": "ping"})).await;
    let pong = ws_recv_json(&mut ws).await;
    assert_eq!(pong["type"], json!("pong"));

    Ok(())
}

// (c3) rank 8: live session-expiry enforcement on every WS op. `authorize()`
// checks the session's `expires_at` as captured once by the connection's
// `Principal` at auth time (see `auth::authorize` doc comment), so mid-
// connection expiry can only be simulated by shortening the session's window
// *before* connecting and then letting real wall-clock time actually cross
// it while the connection stays open — mutating the row after connecting
// would be invisible to the already-cached principal. Subscribe and mutate
// succeed while still inside that window; once real time passes it, the next
// subscribe AND the next mutate on the SAME open connection get
// subscribeErr/mutateErr UNAUTHORIZED (not a close) and the connection stays
// usable (a following ping still pongs), so a client can retry with a fresh
// token.
#[tokio::test]
async fn session_expiry_mid_connection_denies_operations_but_keeps_connection_usable()
-> anyhow::Result<()> {
    const SHORT_WINDOW_MS: i64 = 1_500;

    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (state, addr) = oauth_state(&mock).await;
    let db_name = fresh_db(&state).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let add_resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db_name, "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add_resp.status(), reqwest::StatusCode::OK);

    // Shorten the just-minted session's window before connecting: still
    // valid right now, but expiring soon enough for the test to wait it out.
    sqlx::query("UPDATE rtdb_auth.sessions SET expires_at = $1 WHERE token_hash = $2")
        .bind(db::now_ms() + SHORT_WINDOW_MS)
        .bind(db::sha256_hex(&token))
        .execute(&state.pool)
        .await?;

    let mut ws = ws_connect(addr).await;
    let auth_msg = ws_auth(&mut ws, &token, &db_name).await;
    assert_eq!(auth_msg["type"], json!("authOk"));

    // While the session is valid: subscribe and mutate both succeed.
    ws_send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let sub_msg = ws_recv_json(&mut ws).await;
    assert_eq!(sub_msg["type"], json!("queryUpdate"));

    ws_send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_mutate_ok = false;
    for _ in 0..2 {
        let msg = ws_recv_json(&mut ws).await;
        if msg["type"] == json!("mutateOk") {
            assert_eq!(msg["mutId"], json!("m1"));
            saw_mutate_ok = true;
        }
    }
    assert!(saw_mutate_ok, "expected mutateOk while session is valid");

    // Let real wall-clock time actually cross the connect-time-cached
    // expires_at while the connection stays open the whole time.
    tokio::time::sleep(std::time::Duration::from_millis(
        SHORT_WINDOW_MS as u64 + 500,
    ))
    .await;

    // RT-008 closure policy: the next subscribe on the same open connection
    // is refused via the closing `authErr` and the socket closes (4401) — an
    // expired session must not keep a live fan-out session open.
    ws_send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q2", "query": {"table": "workItems"}}),
    )
    .await;
    // The refusal arrives as the closing `authErr`, then the 4401 close.
    // A tungstenite client may surface the text and the close together, so
    // read raw frames until the close and assert on what arrived.
    let mut refusal: Option<Value> = None;
    let mut close_code: Option<u16> = None;
    loop {
        match ws.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                refusal = Some(serde_json::from_str(&text).expect("frame json"));
            }
            Some(Ok(WsMessage::Close(f))) => {
                close_code = Some(f.map(|fr| u16::from(fr.code)).unwrap_or(0));
                break;
            }
            Some(Ok(_)) => continue,
            Some(Err(_)) | None => break, // torn down without a close frame
        }
    }
    let refusal = refusal.expect("expired session's subscribe must be refused");
    assert_eq!(refusal["type"], json!("authErr"));
    assert_eq!(refusal["error"]["code"], json!("UNAUTHORIZED"));
    assert_eq!(
        close_code,
        Some(4401),
        "expected the auth close code, got {close_code:?}"
    );

    Ok(())
}

// (d) disallowed origin -> 403.
#[tokio::test]
async fn github_begin_with_disallowed_origin_returns_forbidden() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    let resp = no_redirect_client()
        .get(format!(
            "http://{addr}/auth/github/begin?origin=http://evil.example"
        ))
        .send()
        .await?;

    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("FORBIDDEN"));
    Ok(())
}

// (e) replayed state -> 400 (begin mints a single-use state token; the second
// callback finds the entry already claimed and rejects).
#[tokio::test]
async fn replayed_state_returns_bad_request() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (_state, addr) = oauth_state(&mock).await;

    let client = no_redirect_client();
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;

    let first = callback(&client, addr, &state_token).await;
    assert_eq!(first.status(), reqwest::StatusCode::OK);

    let second = callback(&client, addr, &state_token).await;
    assert_eq!(second.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: Value = second.json().await?;
    assert_eq!(body["code"], json!("BAD_REQUEST"));
    Ok(())
}

// SEC-012: polling before the callback returns `pending` — the popup's parent
// polls /auth/state between begin and callback while the user is at the IdP.
#[tokio::test]
async fn state_poll_returns_pending_before_callback() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    let client = no_redirect_client();
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;

    let resp = client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["status"], "pending");
    Ok(())
}

// SEC-207: a cookie-mode begin (`mode=cookie`) keeps the session credential
// out of the poll body entirely. The HttpOnly `rtdb_session` cookie set by the
// callback is the only carrier, so no script-readable copy of the token exists
// — not even for the single poll response that completes the sign-in.
#[tokio::test]
async fn cookie_mode_state_poll_omits_token() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (_state, addr) = oauth_state(&mock).await;

    let client = no_redirect_client();
    let resp = client
        .get(format!(
            "http://{addr}/auth/github/begin?origin=http://localhost:5173&mode=cookie"
        ))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let began: Value = resp.json().await?;
    let state_token = began["state"].as_str().expect("state field").to_string();

    let resp = callback(&client, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let poll = client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await?;
    assert_eq!(poll.status(), reqwest::StatusCode::OK);
    let body: Value = poll.json().await?;
    assert_eq!(body["status"], "complete");
    assert!(
        body.get("token").is_none(),
        "SEC-207: cookie-mode poll body must not carry the token"
    );
    assert!(body["user"]["email"].as_str().is_some());

    // The HttpOnly cookie alone authenticates — the flow completes with no
    // script-readable credential anywhere.
    let me = client.get(format!("http://{addr}/auth/me")).send().await?;
    assert_eq!(me.status(), reqwest::StatusCode::OK);
    let me_body: Value = me.json().await?;
    assert_eq!(me_body["user"]["email"], json!(email));
    Ok(())
}

// SEC-207: `mode` is a declared value, not a free-form flag — anything but the
// documented `cookie` rejects loudly rather than silently falling back to
// token delivery.
#[tokio::test]
async fn begin_with_unknown_mode_returns_bad_request() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/auth/github/begin?origin=http://localhost:5173&mode=bogus"
        ))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    Ok(())
}

// SEC-121: a leaked `state` URL alone is NOT the capability to poll. The poll
// must also carry the `rtdb-oauth-state` cookie (set at /begin, a keyed MAC of
// the state); without it, the server returns `expired`. This means a state token leaked
// via an edge log, browser history, or the server's own TraceLayer cannot be
// used to retrieve the session token — the attacker needs the cookie too.
#[tokio::test]
async fn sec121_state_poll_without_cookie_is_rejected() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    // Begin with a cookie-storing client so we capture the `rtdb-oauth-state`
    // cookie AND the plaintext `state` token.
    let cookie_client = no_redirect_client();
    let state_token = begin_login(&cookie_client, addr, "http://localhost:5173").await;

    // A SEPARATE bare client (no cookie store) sends ONLY the state token in
    // the URL — simulating an attacker who captured the URL but has no cookie.
    let bare_client = reqwest::Client::new();
    let resp = bare_client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(
        body["status"], "expired",
        "SEC-121: /auth/state without the begin-cookie must be rejected"
    );

    // The cookie-storing client (which DOES carry rtdb-oauth-state) succeeds —
    // the defense rejects only cookieless pollers, not the legit parent.
    let resp = cookie_client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(
        body["status"], "pending",
        "the cookie-authenticated poll still works"
    );
    Ok(())
}

// SEC-121: a cookie with a MISMATCHED value (not equal to the state token) is
// also rejected — the defense is a double-check, not a presence-only gate.
#[tokio::test]
async fn sec121_state_poll_with_mismatched_cookie_is_rejected() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    let cookie_client = no_redirect_client();
    let state_token = begin_login(&cookie_client, addr, "http://localhost:5173").await;

    // Send the right state token in the URL but a WRONG cookie value. We need a
    // client that lets us override the cookie — reqwest's cookie_store would
    // send the right one automatically, so use a bare client with a manual
    // Cookie header carrying a bogus value.
    let bare_client = reqwest::Client::new();
    let resp = bare_client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .header("cookie", "rtdb-oauth-state=not-the-real-state")
        .send()
        .await?;
    let body: Value = resp.json().await?;
    assert_eq!(
        body["status"], "expired",
        "SEC-121: a mismatched rtdb-oauth-state cookie must be rejected"
    );
    Ok(())
}

// SEC-121: knowing `state` must not be enough to poll. Neither a cookie forged
// from the state string nor the cookies `GET /auth/login` hands to a caller
// that knows a pending state may collect the session token; the browser that
// called begin still does.
#[tokio::test]
async fn sec121_state_alone_cannot_poll_a_completed_login() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    mount_github_mocks(&mock, verified_primary_email(&unique_email())).await;
    let (_state, addr) = oauth_state(&mock).await;

    let victim = no_redirect_client();
    let state_token = begin_login(&victim, addr, "http://localhost:5173").await;

    let attacker = no_redirect_client();
    let resp = attacker
        .get(format!("http://{addr}/auth/login?state={state_token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::SEE_OTHER);

    let resp = callback(&victim, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let poll_url = format!("http://{addr}/auth/state?state={state_token}");
    let forged: Value = reqwest::Client::new()
        .get(&poll_url)
        .header("cookie", format!("rtdb-oauth-state={state_token}"))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(forged["status"], "expired", "forged from state: {forged}");

    let bootstrap: Value = attacker.get(&poll_url).send().await?.json().await?;
    assert_eq!(
        bootstrap["status"], "expired",
        "cookies from /auth/login: {bootstrap}"
    );

    let own: Value = victim.get(&poll_url).send().await?.json().await?;
    assert_eq!(own["status"], "complete", "begin browser: {own}");
    assert!(own["token"].is_string(), "{own}");
    Ok(())
}

// SEC-012: when complete_login fails (the IdP rejects the code), the callback
// marks the entry Failed and the poll returns `error`.
#[tokio::test]
async fn state_poll_returns_error_after_failed_login() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    // Token exchange returns an error body -> parse_token_response errors ->
    // complete_login returns Err -> entry marked Failed.
    Mock::given(method("POST"))
        .and(path("/login/oauth/access_token"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"error": "bad_verification_code"})),
        )
        .mount(&mock)
        .await;
    let (_state, addr) = oauth_state(&mock).await;

    let client = no_redirect_client();
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;
    let resp = callback_with(&client, addr, &state_token, "bad").await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    let poll = client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await?;
    let body: Value = poll.json().await?;
    assert_eq!(body["status"], "error");
    Ok(())
}

// (f) logout -> /auth/me 401.
#[tokio::test]
async fn logout_invalidates_session_for_me() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email();
    mount_github_mocks(&mock, verified_primary_email(&email)).await;
    let (_state, addr) = oauth_state(&mock).await;
    let token = login_flow(addr, "http://localhost:5173").await;

    let logout_resp = reqwest::Client::new()
        .post(format!("http://{addr}/auth/logout"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(logout_resp.status(), reqwest::StatusCode::OK);
    let logout_body: Value = logout_resp.json().await?;
    assert_eq!(logout_body["ok"], json!(true));

    let me_resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(me_resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    Ok(())
}

// (g) expired session (row inserted directly with a past expires_at) -> 401.
#[tokio::test]
async fn expired_session_returns_unauthorized() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;

    let user_id = db::new_id();
    let github_id = i64::from_str_radix(&db::random_token()[..15], 16).expect("parse hex as i64");
    let email = format!("expired-{}@example.com", db::new_id());
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, github_id, login, email, created_at) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(&user_id)
    .bind(github_id)
    .bind("expired-user")
    .bind(&email)
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    let token = db::random_token();
    let hash = db::sha256_hex(&token);
    sqlx::query(
        "INSERT INTO rtdb_auth.sessions (token_hash, user_id, expires_at, created_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&hash)
    .bind(&user_id)
    .bind(db::now_ms() - 1_000)
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    Ok(())
}

// --- Google provider (the provider abstraction's second implementation) ---
//
// These exercise the `/auth/google/begin` route wiring and the generic
// `provider_begin` handler end-to-end through the real router. The begin
// handler only *builds* an authorize URL and returns it as JSON — it makes no
// outbound call to Google — so no mock is needed and no real Google endpoint
// is hit. The token-exchange / userinfo *parsing* logic is covered by unit
// tests in `auth/google.rs`; the shared callback/state/poll machinery is
// covered by the GitHub tests above (same generic handlers).

/// Spawns an app with Google OAuth configured. Endpoints stay at the real
/// Google constants (not configurable, unlike GitHub's GHE-overrideable URLs).
async fn google_configured_state() -> (Arc<AppState>, SocketAddr) {
    let mut cfg = test_config();
    cfg.oauth.google.client_id = Some("g-client".into());
    cfg.oauth.google.client_secret = Some("g-secret".into());
    let pool = crate::common::test_pool(&cfg.database_url)
        .await
        .expect("connect to test postgres");
    db::bootstrap(&pool).await.expect("bootstrap rtdb_auth");
    let state = AppState::new(pool, cfg, crate::common::test_hot());
    let addr = spawn_app(state.clone()).await;
    (state, addr)
}

// (h) configured Google provider -> begin returns 200 JSON whose authorizeUrl
// points at Google with the expected OIDC params and carries a state token.
// The function name carries the camelCase key on purpose: this test is the
// regression guard for the SEC-012 wire contract the clients depend on.
#[tokio::test]
#[allow(non_snake_case)]
async fn google_begin_returns_google_authorizeUrl() -> anyhow::Result<()> {
    let (_state, addr) = google_configured_state().await;

    let resp = no_redirect_client()
        .get(format!(
            "http://{addr}/auth/google/begin?origin=http://localhost:5173"
        ))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    let url = body["authorizeUrl"]
        .as_str()
        .expect("authorizeUrl in begin response");
    assert!(url.starts_with("https://accounts.google.com/o/oauth2/v2/auth?"));
    assert!(url.contains("client_id=g-client"));
    assert!(url.contains("response_type=code"));
    assert!(url.contains("scope=openid%20email%20profile"));
    assert!(url.contains("redirect_uri="));
    assert!(!extract_query_param(url, "state").is_empty());
    assert!(!body["state"].as_str().unwrap_or("").is_empty());
    Ok(())
}

// (i) disallowed origin -> 403 (origin check runs after the configured check).
#[tokio::test]
async fn google_begin_with_disallowed_origin_returns_forbidden() -> anyhow::Result<()> {
    let (_state, addr) = google_configured_state().await;

    let resp = no_redirect_client()
        .get(format!(
            "http://{addr}/auth/google/begin?origin=http://evil.example"
        ))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("FORBIDDEN"));
    Ok(())
}

// (j) route mounted but provider unconfigured (no client_id/secret) -> 503.
#[tokio::test]
async fn google_begin_unconfigured_returns_service_unavailable() -> anyhow::Result<()> {
    // test_state() leaves google_client_id/secret as None.
    let state = test_state().await;
    let addr = spawn_app(state).await;

    let resp = no_redirect_client()
        .get(format!(
            "http://{addr}/auth/google/begin?origin=http://localhost:5173"
        ))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

// --- Cross-provider same-email resolution (no 500) ---
//
// GitHub upserts by `github_id` while Google upserts by `email`. A GitHub
// login whose email already exists on a Google-created account (github_id
// NULL) used to INSERT and hit the email UNIQUE constraint -> 500. It now
// links the existing account in place.

// (k) a Google-created account (github_id NULL) is linked when the same email
// later signs in via GitHub — no 500, the row is reused, github_id is set.
#[tokio::test]
async fn github_login_links_existing_email_account_without_500() -> anyhow::Result<()> {
    let email = format!("link-{}@example.com", db::new_id());
    let github_id = unique_github_id();
    let mock = MockServer::start().await;
    mount_github_user_mocks(&mock, github_id, "alice", verified_primary_email(&email)).await;
    let (state, addr) = oauth_state(&mock).await;

    // Pre-existing account keyed by email with no GitHub link yet (as a Google
    // login would leave it).
    let existing_id = db::new_id();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, github_id, login, email, created_at) \
         VALUES ($1, NULL, $2, $3, $4)",
    )
    .bind(&existing_id)
    .bind("Alice Google")
    .bind(&email)
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    // No 500: login_flow asserts a 200 HTML callback and returns a session token.
    let token = login_flow(addr, "http://localhost:5173").await;

    // Linked in place: same id, github_id now set, still exactly one row.
    let (id, gh): (String, Option<i64>) =
        sqlx::query_as("SELECT id, github_id FROM rtdb_auth.users WHERE email = $1")
            .bind(&email)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(id, existing_id);
    assert_eq!(gh, Some(github_id));
    let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE email = $1")
        .bind(&email)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(count, 1);

    // The session resolves and now carries the linked GitHub identity.
    let me = reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(me.status(), reqwest::StatusCode::OK);
    let body: Value = me.json().await?;
    assert_eq!(body["user"]["githubId"], json!(github_id));
    assert_eq!(body["user"]["email"], json!(email));
    Ok(())
}

// (l) single-provider GitHub flow: a returning GitHub user reuses their account
// and refreshes a changed email — no second row, no fork.
#[tokio::test]
async fn github_returning_user_reuses_account_and_refreshes_email() -> anyhow::Result<()> {
    let github_id = unique_github_id();
    let old_email = format!("ret-old-{}@example.com", db::new_id());
    let new_email = format!("ret-new-{}@example.com", db::new_id());
    let mock = MockServer::start().await;
    mount_github_user_mocks(&mock, github_id, "bob", verified_primary_email(&new_email)).await;
    let (state, addr) = oauth_state(&mock).await;

    let existing_id = db::new_id();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, github_id, login, email, created_at) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(&existing_id)
    .bind(github_id)
    .bind("bob-old")
    .bind(&old_email)
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    let _token = login_flow(addr, "http://localhost:5173").await;

    let (id, gh, em): (String, Option<i64>, String) =
        sqlx::query_as("SELECT id, github_id, email FROM rtdb_auth.users WHERE github_id = $1")
            .bind(github_id)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(id, existing_id);
    assert_eq!(gh, Some(github_id));
    assert_eq!(em, new_email);
    // The old email is gone (updated in place, not duplicated).
    let (count_old,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE email = $1")
            .bind(&old_email)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(count_old, 0);
    Ok(())
}

// (m) single-provider GitHub flow: a brand-new user inserts exactly one row.
#[tokio::test]
async fn github_new_user_inserts_one_row() -> anyhow::Result<()> {
    let github_id = unique_github_id();
    let email = format!("new-{}@example.com", db::new_id());
    let mock = MockServer::start().await;
    mount_github_user_mocks(&mock, github_id, "carol", verified_primary_email(&email)).await;
    let (state, addr) = oauth_state(&mock).await;

    let _token = login_flow(addr, "http://localhost:5173").await;

    let (count,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE github_id = $1")
            .bind(github_id)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(count, 1);
    Ok(())
}

// (n) the email is already linked to a *different* GitHub account -> a
// deliberate 409 conflict, never a 500, and the existing account is untouched.
#[tokio::test]
async fn github_login_email_linked_elsewhere_returns_conflict_not_500() -> anyhow::Result<()> {
    let email = format!("conflict-{}@example.com", db::new_id());
    let other_github_id = unique_github_id();
    let login_github_id = unique_github_id();
    let mock = MockServer::start().await;
    mount_github_user_mocks(
        &mock,
        login_github_id,
        "dave",
        verified_primary_email(&email),
    )
    .await;
    let (state, addr) = oauth_state(&mock).await;

    // Email already claimed by a different GitHub account.
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, github_id, login, email, created_at) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(db::new_id())
    .bind(other_github_id)
    .bind("other")
    .bind(&email)
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    // Drive the callback directly — login_flow asserts 200, but we expect a 409.
    let client = no_redirect_client();
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;
    let resp = callback(&client, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("PRECONDITION_FAILED"));

    // The pre-existing account is untouched.
    let (gh,): (Option<i64>,) =
        sqlx::query_as("SELECT github_id FROM rtdb_auth.users WHERE email = $1")
            .bind(&email)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(gh, Some(other_github_id));
    Ok(())
}

/// Login-CSRF: a callback from a different browser (no matching nonce cookie)
/// is rejected 400, even with a valid begun state — the attacker-induced-callback
/// scenario. The state entry stays Pending (not claimed). No provider mocks are
/// mounted: the CSRF gate fires before `complete_login`, so no IdP call happens.
#[tokio::test]
async fn login_csrf_rejected_without_cookie() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;

    // begin on a cookie-storing client (it stores the nonce)…
    let begin_client = no_redirect_client();
    let state_token = begin_login(&begin_client, addr, "http://localhost:5173").await;
    // …but the callback comes from a different, cookie-less client.
    let callback_client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let resp = callback(&callback_client, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    Ok(())
}

/// Login-CSRF: a callback whose cookie value does not match `state` is rejected.
/// No provider mocks: the CSRF gate fires before `complete_login`.
#[tokio::test]
async fn login_csrf_rejected_with_wrong_cookie() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = oauth_state(&mock).await;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?; // no cookie store → no auto-replay
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;
    let resp = client
        .get(format!(
            "http://{addr}/auth/callback?code=abc&state={state_token}"
        ))
        .header("cookie", "rtdb-oauth-csrf=not-the-real-state")
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    Ok(())
}

/// Kill-switch: with RTDB_OAUTH_LOGIN_CSRF=false, a cookie-less callback succeeds
/// (today's pre-hardening behavior).
#[tokio::test]
async fn login_csrf_kill_switch_off_allows_cookieless_callback() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    // distinct github_id/login so it never collides with other parallel tests.
    mount_github_user_mocks(
        &mock,
        4242,
        "csrfkill",
        json!([{"email": "csrf-kill@example.com", "verified": true, "primary": true}]),
    )
    .await;
    let (_state, addr) = oauth_state_with_csrf(&mock, false).await;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?; // no cookie store → no nonce sent
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;
    let resp = callback(&client, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

/// ENH-022 Stage 1 headline fix: an OAuth login BEGUN on one replica
/// (process) can be COMPLETED on a different replica that shares the same
/// Postgres but holds none of the first's in-process state. Before the
/// `rtdb_auth.oauth_states` table this silently failed — the callback landed
/// on whichever replica the load balancer chose, which had no entry for the
/// state minted on the begin replica. The table is the shared substrate that
/// makes the two-replica login viable.
///
/// Two `AppState`s built against the same test pool stand in for two replicas
/// (each would have had its own in-memory map). `/begin` hits replica A; the
/// GitHub mocks + `/auth/callback` hit replica B; the `/auth/state` poll then
/// resolves `complete`. GitHub CSRF is disabled so the cross-replica callback
/// (which carries A's nonce cookie, not B's) is not gated out — isolating the
/// state-sharing claim to the table itself.
#[tokio::test]
async fn cross_replica_login_completes_on_second_replica() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    mount_github_user_mocks(
        &mock,
        99001,
        "xreplica",
        json!([{"email": "xreplica@example.com", "verified": true, "primary": true}]),
    )
    .await;

    let mut cfg = test_config();
    cfg.oauth.github.base_url = mock.uri();
    cfg.oauth.github.api_url = mock.uri();
    cfg.oauth.github.client_id = Some("test-client".into());
    cfg.oauth.github.client_secret = Some("test-secret".into());
    cfg.oauth_login_csrf = false;

    // Six listener connections (three per replica) plus two writers.
    let pool = crate::common::test_shared_pool(&cfg.database_url, 8)
        .await
        .expect("connect to shared OAuth test postgres");
    db::bootstrap(&pool).await.expect("bootstrap rtdb_auth");

    // Replica A and replica B: distinct AppStates, same pool.
    let state_a = AppState::new(pool.clone(), cfg.clone(), crate::common::test_hot());
    let addr_a = spawn_app(state_a.clone()).await;
    let state_b = AppState::new(pool.clone(), cfg, crate::common::test_hot());
    let addr_b = spawn_app(state_b.clone()).await;

    let client = no_redirect_client();

    // 1. Begin on replica A — inserts the pending row into the shared table.
    let state_token = begin_login(&client, addr_a, "http://localhost:5173").await;

    // 2. Complete the callback against replica B. Before ENH-022 Stage 1 this
    //    returned 400 (B's map had no entry for A's state); now B sees the row
    //    A wrote and the GitHub exchange runs.
    let resp = callback(&client, addr_b, &state_token).await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "cross-replica callback must complete, not 400"
    );

    // 3. The poll (against B) resolves `complete` — the session token is
    //    retrievable cross-replica too.
    let poll = client
        .get(format!("http://{addr_b}/auth/state?state={state_token}"))
        .send()
        .await
        .expect("poll");
    let pv: Value = poll.json().await.expect("poll json");
    assert_eq!(pv["status"], "complete", "cross-replica poll must complete");
    assert!(pv["token"].as_str().is_some());
    assert_eq!(pv["user"]["email"].as_str(), Some("xreplica@example.com"));
    Ok(())
}

/// ENH-022 Stage 1: single-use consumption is enforced at the database level.
/// After a terminal outcome is polled once, a second `/auth/state` poll for
/// the same token returns nothing terminal (Expired) — the `consumed_at`
/// consumption in `poll_login` is one-shot.
#[tokio::test]
async fn oauth_state_is_single_use_at_the_db() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    mount_github_user_mocks(
        &mock,
        99002,
        "singleuse",
        json!([{"email": "single-use@example.com", "verified": true, "primary": true}]),
    )
    .await;
    let (_state, addr) = oauth_state_with_csrf(&mock, false).await;
    let client = no_redirect_client();
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;
    let resp = callback(&client, addr, &state_token).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // First poll consumes the terminal row.
    let poll1 = client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await
        .expect("first poll");
    let pv1: Value = poll1.json().await.expect("first poll json");
    assert_eq!(pv1["status"], "complete");

    // Second poll: the row is consumed → no terminal row matches → Expired.
    let poll2 = client
        .get(format!("http://{addr}/auth/state?state={state_token}"))
        .send()
        .await
        .expect("second poll");
    let pv2: Value = poll2.json().await.expect("second poll json");
    assert_eq!(
        pv2["status"], "expired",
        "a second poll must not re-deliver the session token"
    );
    Ok(())
}

// SEC-003: `GET /auth/{provider}/begin` is per-IP rate-limited when
// `limits.oauth_begin_per_ip_rpm > 0`: after the limit is exhausted within
// one minute, further calls from the same IP return 429 RATE_LIMITED with a
// `Retry-After` hint. The code default is 0 (disabled); this mirrors the
// SEC-103 anon-mint test.
#[tokio::test]
async fn sec003_oauth_begin_is_ip_rate_limited() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let mut cfg = test_config();
    cfg.oauth.github.base_url = mock.uri();
    cfg.oauth.github.api_url = mock.uri();
    cfg.oauth.github.client_id = Some("test-client".into());
    cfg.oauth.github.client_secret = Some("test-secret".into());
    cfg.limits.oauth_begin_per_ip_rpm = 2;

    let pool = crate::common::test_pool(&cfg.database_url)
        .await
        .expect("connect to test postgres");
    db::bootstrap(&pool).await.expect("bootstrap rtdb_auth");
    let state = AppState::new(pool, cfg, crate::common::test_hot());
    let addr = spawn_app(state.clone()).await;

    let client = no_redirect_client();
    let url = format!("http://{addr}/auth/github/begin?origin=http://localhost:5173");
    // First 2 calls within the same minute are allowed.
    for i in 0..2 {
        let resp = client.get(&url).send().await?;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "begin call {} should be allowed",
            i + 1
        );
    }
    // Third call in the same minute is denied with 429 RATE_LIMITED.
    let resp = client.get(&url).send().await?;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert!(
        resp.headers().get("retry-after").is_some(),
        "Retry-After header should be present on a 429"
    );
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("RATE_LIMITED"));
    Ok(())
}
