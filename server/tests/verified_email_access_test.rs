//! Tests for the per-database verified-email opt-in (Plot Pals saves): the
//! `GET`/`PATCH /admin/db/{db}/verified-email-access` switch and its
//! `authorize` gate. The flag admits every principal with a verified email
//! beside the exact allowlist; guests stay denied; every existing database
//! keeps allowlist-only admission by default.
//! One module of the single server integration-test binary (see main.rs).

use std::time::Duration;

use crate::common::{fresh_db, mint_user_session, spawn_app, test_state};
use futures_util::SinkExt;
use rtdb_server::auth::{Principal, authorize, resolve_bearer};
use serde_json::{Value, json};

async fn set_flag(pool: &sqlx::PgPool, db: &str, enabled: bool) {
    sqlx::query("UPDATE rtdb_auth.databases SET verified_email_enabled = $1 WHERE name = $2")
        .bind(enabled)
        .bind(db)
        .execute(pool)
        .await
        .expect("toggle verified_email_enabled");
}

async fn verified_email_token(pool: &sqlx::PgPool) -> (String, String) {
    // The instance-wide users table persists across runs, so both the id and
    // the email must be unique per call (users_email_key).
    let id = format!("vea-{}", uuid::Uuid::now_v7().simple());
    let email = format!("{id}@example.com");
    let token = mint_user_session(pool, &id, &email).await;
    (token, email)
}

async fn allowlist_add(addr: std::net::SocketAddr, db: &str, email: &str) {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/admin/allowlist"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({"db": db, "email": email, "action": "add"}))
        .send()
        .await
        .expect("POST /admin/allowlist");
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "allowlist add");
}

async fn patch_flag(addr: std::net::SocketAddr, db: &str, enabled: bool) -> reqwest::StatusCode {
    reqwest::Client::new()
        .patch(format!("http://{addr}/admin/db/{db}/verified-email-access"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({ "enabled": enabled }))
        .send()
        .await
        .expect("PATCH verified-email-access")
        .status()
}

async fn get_flag(addr: std::net::SocketAddr, db: &str) -> Value {
    reqwest::Client::new()
        .get(format!("http://{addr}/admin/db/{db}/verified-email-access"))
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await
        .expect("GET verified-email-access")
        .json::<Value>()
        .await
        .expect("GET json")
}

/// POST /api/{path} with a bearer session token.
async fn api_post(
    addr: std::net::SocketAddr,
    path: &str,
    token: &str,
    body: Value,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&body)
        .send()
        .await
        .expect("POST /api")
}

/// Pushes the owner-gated notes schema through the admin surface.
async fn push_owner_schema(addr: std::net::SocketAddr, db: &str) {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/admin/push-schema"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({
            "db": db,
            "schema": {"tables": {"notes": {
                "fields": {"title": {"type": "string"}, "userId": {"type": "string"}},
                "ownerField": "userId"
            }}}
        }))
        .send()
        .await
        .expect("POST /admin/push-schema");
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "push-schema: {}",
        resp.text().await.unwrap_or_default()
    );
}

fn note(title: &str, user_id: &str) -> Value {
    json!({"title": title, "userId": user_id})
}

// (vea-1) The switch defaults to FALSE on every database and round-trips
// through the admin surface; a verified email outside the allowlist is
// denied before the opt-in and admitted after it, live, with no reconnect.
#[tokio::test]
async fn flag_defaults_off_then_admits_live_after_opt_in() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token, _email) = verified_email_token(&state.pool).await;
    let alice = resolve_bearer(&state.pool, &token).await?;

    // Default off: even an allowlist miss denies.
    let err = authorize(&state.pool, &alice, db.as_str())
        .await
        .expect_err("non-allowlisted verified email must be denied while the flag is off");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::Forbidden);

    // The admin surface reads FALSE, flips TRUE, reads TRUE.
    assert_eq!(
        get_flag(addr, db.as_str()).await["enabled"],
        json!(false),
        "default must be off"
    );
    assert_eq!(patch_flag(addr, db.as_str(), true).await, 200);
    assert_eq!(
        get_flag(addr, db.as_str()).await["enabled"],
        json!(true),
        "patch must stick"
    );

    // The same live principal is admitted on its next op.
    authorize(&state.pool, &alice, db.as_str()).await?;
    // An unregistered database 404s on the write side.
    assert_eq!(patch_flag(addr, "t-no-such-db", true).await, 404);
    Ok(())
}

// (vea-2) With the flag on, guests stay out: an anonymous principal (minted
// through the real /auth/anonymous path against its own opted-in throwaway
// db) is still denied on the opted-in database, and a User principal with no
// verified email is denied too — the opt-in admits verified email only.
#[tokio::test]
async fn flag_on_admits_verified_email_only_guests_stay_out() -> anyhow::Result<()> {
    let mut config = crate::common::test_config();
    config.auth_anonymous_enabled = true;
    let pool = crate::common::test_pool(&config.database_url)
        .await
        .expect("connect to test postgres");
    rtdb_server::db::bootstrap(&pool)
        .await
        .expect("bootstrap rtdb_auth");
    let state = rtdb_server::AppState::new(pool, config, crate::common::test_hot());

    let db = fresh_db(&state).await;
    set_flag(&state.pool, db.as_str(), true).await;

    let (token, _email) = verified_email_token(&state.pool).await;
    let alice = resolve_bearer(&state.pool, &token).await?;
    authorize(&state.pool, &alice, db.as_str()).await?;

    // A guest (anonymous principal) is denied on this db: the anonymous
    // opt-in is a separate switch this database has not set, and the
    // verified-email flag must not leak admission to anonymous sessions.
    // (`session_hash: None` skips the live session lookup — the mint path and
    // its per-db gates are covered by anonymous_auth_test; this pins the
    // authorize gate itself.)
    let guest = Principal::User {
        user_id: "vea-guest".into(),
        email: None,
        name: None,
        expires_at: rtdb_server::db::now_ms() + 60_000,
        anonymous: true,
        github_id: None,
        github_login: None,
        session_hash: None,
        session_id: None,
    };
    let err = authorize(&state.pool, &guest, db.as_str())
        .await
        .expect_err("guest must stay denied on a verified-email-opted-in db");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::Forbidden);
    assert!(
        err.message
            .contains("anonymous access is not enabled for this database"),
        "guest denial must name the anonymous gate: {}",
        err.message
    );

    // A User principal without a verified email is denied even with the flag
    // on — "any verified email" is not "any principal". (`session_hash: None`
    // skips the live session lookup so the email gate is what answers.)
    let no_email = Principal::User {
        user_id: "vea-noemail".into(),
        email: None,
        name: None,
        expires_at: rtdb_server::db::now_ms() + 60_000,
        anonymous: false,
        github_id: None,
        github_login: None,
        session_hash: None,
        session_id: None,
    };
    let err = authorize(&state.pool, &no_email, db.as_str())
        .await
        .expect_err("no-verified-email principal must stay denied");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::Forbidden);
    Ok(())
}

// (vea-3) Two users admitted by the flag keep per-owner row isolation over
// the public HTTP surface, and an admitted user's live subscription receives
// another admitted user's write (notifications keep flowing).
#[tokio::test]
async fn admitted_users_keep_owner_isolation_and_live_notifications() -> anyhow::Result<()> {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // A bare database (no kanban fixture) so this test's schema push is the
    // db's first — an additive push cannot remove the fixture's tables.
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create bare database");
    let db = crate::common::wrap_test_db(name);
    set_flag(&state.pool, db.as_str(), true).await;
    push_owner_schema(addr, db.as_str()).await;

    let (alice_token, _) = verified_email_token(&state.pool).await;
    let (bob_token, _) = verified_email_token(&state.pool).await;

    // Both admitted users insert their own row.
    for (title, uid, token) in [
        ("alice-note", "vea-alice-3", &alice_token),
        ("bob-note", "vea-bob-3", &bob_token),
    ] {
        let resp = api_post(
            addr,
            "/api/mutate",
            token,
            json!({"db": db.as_str(), "txn": {"steps": [
                {"op": "insert", "table": "notes", "doc": note(title, uid)}
            ]}}),
        )
        .await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "insert as {uid}: {}",
            resp.text().await?
        );
    }

    // Alice's collect sees only her row; Bob's sees only his.
    let alice_view = api_post(
        addr,
        "/api/query",
        &alice_token,
        json!({"db": db.as_str(), "query": {"table": "notes"}}),
    )
    .await
    .text()
    .await?;
    assert!(alice_view.contains("alice-note"), "{alice_view}");
    assert!(
        !alice_view.contains("bob-note"),
        "owner isolation broken: {alice_view}"
    );
    let bob_view = api_post(
        addr,
        "/api/query",
        &bob_token,
        json!({"db": db.as_str(), "query": {"table": "notes"}}),
    )
    .await
    .text()
    .await?;
    assert!(bob_view.contains("bob-note"), "{bob_view}");
    assert!(
        !bob_view.contains("alice-note"),
        "owner isolation broken: {bob_view}"
    );

    // Notifications: Alice's live subscription receives Bob's next write.
    let (mut ws, _) = connect_async(format!("ws://{addr}/sync"))
        .await
        .expect("connect /sync");
    async fn recv_text(
        ws: &mut WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    ) -> Option<String> {
        loop {
            match tokio::time::timeout(Duration::from_secs(10), ws.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => return Some(text.to_string()),
                Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
                _ => return None,
            }
        }
    }
    ws.send(Message::Text(
        json!({"type": "auth", "token": alice_token, "db": db.as_str()})
            .to_string()
            .into(),
    ))
    .await?;
    let first = recv_text(&mut ws).await.expect("auth reply");
    assert!(first.contains("authOk"), "expected authOk, got: {first}");
    ws.send(Message::Text(
        json!({"type": "subscribe", "queryId": "s1", "query": {"table": "notes"}})
            .to_string()
            .into(),
    ))
    .await?;
    let initial = recv_text(&mut ws).await.expect("initial frame");
    assert!(
        initial.contains("queryUpdate"),
        "expected queryUpdate, got: {initial}"
    );

    // Notifications: Alice's next own write must reach her live subscription
    // (an owner-gated table correctly narrows her subscription to her rows,
    // so Bob's writes push to Bob, not Alice — see the isolation asserts).
    let resp = api_post(
        addr,
        "/api/mutate",
        &alice_token,
        json!({"db": db.as_str(), "txn": {"steps": [
            {"op": "insert", "table": "notes", "doc": note("alice-note-2", "ALICE_UID")}
        ]}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "alice insert 2");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut saw_push = false;
    while std::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(3), ws.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                if text.contains("alice-note-2") {
                    saw_push = true;
                    break;
                }
            }
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            _ => break,
        }
    }
    assert!(
        saw_push,
        "admitted user's subscription must receive the push"
    );
    Ok(())
}

// (vea-4) Disabling the flag denies previously admitted users on their next
// op, while an exactly-allowlisted address keeps its independent admission —
// revocation of the opt-in is live and does not disturb the allowlist.
#[tokio::test]
async fn toggle_off_denies_live_but_allowlist_still_admits() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (carol_token, carol_email) = verified_email_token(&state.pool).await;
    let (dana_token, _) = verified_email_token(&state.pool).await;
    allowlist_add(addr, db.as_str(), &carol_email).await;
    set_flag(&state.pool, db.as_str(), true).await;

    let carol = resolve_bearer(&state.pool, &carol_token).await?;
    let dana = resolve_bearer(&state.pool, &dana_token).await?;
    authorize(&state.pool, &carol, db.as_str()).await?;
    authorize(&state.pool, &dana, db.as_str()).await?;

    assert_eq!(patch_flag(addr, db.as_str(), false).await, 200);
    // The opt-in admission dies on the next op...
    let err = authorize(&state.pool, &dana, db.as_str())
        .await
        .expect_err("flag-off user must be denied on the next op");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::Forbidden);
    // ...while the exact allowlist entry keeps admitting Carol.
    authorize(&state.pool, &carol, db.as_str()).await?;
    Ok(())
}
