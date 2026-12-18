//! The additive `schema_read` machine-token grant: a token minted with
//! `schemaRead: true` may GET the four admin schema-introspection routes for
//! its own database only, while every other credential and every other admin
//! route stays exactly as before.

use crate::common::{TestDb, admin_get, admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use serde_json::json;
use std::net::SocketAddr;

/// A bare database (no schema push) with RAII cleanup, mirroring
/// `schema_history_test::bare_db`: `fresh_db` pushes the kanban fixture, which
/// this suite does not need.
async fn bare_db(state: &std::sync::Arc<rtdb_server::AppState>) -> TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create bare database");
    wrap_test_db(name)
}

/// POST `/admin/mint-token` as the admin key and return `(tokenId, token)`.
async fn mint(addr: SocketAddr, body: serde_json::Value) -> (String, String) {
    let resp = admin_post(addr, "/admin/mint-token", body).await;
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "mint failed: {:?}",
        resp.text().await
    );
    let minted: serde_json::Value = resp.json().await.expect("parse mint response");
    (
        minted["tokenId"].as_str().expect("tokenId").to_string(),
        minted["token"].as_str().expect("token").to_string(),
    )
}

/// GET `path` with an arbitrary bearer credential.
async fn get_as(addr: SocketAddr, token: &str, path: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(format!("http://{addr}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("send request")
}

async fn push(addr: SocketAddr, db: &str, schema: serde_json::Value) {
    let resp = admin_post(
        addr,
        "/admin/push-schema",
        json!({ "db": db, "schema": schema }),
    )
    .await;
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "push failed: {:?}",
        resp.text().await
    );
}

/// Pushes one tiny table so the db has a live schema and one history version,
/// and returns that version.
async fn seed_schema(addr: SocketAddr, db: &str) -> i64 {
    push(
        addr,
        db,
        json!({ "tables": { "items": { "fields": { "name": { "type": "string" } } } } }),
    )
    .await;
    let resp = admin_get(addr, &format!("/admin/db/{db}/schema/history")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("parse history");
    body["entries"][0]["version"].as_i64().expect("version")
}

#[tokio::test]
async fn schema_read_token_can_read_the_four_schema_routes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let version = seed_schema(addr, &db).await;

    let (token_id, token) = mint(
        addr,
        json!({ "db": db.as_str(), "name": "reader", "schemaRead": true }),
    )
    .await;
    assert!(!token_id.is_empty(), "tokenId returned");

    for path in [
        format!("/admin/dbs/{db}/schema"),
        format!("/admin/db/{db}/schema/json-schema"),
        format!("/admin/db/{db}/schema/history"),
        format!("/admin/db/{db}/schema/history/{version}"),
    ] {
        let resp = get_as(addr, &token, &path).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "schema read of {path} failed: {:?}",
            resp.text().await
        );
    }
    Ok(())
}

#[tokio::test]
async fn default_mint_refuses_schema_reads_and_lists_schema_read_false() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    seed_schema(addr, &db).await;

    let (_, token) = mint(addr, json!({ "db": db.as_str(), "name": "plain" })).await;

    for path in [
        format!("/admin/dbs/{db}/schema"),
        format!("/admin/db/{db}/schema/json-schema"),
        format!("/admin/db/{db}/schema/history"),
    ] {
        let resp = get_as(addr, &token, &path).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "path {path}");
    }

    // The list surface exposes the additive flag and it is `false` by default.
    let resp = admin_get(addr, &format!("/admin/tokens?db={db}")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("parse tokens");
    let row = body["tokens"]
        .as_array()
        .expect("tokens array")
        .iter()
        .find(|t| t["name"] == "plain")
        .expect("minted token listed");
    assert_eq!(row["schemaRead"], json!(false));
    Ok(())
}

#[tokio::test]
async fn list_tokens_reports_schema_read_true_for_granted_tokens() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    mint(
        addr,
        json!({ "db": db.as_str(), "name": "granted", "schemaRead": true }),
    )
    .await;

    let resp = admin_get(addr, &format!("/admin/tokens?db={db}")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("parse tokens");
    let row = body["tokens"]
        .as_array()
        .expect("tokens array")
        .iter()
        .find(|t| t["name"] == "granted")
        .expect("minted token listed");
    assert_eq!(row["schemaRead"], json!(true));
    Ok(())
}

#[tokio::test]
async fn wrong_db_is_denied() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let a = bare_db(&state).await;
    let b = bare_db(&state).await;

    let (_, token) = mint(
        addr,
        json!({ "db": a.as_str(), "name": "a-reader", "schemaRead": true }),
    )
    .await;

    let resp = get_as(addr, &token, &format!("/admin/dbs/{b}/schema")).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = resp.json().await.expect("error envelope");
    assert_eq!(body["code"], json!("FORBIDDEN"));
    Ok(())
}

#[tokio::test]
async fn expired_token_is_denied() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    // Minting refuses a past `expiresAt`, so the token is aged in place.
    let (token_id, token) = mint(
        addr,
        json!({ "db": db.as_str(), "name": "stale", "schemaRead": true }),
    )
    .await;
    sqlx::query("UPDATE rtdb_auth.machine_tokens SET expires_at = 1 WHERE id = $1")
        .bind(&token_id)
        .execute(&state.pool)
        .await?;

    let resp = get_as(addr, &token, &format!("/admin/dbs/{db}/schema")).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn revoked_token_is_denied() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    let (token_id, token) = mint(
        addr,
        json!({ "db": db.as_str(), "name": "doomed", "schemaRead": true }),
    )
    .await;
    let resp = admin_post(addr, "/admin/revoke-token", json!({ "tokenId": token_id })).await;
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = get_as(addr, &token, &format!("/admin/dbs/{db}/schema")).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn host_restricted_token_is_denied() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    let (_, token) = mint(
        addr,
        json!({
            "db": db.as_str(),
            "name": "restricted",
            "schemaRead": true,
            "hostCapability": { "type": "parMeshV1", "host": "schemahost1" }
        }),
    )
    .await;

    let resp = get_as(addr, &token, &format!("/admin/dbs/{db}/schema")).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test]
async fn schema_read_token_has_no_write_or_admin_privilege() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    let (_, token) = mint(
        addr,
        json!({ "db": db.as_str(), "name": "least", "schemaRead": true }),
    )
    .await;

    // Other admin routes (reads AND writes) stay closed to the token.
    for (method, path, body) in [
        (
            "post",
            "/admin/push-schema".to_string(),
            json!({ "db": db.as_str(), "schema": { "tables": {} } }),
        ),
        (
            "post",
            format!("/admin/db/{db}/mutate"),
            json!({ "db": db.as_str(), "steps": [] }),
        ),
        ("get", "/admin/dbs".to_string(), json!(null)),
        ("get", format!("/admin/tokens?db={db}"), json!(null)),
        ("get", "/admin/config".to_string(), json!(null)),
    ] {
        let resp = match method {
            "post" => reqwest::Client::new()
                .post(format!("http://{addr}{path}"))
                .header("Authorization", format!("Bearer {token}"))
                .json(&body)
                .send()
                .await
                .expect("send request"),
            _ => get_as(addr, &token, &path).await,
        };
        assert_ne!(
            resp.status(),
            StatusCode::OK,
            "{method} {path} must not succeed for a schema-read token"
        );
    }

    // And the schema routes themselves are GET-only.
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/admin/dbs/{db}/schema"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({}))
        .send()
        .await
        .expect("send request");
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    Ok(())
}

#[tokio::test]
async fn admin_credentials_keep_full_behavior() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let version = seed_schema(addr, &db).await;

    for path in [
        format!("/admin/dbs/{db}/schema"),
        format!("/admin/db/{db}/schema/json-schema"),
        format!("/admin/db/{db}/schema/history"),
        format!("/admin/db/{db}/schema/history/{version}"),
    ] {
        let resp = admin_get(addr, &path).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "admin read of {path} failed: {:?}",
            resp.text().await
        );
    }

    // The admin-only preview route on the same subtree is untouched.
    let resp = admin_post(
        addr,
        &format!("/admin/db/{db}/schema/preview"),
        json!({ "db": db.as_str(), "schema": { "tables": {} } }),
    )
    .await;
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "preview failed: {:?}",
        resp.text().await
    );
    Ok(())
}

/// SEC-106 regression guard: an authenticated cookie-mode admin request to a
/// schema-read route without the nonce cookie still gets the self-heal
/// `rtdb-admin-csrf` Set-Cookie on the success response, exactly as on every
/// other admin route via `require_admin_mw`. A bearer-authenticated request
/// (non-browser) must NOT get the heal. The session row is a test-only
/// fixture via the same server helper `/admin/login` uses; no live credential
/// is generated.
#[tokio::test]
async fn cookie_admin_session_gets_csrf_heal_on_schema_read() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    let session = rtdb_server::auth::session::create_admin_session(&state.pool, 1).await?;
    // A 200 from the route needs a pushed schema; seed one so the handler's
    // no-schema 404 cannot mask the gate under test.
    seed_schema(addr, &db).await;

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/admin/dbs/{db}/schema"))
        .header("Cookie", format!("rtdb_session={session}"))
        .send()
        .await
        .expect("send cookie-mode request");
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "cookie-mode schema read failed: {:?}",
        resp.text().await
    );
    let healed = resp
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .any(|v| v.to_str().unwrap_or("").starts_with("rtdb-admin-csrf="));
    assert!(healed, "expected a rtdb-admin-csrf heal Set-Cookie");

    // Bearer mode skips the heal (non-browser, non-ambient credential).
    let resp = admin_get(addr, &format!("/admin/dbs/{db}/schema")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers().get(reqwest::header::SET_COOKIE).is_none(),
        "bearer-mode request must not mint a heal cookie"
    );
    Ok(())
}

/// Percent-encoded database names must compare against the decoded token scope.
#[tokio::test]
async fn percent_encoded_db_path_matches_token_scope() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;

    let (_, token) = mint(
        addr,
        json!({ "db": db.as_str(), "name": "encoded", "schemaRead": true }),
    )
    .await;

    // Seed a schema so the route answers 200 instead of the no-schema 404.
    seed_schema(addr, &db).await;

    // Fully percent-encode the db segment (as a client that escapes path
    // segments would) and assert the decoded scope still matches.
    let encoded_db = db
        .as_str()
        .bytes()
        .map(|b| format!("%{b:02X}"))
        .collect::<String>();
    let resp = get_as(addr, &token, &format!("/admin/dbs/{encoded_db}/schema")).await;
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "fully percent-encoded db path failed: {:?}",
        resp.text().await
    );
    Ok(())
}
