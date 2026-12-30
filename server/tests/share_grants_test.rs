//! Integration tests for per-row public share grants
//! (`http_api::share`, gated on `RTDB_SHARE_GRANTS_ENABLED`).
//!
//! Positive: an unauthenticated holder of a minted share token reads EXACTLY
//! the granted row, and can mint a signed URL for EXACTLY the granted blob.
//! Negative (criterion 2 of the card): principal-free access to any other row,
//! ownerless-table enumeration, and db-wide minting are all rejected with the
//! same generic failure — invalid token, flag off, wrong row, deleted row,
//! revoked, expired, and blob-less grant are byte-identical envelopes, so the
//! public surface is enumeration-free.

use crate::common::{
    admin_post, fresh_db, spawn_app, test_config, test_hot, test_pool, test_state,
    test_state_with_share_grants,
};
use rtdb_server::{AppState, db, storage};
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

/// The exact generic envelope every unauthenticated rejection must return.
const GENERIC: &str = "{\"code\":\"UNAUTHORIZED\",\"message\":\"invalid share token\"}";

async fn assert_generic(resp: reqwest::Response) {
    assert_eq!(resp.status(), 401);
    let body = resp.text().await.expect("body");
    assert_eq!(body, GENERIC, "every rejection must be byte-identical");
}

/// Mint a machine token authorized for `db`.
async fn mint_token(addr: SocketAddr, db: &str) -> String {
    let resp = admin_post(addr, "/admin/mint-token", json!({ "db": db, "name": "t" })).await;
    let body: serde_json::Value = resp.json().await.expect("mint-token");
    body["token"].as_str().expect("token").to_string()
}

/// Insert a projects row and return its id.
async fn insert_project(addr: SocketAddr, db: &str, token: &str, name: &str) -> String {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {token}"))
        .json(
            &json!({"db": db, "txn": {"steps": [{"op": "insert", "table": "projects", "doc": {
                "name": name,
                "description": "payload",
                "status": "active",
                "tags": [],
                "updatedAt": 1.0
            }}]}}),
        )
        .send()
        .await
        .expect("insert");
    assert_eq!(resp.status(), 200, "insert must succeed");
    let body: serde_json::Value = resp.json().await.expect("body");
    body["results"][0]["id"].as_str().expect("id").to_string()
}

/// Mint a share grant over HTTP and return the token.
async fn mint_grant(
    addr: SocketAddr,
    db: &str,
    token: &str,
    body: serde_json::Value,
) -> serde_json::Value {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db}/share-grants"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&body)
        .send()
        .await
        .expect("mint grant");
    assert_eq!(resp.status(), 200, "grant mint must succeed: {:?}", body);
    resp.json().await.expect("grant body")
}

/// Seed a blob directly and return its id + bytes. `tag` must differ between
/// calls — blob ids are content-addressed, so identical bytes yield one id.
async fn seed_blob(state: &Arc<AppState>, db: &str, tag: &[u8]) -> (String, Vec<u8>) {
    let bytes = [b"share grant payload: ", tag].concat();
    let sha = storage::sha256_hex_bytes(&bytes);
    let id = storage::put(
        &state.pool,
        db,
        &sha,
        bytes.len() as i64,
        Some("text/plain"),
        None,
        &bytes,
    )
    .await
    .expect("seed blob");
    (id, bytes)
}

// --- Criterion 1: the token grants exactly the row/blob ---

#[tokio::test]
async fn share_grant_read_returns_exactly_the_granted_row() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id_a = insert_project(addr, &db, &token, "row-a").await;
    let _id_b = insert_project(addr, &db, &token, "row-b").await;

    let grant = mint_grant(addr, &db, &token, json!({"table": "projects", "id": id_a})).await;
    let share = grant["token"].as_str().expect("token");

    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(resp.status(), 200);
    let doc: serde_json::Value = resp.json().await?;
    assert_eq!(doc["name"], "row-a");
    assert_eq!(doc["_id"], id_a.as_str());
    // The response is the granted row only — row-b's content never appears.
    assert!(doc.to_string().find("row-b").is_none());
    Ok(())
}

#[tokio::test]
async fn share_signed_url_mints_for_exactly_the_granted_blob() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let (blob_a, bytes) = seed_blob(&state, &db, b"a").await;
    let blob_b = seed_blob(&state, &db, b"b").await.0;
    let id = insert_project(addr, &db, &token, "with-blob").await;

    let grant = mint_grant(
        addr,
        &db,
        &token,
        json!({"table": "projects", "id": id, "blobId": blob_a}),
    )
    .await;
    let share = grant["token"].as_str().expect("token");

    let resp = reqwest::get(format!("http://{addr}/share/{share}/signed-url")).await?;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await?;
    let url = body["url"].as_str().expect("url").to_string();
    assert!(url.contains(blob_a.as_str()), "signed for blob_a: {url}");
    assert!(!url.contains(blob_b.as_str()));
    let path = &url[url.find("/storage/").expect("path")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);

    // The signature is bound to blob_a: replaying it against blob_b's id is a
    // cross-blob rejection (existing signed-URL binding, proven here for the
    // share-minted signature).
    let exp = body["expiresAt"].as_i64().expect("exp");
    let sig = url.rsplit("sig=").next().expect("sig").to_string();
    let cross = reqwest::get(format!(
        "http://{addr}/storage/{blob_b}?exp={exp}&sig={sig}"
    ))
    .await?;
    assert_eq!(
        cross.status(),
        403,
        "blob_a's signature must not serve blob_b"
    );
    Ok(())
}

// --- Criterion 2: the negatives are each rejected, indistinguishably ---

#[tokio::test]
async fn flag_off_rejects_mint_and_reads_generic() -> anyhow::Result<()> {
    let state = test_state().await; // share_grants_enabled = false (the default)
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;

    let mint = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db}/share-grants"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"table": "projects", "id": "whatever"}))
        .send()
        .await?;
    assert_eq!(mint.status(), 403, "mint is Forbidden with the flag off");

    // A perfectly valid-looking token reads as the generic rejection — the
    // flag state is not observable through the public surface.
    let read = reqwest::get(format!("http://{addr}/share/{}", "a".repeat(64))).await?;
    assert_generic(read).await;
    Ok(())
}

#[tokio::test]
async fn rejections_are_indistinguishable_no_enumeration_oracle() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "row").await;
    let grant = mint_grant(addr, &db, &token, json!({"table": "projects", "id": id})).await;
    let share = grant["token"].as_str().expect("token").to_string();

    // Sanity: the valid token reads its row (200) — the shapes below must all
    // collapse to the SAME envelope.
    let ok = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(ok.status(), 200);

    // Collect status+body for every failure shape.
    let mut shapes: Vec<(u16, String)> = Vec::new();
    for path in [
        format!("/share/{}", "0".repeat(64)), // unknown 64-hex token
        "/share/short-garbage".to_string(),   // malformed token
    ] {
        let resp = reqwest::get(format!("http://{addr}{path}")).await?;
        shapes.push((resp.status().as_u16(), resp.text().await?));
    }
    // Flag-off state, valid token: same envelope.
    let off_state = test_state().await;
    let off_addr = spawn_app(off_state.clone()).await;
    let resp = reqwest::get(format!("http://{off_addr}/share/{share}")).await?;
    shapes.push((resp.status().as_u16(), resp.text().await?));

    let expected = (401u16, GENERIC.to_string());
    assert!(
        shapes.iter().all(|s| *s == expected),
        "all rejections must be byte-identical: {shapes:?}"
    );
    Ok(())
}

#[tokio::test]
async fn grant_scopes_to_one_row_other_rows_and_enumeration_rejected() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id_a = insert_project(addr, &db, &token, "row-a").await;
    let _id_b = insert_project(addr, &db, &token, "row-b").await;
    let grant = mint_grant(addr, &db, &token, json!({"table": "projects", "id": id_a})).await;
    let share = grant["token"].as_str().expect("token").to_string();

    // Sanity: the granted row reads.
    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(resp.status(), 200);

    // Delete the granted row: the token must NOT fall back to table-level
    // access — row-b still exists in the same ownerless table, and the token
    // reaches it no more than it reached any other row before.
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"db": db, "txn": {"steps": [{"op": "delete", "table": "projects", "id": id_a}]}}))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);

    // Enumeration attempts (unknown 64-hex tokens) and the scoped-out grant
    // are the same generic rejection — an ownerless table exposes nothing to
    // a tokenless caller.
    let mut shapes: Vec<(u16, String)> = Vec::new();
    for path in [
        format!("/share/{share}"),            // granted row deleted
        format!("/share/{}", "f".repeat(64)), // unknown token
        format!("/share/{}", "0".repeat(64)), // unknown token
    ] {
        let resp = reqwest::get(format!("http://{addr}{path}")).await?;
        shapes.push((resp.status().as_u16(), resp.text().await?));
    }
    let expected = (401u16, GENERIC.to_string());
    assert!(
        shapes.iter().all(|s| *s == expected),
        "scoped-out grant and enumeration attempts must be identical: {shapes:?}"
    );
    Ok(())
}

#[tokio::test]
async fn blobless_grant_rejects_db_wide_minting() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    seed_blob(&state, &db, b"unused").await;
    let id = insert_project(addr, &db, &token, "no-blob").await;
    let grant = mint_grant(addr, &db, &token, json!({"table": "projects", "id": id})).await;
    let share = grant["token"].as_str().expect("token").to_string();

    // A grant without blobId cannot mint ANY blob URL — db-wide minting is
    // rejected with the same generic envelope as an invalid token.
    let resp = reqwest::get(format!("http://{addr}/share/{share}/signed-url")).await?;
    assert_generic(resp).await;
    Ok(())
}

#[tokio::test]
async fn revoked_grant_reads_as_generic_rejection() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "row").await;
    let grant = mint_grant(addr, &db, &token, json!({"table": "projects", "id": id})).await;
    let share = grant["token"].as_str().expect("token").to_string();

    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(resp.status(), 200);

    // Revoke (machine token authorized for this db).
    let resp = reqwest::Client::new()
        .delete(format!("http://{addr}/api/db/{db}/share-grants/{share}"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);

    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_generic(resp).await;

    // Idempotent second revoke.
    let resp = reqwest::Client::new()
        .delete(format!("http://{addr}/api/db/{db}/share-grants/{share}"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    Ok(())
}

#[tokio::test]
async fn expired_grant_reads_as_generic_rejection() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "row").await;
    let grant = mint_grant(
        addr,
        &db,
        &token,
        json!({"table": "projects", "id": id, "ttlSeconds": 1}),
    )
    .await;
    let share = grant["token"].as_str().expect("token").to_string();

    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(resp.status(), 200);
    let ok = crate::common::wait_until(Duration::from_secs(5), || async {
        matches!(
            reqwest::get(format!("http://{addr}/share/{share}"))
                .await
                .map(|r| r.status() == reqwest::StatusCode::UNAUTHORIZED),
            Ok(true)
        )
    })
    .await;
    assert!(ok, "grant must expire to the generic rejection within 5s");
    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_generic(resp).await;
    Ok(())
}

// --- Mint authorization ---

#[tokio::test]
async fn mint_requires_db_authorization() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db_a = fresh_db(&state).await;
    let db_b = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token_a = mint_token(addr, &db_a).await;
    let token_b = mint_token(addr, &db_b).await;
    let id_a = insert_project(addr, &db_a, &token_a, "row").await;

    // No bearer → 401.
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db_a}/share-grants"))
        .json(&json!({"table": "projects", "id": id_a}))
        .send()
        .await?;
    assert_eq!(resp.status(), 401);

    // A db-B principal cannot mint grants against db-A rows.
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db_a}/share-grants"))
        .header("Authorization", format!("Bearer {token_b}"))
        .json(&json!({"table": "projects", "id": id_a}))
        .send()
        .await?;
    assert_eq!(resp.status(), 403);

    // Unknown table / unknown doc are specific 404s (authed surface).
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db_a}/share-grants"))
        .header("Authorization", format!("Bearer {token_a}"))
        .json(&json!({"table": "nope", "id": id_a}))
        .send()
        .await?;
    assert_eq!(resp.status(), 404);
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db_a}/share-grants"))
        .header("Authorization", format!("Bearer {token_a}"))
        .json(&json!({"table": "projects", "id": "does-not-exist"}))
        .send()
        .await?;
    assert_eq!(resp.status(), 404);
    Ok(())
}

// --- Require-signed-URL interplay ---

// A share-minted signed URL serves under RTDB_STORAGE_REQUIRE_SIGNED_URLS=true
// — the coherent composition: the token grants the doc, the signed URL grants
// the bytes, both single-target capabilities.
#[tokio::test]
async fn share_signed_url_serves_under_require_signed_mode() -> anyhow::Result<()> {
    let mut config = test_config();
    config.storage.share_grants_enabled = true;
    config.storage.require_signed_urls = rtdb_server::config::SignedUrlsScope::All;
    let pool = test_pool(&config.database_url)
        .await
        .expect("connect to test postgres");
    db::bootstrap(&pool).await.expect("bootstrap rtdb_auth");
    let state: Arc<AppState> = AppState::new(pool, config, test_hot());
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let (blob, bytes) = seed_blob(&state, &db, b"require").await;
    let id = insert_project(addr, &db, &token, "row").await;
    let grant = mint_grant(
        addr,
        &db,
        &token,
        json!({"table": "projects", "id": id, "blobId": blob}),
    )
    .await;
    let share = grant["token"].as_str().expect("token").to_string();

    // Doc read is unaffected by the storage flag.
    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(resp.status(), 200);

    // Opaque-id blob fetch is rejected in require mode; the share-minted
    // signed URL serves the granted blob.
    let no_sig = reqwest::get(format!("http://{addr}/storage/{blob}")).await?;
    assert_eq!(no_sig.status(), 403);
    let resp = reqwest::get(format!("http://{addr}/share/{share}/signed-url")).await?;
    assert_eq!(resp.status(), 200);
    let url = resp.json::<serde_json::Value>().await?["url"]
        .as_str()
        .expect("url")
        .to_string();
    let path = &url[url.find("/storage/").expect("path")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

// --- SEC-302: minting needs at least the access the grant confers ---

/// A bare database with an owner-gated `notes` table and an ownerless `public`
/// table, so per-row, table-scope and blob-owner denials are all exercisable.
async fn owner_scoped_db(state: &Arc<AppState>, addr: SocketAddr) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = crate::common::wrap_test_db(name);
    let resp = admin_post(
        addr,
        "/admin/push-schema",
        json!({"db": db.as_str(), "schema": {"tables": {
            "notes": {
                "fields": {"title": {"type": "string"}, "userId": {"type": "string"}},
                "indexes": [{"name": "by_user", "fields": ["userId"]}],
                "ownerField": "userId"
            },
            "public": {"fields": {"title": {"type": "string"}}, "indexes": []}
        }}}),
    )
    .await;
    assert_eq!(resp.status(), 200, "push schema: {:?}", resp.text().await);
    db
}

/// Mints an allowlisted user session for `db`, returning `(bearer, user_id)`.
async fn allowlisted_user(addr: SocketAddr, state: &Arc<AppState>, db: &str) -> (String, String) {
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-s302-{suffix}");
    let email = format!("s302-{suffix}@example.com");
    let bearer = crate::common::mint_user_session(&state.pool, &user_id, &email).await;
    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db, "action": "add", "email": email}),
    )
    .await;
    assert_eq!(resp.status(), 200);
    (bearer, user_id)
}

async fn insert_row(addr: SocketAddr, db: &str, bearer: &str, table: &str) -> String {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {bearer}"))
        .json(&json!({"db": db, "txn": {"steps": [
            {"op": "insert", "table": table, "doc": {"title": "t"}}
        ]}}))
        .send()
        .await
        .expect("insert");
    assert_eq!(resp.status(), 200, "insert must succeed");
    let body: serde_json::Value = resp.json().await.expect("body");
    body["results"][0]["id"].as_str().expect("id").to_string()
}

async fn post_grant(
    addr: SocketAddr,
    db: &str,
    bearer: &str,
    body: serde_json::Value,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db}/share-grants"))
        .header("Authorization", format!("Bearer {bearer}"))
        .json(&body)
        .send()
        .await
        .expect("post grant")
}

async fn grant_count(state: &Arc<AppState>, db: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM rtdb.share_grants WHERE db = $1")
        .bind(db)
        .fetch_one(&state.pool)
        .await
        .unwrap_or(0)
}

#[tokio::test]
async fn sec302_user_cannot_mint_grant_on_another_users_row() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let addr = spawn_app(state.clone()).await;
    let db = owner_scoped_db(&state, addr).await;
    let (bearer_a, _) = allowlisted_user(addr, &state, db.as_str()).await;
    let (bearer_b, _) = allowlisted_user(addr, &state, db.as_str()).await;
    let row_a = insert_row(addr, db.as_str(), &bearer_a, "notes").await;
    let row_b = insert_row(addr, db.as_str(), &bearer_b, "notes").await;

    // B names A's row: a hidden row looks exactly like a missing one.
    let resp = post_grant(
        addr,
        db.as_str(),
        &bearer_b,
        json!({"table": "notes", "id": row_a}),
    )
    .await;
    assert_eq!(resp.status(), 404);
    let hidden = resp.text().await?;
    let missing = post_grant(
        addr,
        db.as_str(),
        &bearer_b,
        json!({"table": "notes", "id": "does-not-exist"}),
    )
    .await;
    assert_eq!(missing.status(), 404);
    assert_eq!(hidden, missing.text().await?, "hidden row == missing row");
    assert_eq!(grant_count(&state, db.as_str()).await, 0, "no grant row");

    // The owner still mints for their own row.
    let resp = post_grant(
        addr,
        db.as_str(),
        &bearer_b,
        json!({"table": "notes", "id": row_b}),
    )
    .await;
    assert_eq!(resp.status(), 200);
    assert_eq!(grant_count(&state, db.as_str()).await, 1);
    Ok(())
}

#[tokio::test]
async fn sec302_table_scoped_token_cannot_mint_for_another_table() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let addr = spawn_app(state.clone()).await;
    let db = owner_scoped_db(&state, addr).await;
    let (bearer_a, _) = allowlisted_user(addr, &state, db.as_str()).await;
    let note = insert_row(addr, db.as_str(), &bearer_a, "notes").await;

    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db.as_str(), "name": "scoped", "tables": ["public"]}),
    )
    .await;
    let body: serde_json::Value = resp.json().await?;
    let scoped = body["token"].as_str().expect("token").to_string();
    let public_row = insert_row(addr, db.as_str(), &scoped, "public").await;

    let resp = post_grant(
        addr,
        db.as_str(),
        &scoped,
        json!({"table": "notes", "id": note}),
    )
    .await;
    assert_eq!(resp.status(), 403);
    assert_eq!(grant_count(&state, db.as_str()).await, 0, "no grant row");

    // In-scope table still mints.
    let resp = post_grant(
        addr,
        db.as_str(),
        &scoped,
        json!({"table": "public", "id": public_row}),
    )
    .await;
    assert_eq!(resp.status(), 200);
    Ok(())
}

#[tokio::test]
async fn sec302_user_cannot_mint_grant_naming_another_users_blob() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let addr = spawn_app(state.clone()).await;
    let db = owner_scoped_db(&state, addr).await;
    let (bearer_a, user_a) = allowlisted_user(addr, &state, db.as_str()).await;
    let (bearer_b, _) = allowlisted_user(addr, &state, db.as_str()).await;
    let row_a = insert_row(addr, db.as_str(), &bearer_a, "notes").await;
    let row_b = insert_row(addr, db.as_str(), &bearer_b, "notes").await;

    let bytes = b"owned by user a".to_vec();
    let blob_a = storage::put(
        &state.pool,
        db.as_str(),
        &storage::sha256_hex_bytes(&bytes),
        bytes.len() as i64,
        Some("text/plain"),
        Some(&user_a),
        &bytes,
    )
    .await?;

    // B has a readable row of their own but names A's blob.
    let resp = post_grant(
        addr,
        db.as_str(),
        &bearer_b,
        json!({"table": "notes", "id": row_b, "blobId": blob_a}),
    )
    .await;
    assert_eq!(resp.status(), 403);
    assert_eq!(grant_count(&state, db.as_str()).await, 0, "no grant row");

    // The blob owner mints for their own row and blob.
    let resp = post_grant(
        addr,
        db.as_str(),
        &bearer_a,
        json!({"table": "notes", "id": row_a, "blobId": blob_a}),
    )
    .await;
    assert_eq!(resp.status(), 200);
    Ok(())
}

// ===== RT-028: a signed URL must not be mintable once the granted row is
// deleted, and a minted URL must not outlive the grant's own expiry
// (adversarial round 1). =====

#[tokio::test]
async fn signed_url_mint_dies_with_row_and_is_clamped_to_grant_expiry() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let doc_id = insert_project(addr, &db, &token, "shared").await;
    let (blob_a, _) = seed_blob(&state, &db, b"rt028-a").await;

    // 60s grant; request a 7-day signed URL.
    let grant = mint_grant(
        addr,
        &db,
        &token,
        serde_json::json!({
            "table": "projects",
            "id": doc_id,
            "blobId": blob_a,
            "ttlSeconds": 60,
        }),
    )
    .await;
    let share = grant["token"].as_str().expect("token").to_string();
    let grant_exp = grant["expiresAt"].as_i64().expect("grant exp");

    let resp = reqwest::get(format!(
        "http://{addr}/share/{share}/signed-url?ttlSeconds=604800"
    ))
    .await?;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await?;
    let url_exp = body["expiresAt"].as_i64().expect("url exp");
    assert!(
        url_exp <= grant_exp,
        "minted URL expiry {url_exp} outlives grant expiry {grant_exp}"
    );

    // Delete the granted row; the mint (and the doc share) must die with it.
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&serde_json::json!({
            "db": db,
            "txn": {"steps": [{"op": "delete", "table": "projects", "id": doc_id}]}
        }))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);

    let resp = reqwest::get(format!("http://{addr}/share/{share}/signed-url")).await?;
    assert_eq!(
        resp.status(),
        401,
        "mint after row delete must be the generic rejection"
    );
    let resp = reqwest::get(format!("http://{addr}/share/{share}")).await?;
    assert_eq!(resp.status(), 401, "doc share after row delete stays 401");
    Ok(())
}

// IMP-013: the public share mint parses `ttlSeconds` exactly like the authed
// mint — a value that is not a whole number is a 400, not a silent default.
#[tokio::test]
async fn share_signed_url_rejects_unparsable_ttl() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let (blob, _) = seed_blob(&state, &db, b"t").await;
    let id = insert_project(addr, &db, &token, "ttl-typo").await;
    let grant = mint_grant(
        addr,
        &db,
        &token,
        json!({"table": "projects", "id": id, "blobId": blob}),
    )
    .await;
    let share = grant["token"].as_str().expect("token");

    let resp = reqwest::get(format!(
        "http://{addr}/share/{share}/signed-url?ttlSeconds=abc"
    ))
    .await?;
    assert_eq!(resp.status(), 400);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    Ok(())
}

// ===== RT-132: a zero/negative grant `ttlSeconds` is a 400 naming the field —
// it used to be silently clamped to a working 1-second grant; a fractional or
// non-numeric value answers the stable whole-number message, never raw serde
// internals. =====

#[tokio::test]
async fn share_grant_rejects_non_positive_ttl() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "ttl-guard").await;

    for ttl in [0i64, -1, i64::MIN] {
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/api/db/{db}/share-grants"))
            .header("Authorization", format!("Bearer {token}"))
            .json(&json!({"table": "projects", "id": id, "ttlSeconds": ttl}))
            .send()
            .await?;
        assert_eq!(resp.status(), 400, "ttlSeconds={ttl} must be rejected");
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "BAD_REQUEST", "ttlSeconds={ttl}");
        let msg = body["message"].as_str().expect("message");
        assert!(
            msg.contains("ttlSeconds must be a positive whole number of seconds"),
            "message must name the field, got: {msg}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn share_grant_fractional_or_string_ttl_is_a_stable_400() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "ttl-typing").await;

    for ttl in [json!(1.5), json!("5")] {
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/api/db/{db}/share-grants"))
            .header("Authorization", format!("Bearer {token}"))
            .json(&json!({"table": "projects", "id": id, "ttlSeconds": ttl}))
            .send()
            .await?;
        assert_eq!(resp.status(), 400, "ttlSeconds={ttl} must be rejected");
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "BAD_REQUEST");
        let msg = body["message"].as_str().expect("message");
        assert!(
            msg.contains("ttlSeconds must be a whole number of seconds"),
            "message must carry the stable contract text, got: {msg}"
        );
        assert!(
            !msg.contains("invalid type"),
            "no serde internals may leak, got: {msg}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn share_grant_huge_ttl_clamps_to_thirty_days() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "ttl-cap").await;

    let now = db::now_ms();
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db}/share-grants"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"table": "projects", "id": id, "ttlSeconds": i64::MAX}))
        .send()
        .await?;
    assert_eq!(resp.status(), 200, "huge ttl is clamped, not rejected");
    let body: serde_json::Value = resp.json().await?;
    let expires_at = body["expiresAt"].as_i64().expect("expiresAt");
    // 30-day cap, with a few seconds of processing slack.
    assert!(
        expires_at - now <= 30 * 24 * 60 * 60 * 1000 + 5_000,
        "expiresAt {expires_at} exceeds the 30-day clamp"
    );
    Ok(())
}

// ===== RT-131: a signed URL minted through a share grant is bounded to a
// five-minute window regardless of the requested `ttlSeconds`, so revoking
// the grant retires previously minted URLs within that window instead of
// letting them serve up to the grant's original expiry. =====

#[tokio::test]
async fn share_signed_url_is_bounded_to_short_window() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let (blob, bytes) = seed_blob(&state, &db, b"rt131").await;
    let id = insert_project(addr, &db, &token, "window").await;
    let grant = mint_grant(
        addr,
        &db,
        &token,
        json!({"table": "projects", "id": id, "blobId": blob}),
    )
    .await;
    let share = grant["token"].as_str().expect("token");

    let before = db::now_ms();
    let resp = reqwest::get(format!(
        "http://{addr}/share/{share}/signed-url?ttlSeconds=604800"
    ))
    .await?;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await?;
    let url_exp = body["expiresAt"].as_i64().expect("url exp");
    // Five minutes plus a few seconds of processing slack; far short of the
    // 7-day ttlSeconds the request asked for.
    assert!(
        url_exp - before <= 300_000 + 5_000,
        "minted URL expiry {url_exp} exceeds the five-minute window"
    );
    assert!(url_exp > before, "expiry must still be in the future");

    // The bounded URL still serves the granted blob under the standard
    // signed-URL verification (no wire-format change). The minted URL points
    // at the configured public_url, which is unset in the test config —
    // rewrite the host to the spawned server, keeping path and query.
    let url = reqwest::Url::parse(body["url"].as_str().expect("url")).expect("parsable url");
    let serving = format!(
        "http://{addr}{}?{}",
        url.path(),
        url.query().expect("signed query")
    );
    let served = reqwest::get(serving).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(
        served.bytes().await?.to_vec(),
        bytes,
        "the bounded URL must serve the exact granted bytes"
    );
    Ok(())
}

// ===== RT-134: the public surface stays enumeration-free when the grant's
// database is deleted — the doc read and the signed-URL mint answer the
// identical generic 401 instead of NOT_FOUND "no schema pushed". =====

#[tokio::test]
async fn share_read_stays_generic_when_db_deleted() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "db-gone").await;
    let (blob, _) = seed_blob(&state, &db, b"rt134").await;
    let grant = mint_grant(
        addr,
        &db,
        &token,
        json!({"table": "projects", "id": id, "blobId": blob}),
    )
    .await;
    let share = grant["token"].as_str().expect("token");

    let resp = admin_post(
        addr,
        "/admin/delete-db",
        json!({"name": &db, "confirm": &db}),
    )
    .await;
    assert_eq!(resp.status(), 200, "delete-db must succeed");

    // Both public routes collapse into the byte-identical generic envelope.
    assert_generic(reqwest::get(format!("http://{addr}/share/{share}")).await?).await;
    assert_generic(reqwest::get(format!("http://{addr}/share/{share}/signed-url")).await?).await;
    Ok(())
}

#[tokio::test]
async fn read_only_token_can_neither_mint_nor_revoke() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let body: serde_json::Value = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": &db, "name": "ro", "readOnly": true}),
    )
    .await
    .json()
    .await?;
    let read_only = body["token"].as_str().expect("token");
    let id = insert_project(addr, &db, &token, "ro").await;
    let target = json!({"table": "projects", "id": id});
    let grant = mint_grant(addr, &db, &token, target.clone()).await;
    let share = grant["token"].as_str().expect("token");

    let client = reqwest::Client::new();
    let base = format!("http://{addr}/api/db/{}/share-grants", db.as_str());
    let mint = client
        .post(&base)
        .bearer_auth(read_only)
        .json(&target)
        .send()
        .await?;
    assert_eq!(mint.status(), 403, "mint");
    let revoke = client
        .delete(format!("{base}/{share}"))
        .bearer_auth(read_only)
        .send()
        .await?;
    assert_eq!(revoke.status(), 403, "revoke");
    assert_eq!(grant_count(&state, &db).await, 1, "the grant stays");
    Ok(())
}

#[tokio::test]
async fn sweep_removes_expired_grants_and_keeps_live_ones() -> anyhow::Result<()> {
    let state = test_state_with_share_grants().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let id = insert_project(addr, &db, &token, "sweep").await;
    let target = json!({"table": "projects", "id": id});
    mint_grant(addr, &db, &token, target.clone()).await;
    let old = mint_grant(addr, &db, &token, target).await;
    let old_hash = db::sha256_hex(old["token"].as_str().expect("token"));
    sqlx::query("UPDATE rtdb.share_grants SET expires_at = 1 WHERE token_hash = $1")
        .bind(&old_hash)
        .execute(&state.pool)
        .await?;

    rtdb_server::http_api::sweep_expired_grants(&state.pool).await?;

    assert_eq!(
        grant_count(&state, &db).await,
        1,
        "only the live grant stays"
    );
    Ok(())
}
