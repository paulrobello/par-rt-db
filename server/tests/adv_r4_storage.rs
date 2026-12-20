//! Round-4 adversarial fixes, storage/auth slice: RT-131 (revoking a share
//! grant revokes URLs minted from it), RT-173 (`POST /auth/anonymous` is
//! gated by the per-db anonymous-access toggle and names a real database),
//! and the `drop_database` share-grant hygiene.

use crate::common::{
    connect_and_bootstrap, fresh_db, spawn_app, test_config, test_hot, test_state_with_share_grants,
};
use rtdb_server::AppState;
use rtdb_server::db;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;

/// An app with share grants + the anonymous boot gate on, sharing one state
/// for the RT-173 tests (the boot gate must be on or the mint 403s before the
/// per-db gate is even reachable).
async fn spawn_with_anon_and_share_grants() -> anyhow::Result<(Arc<AppState>, SocketAddr)> {
    let mut config = test_config();
    config.auth_anonymous_enabled = true;
    config.storage.share_grants_enabled = true;
    let pool = connect_and_bootstrap(&config.database_url).await?;
    let state = AppState::new(pool, config, test_hot());
    let addr = spawn_app(state.clone()).await;
    Ok((state, addr))
}

/// An app with share grants on, anonymous off (RT-131 + hygiene tests).
async fn spawn_with_share_grants() -> anyhow::Result<(Arc<AppState>, SocketAddr)> {
    let state = test_state_with_share_grants().await;
    let addr = spawn_app(state.clone()).await;
    Ok((state, addr))
}

async fn mint_token(addr: SocketAddr, db: &str) -> String {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/admin/mint-token"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({"db": db, "name": "t"}))
        .send()
        .await
        .expect("mint-token");
    assert_eq!(resp.status(), 200, "mint-token must succeed");
    resp.json::<serde_json::Value>()
        .await
        .expect("mint-token body")["token"]
        .as_str()
        .expect("token")
        .to_string()
}

async fn insert_project(addr: SocketAddr, db: &str, token: &str, name: &str) -> String {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"db": db, "txn": {"steps": [{"op": "insert", "table": "projects", "doc": {
            "name": name, "description": "payload", "status": "active", "tags": [], "updatedAt": 1.0
        }}]}}))
        .send()
        .await
        .expect("insert");
    assert_eq!(resp.status(), 200, "insert must succeed");
    resp.json::<serde_json::Value>().await.expect("body")["results"][0]["id"]
        .as_str()
        .expect("id")
        .to_string()
}

/// Upload a blob over HTTP and return its id + bytes (`tag` must differ
/// between calls — blob ids are content-addressed).
async fn upload_blob(addr: SocketAddr, db: &str, token: &str, tag: &[u8]) -> (String, Vec<u8>) {
    let bytes = [b"rt4 storage payload: ", tag].concat();
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "text/plain")
        .body(bytes.clone())
        .send()
        .await
        .expect("upload");
    assert_eq!(resp.status(), 200, "upload must succeed");
    let id = resp.json::<serde_json::Value>().await.expect("body")["id"]
        .as_str()
        .expect("id")
        .to_string();
    (id, bytes)
}

async fn mint_share_grant(
    addr: SocketAddr,
    db: &str,
    token: &str,
    doc_id: &str,
    blob_id: &str,
) -> String {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/db/{db}/share-grants"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"table": "projects", "id": doc_id, "blobId": blob_id}))
        .send()
        .await
        .expect("mint grant");
    assert_eq!(resp.status(), 200, "grant mint must succeed");
    resp.json::<serde_json::Value>().await.expect("grant body")["token"]
        .as_str()
        .expect("token")
        .to_string()
}

/// Mint the share signed URL and split it into (path, query) at `/storage/`.
async fn mint_share_signed_url(addr: SocketAddr, share: &str, ttl: &str) -> String {
    let resp = reqwest::get(format!(
        "http://{addr}/share/{share}/signed-url?ttlSeconds={ttl}"
    ))
    .await
    .expect("mint share signed url");
    assert_eq!(resp.status(), 200, "signed-url mint must succeed");
    let url = resp.json::<serde_json::Value>().await.expect("body")["url"]
        .as_str()
        .expect("url")
        .to_string();
    url[url.find("/storage/").expect("storage path in url")..].to_string()
}

// --- RT-131: revoking the grant revokes the URLs minted from it ---

#[tokio::test]
async fn rt131_revoked_grant_rejects_its_minted_url_and_standalone_urls_survive()
-> anyhow::Result<()> {
    let (state, addr) = spawn_with_share_grants().await?;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let doc_id = insert_project(addr, db.as_str(), &token, "revoked-row").await;
    let (blob, bytes) = upload_blob(addr, db.as_str(), &token, b"one").await;
    let share = mint_share_grant(addr, db.as_str(), &token, &doc_id, &blob).await;

    let path = mint_share_signed_url(addr, &share, "604800").await;
    // The URL carries the authenticated grant reference.
    assert!(
        path.contains("&g="),
        "share-minted url must carry g=: {path}"
    );

    // A standalone (authed) mint for the same blob, for the unaffected check.
    let standalone = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{blob}/signed-url?ttlSeconds=3600"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(standalone.status(), 200, "standalone mint must succeed");
    let standalone_url = standalone.json::<serde_json::Value>().await?["url"]
        .as_str()
        .expect("url")
        .to_string();
    let standalone_path = standalone_url[standalone_url
        .find("/storage/")
        .expect("storage path in url")..]
        .to_string();

    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200, "pre-revoke URL serves");
    assert_eq!(served.bytes().await?, bytes);

    // Revoke the grant: the share-minted URL dies immediately, while the
    // standalone blob URL (no grant reference) keeps serving.
    let revoke = reqwest::Client::new()
        .delete(format!("http://{addr}/api/db/{db}/share-grants/{share}"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(revoke.status(), 200, "revoke must succeed");

    let after = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(after.status(), 403, "revoked grant's URL must be rejected");
    let body: serde_json::Value = after.json().await?;
    assert_eq!(body["code"], "FORBIDDEN");

    let standalone_served = reqwest::get(format!("http://{addr}{standalone_path}")).await?;
    assert_eq!(
        standalone_served.status(),
        200,
        "standalone blob URL must be unaffected"
    );
    Ok(())
}

#[tokio::test]
async fn rt131_stripping_the_grant_reference_breaks_the_signature() -> anyhow::Result<()> {
    let (state, addr) = spawn_with_share_grants().await?;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let doc_id = insert_project(addr, db.as_str(), &token, "strip-row").await;
    let (blob, _bytes) = upload_blob(addr, db.as_str(), &token, b"two").await;
    let share = mint_share_grant(addr, db.as_str(), &token, &doc_id, &blob).await;
    let path = mint_share_signed_url(addr, &share, "3600").await;

    // The signature covers the grant reference, so a URL with `g` stripped
    // fails verification instead of falling back to a plain fetch.
    let stripped = match path.find("&g=") {
        Some(i) => &path[..i],
        None => panic!("no g param in {path}"),
    };
    let resp = reqwest::get(format!("http://{addr}{stripped}")).await?;
    assert_eq!(resp.status(), 403, "stripped URL must not serve");
    Ok(())
}

// --- RT-173: the mint is gated by the per-db anonymous-access toggle ---

#[tokio::test]
async fn rt173_anon_mint_gated_by_the_per_db_toggle() -> anyhow::Result<()> {
    let (state, addr) = spawn_with_anon_and_share_grants().await?;
    let db = fresh_db(&state).await;
    let client = reqwest::Client::new();

    // Default off: the mint is refused with the data-plane message, and no
    // token is minted (the handler short-circuits before any insert).
    let denied = client
        .post(format!("http://{addr}/auth/anonymous"))
        .json(&json!({"db": db.as_str()}))
        .send()
        .await?;
    assert_eq!(denied.status(), 403, "toggle-off mint must be 403");
    let body = denied.text().await?;
    assert_eq!(
        body,
        "{\"code\":\"FORBIDDEN\",\"message\":\"anonymous access is not enabled for this database\"}"
    );
    assert!(!body.contains("token"), "no token may be minted");

    // Operator flip: the mint now succeeds.
    let patch = client
        .patch(format!("http://{addr}/admin/db/{db}/anonymous-access"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({"enabled": true}))
        .send()
        .await?;
    assert_eq!(patch.status(), 200, "toggle patch must succeed");
    let ok = client
        .post(format!("http://{addr}/auth/anonymous"))
        .json(&json!({"db": db.as_str()}))
        .send()
        .await?;
    assert_eq!(ok.status(), 200, "toggle-on mint must succeed");
    let ok_body: serde_json::Value = ok.json().await?;
    assert!(
        ok_body["token"].as_str().is_some(),
        "token minted for an opted-in db"
    );
    Ok(())
}

#[tokio::test]
async fn rt173_anon_mint_unknown_or_missing_db_is_refused() -> anyhow::Result<()> {
    let (_state, addr) = spawn_with_anon_and_share_grants().await?;
    let client = reqwest::Client::new();

    let unknown = client
        .post(format!("http://{addr}/auth/anonymous"))
        .json(&json!({"db": "no-such-db-rt173"}))
        .send()
        .await?;
    assert_eq!(unknown.status(), 403, "unknown db must be 403");

    let missing = client
        .post(format!("http://{addr}/auth/anonymous"))
        .json(&json!({}))
        .send()
        .await?;
    assert_eq!(missing.status(), 403, "missing db must be 403");
    Ok(())
}

// --- Hygiene: dropping a database deletes its share-grant rows ---

#[tokio::test]
async fn drop_database_deletes_that_dbs_share_grant_rows() -> anyhow::Result<()> {
    let (state, addr) = spawn_with_share_grants().await?;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let doc_id = insert_project(addr, db.as_str(), &token, "drop-row").await;
    let (blob, _bytes) = upload_blob(addr, db.as_str(), &token, b"three").await;
    let _share = mint_share_grant(addr, db.as_str(), &token, &doc_id, &blob).await;

    // A grant row for ANOTHER database must survive the drop.
    sqlx::query(
        "INSERT INTO rtdb.share_grants (token_hash, db, table_name, doc_id, blob_id, expires_at)
         VALUES ('rt4-hygiene-other-db-hash', 'rt4-hygiene-survivor', 'projects', 'doc', NULL, 9999999999999)",
    )
    .execute(&state.pool)
    .await?;

    db::drop_database(&state.pool, db.as_str()).await?;

    let dropped: (i64,) = sqlx::query_as("SELECT count(*) FROM rtdb.share_grants WHERE db = $1")
        .bind(db.as_str())
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(dropped.0, 0, "dropped db must leave zero grant rows");

    let survivor: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM rtdb.share_grants WHERE token_hash = 'rt4-hygiene-other-db-hash'",
    )
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(survivor.0, 1, "other dbs' grants must survive");
    // Clean up the synthetic survivor row.
    sqlx::query("DELETE FROM rtdb.share_grants WHERE token_hash = 'rt4-hygiene-other-db-hash'")
        .execute(&state.pool)
        .await?;
    Ok(())
}
