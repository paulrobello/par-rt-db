//! RT-016: a NUL character (`\u0000` in JSON, `%00` in a query or path
//! parameter) in any client-supplied string is a 400 `BAD_REQUEST`, never a
//! 500 `INTERNAL`. Postgres cannot store U+0000 in `text` or `jsonb`, so
//! before the fix the driver's rejection went through the `Internal`
//! catch-all and any client could raise server-error alerts at will.

use crate::common::{admin_get, admin_post, fresh_db, spawn_app, test_state};
use anyhow::Context;
use reqwest::StatusCode;
use serde_json::{Value, json};

/// Message when the NUL is found at the database rather than in a JSON body.
const GENERIC: &str = "string contains a NUL character (\\u0000), which cannot be stored";

async fn expect_bad_request(resp: reqwest::Response, what: &str) -> anyhow::Result<Value> {
    let status = resp.status();
    let text = resp.text().await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {text}");
    let body: Value = serde_json::from_str(&text).with_context(|| format!("{what}: {text}"))?;
    assert_eq!(body["code"], "BAD_REQUEST", "{what}: {text}");
    Ok(body)
}

async fn mint_token(addr: std::net::SocketAddr, db: &str) -> String {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "nul-test"}),
    )
    .await;
    let body: Value = resp.json().await.expect("mint-token response");
    body["token"].as_str().expect("token").to_string()
}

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
        .expect("send api request")
}

// JSON bodies are rejected by the `ApiJson` extractor before the handler
// runs, with the offending field named.
#[tokio::test]
async fn nul_in_a_json_body_is_a_400_naming_the_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    for (path, body, field) in [
        (
            "/admin/mint-token",
            json!({"db": db, "name": "a\u{0}b"}),
            "name",
        ),
        (
            "/admin/allowlist",
            json!({"db": db, "action": "add", "email": "a\u{0}b"}),
            "email",
        ),
        (
            "/admin/revoke-token",
            json!({"tokenId": "a\u{0}b"}),
            "tokenId",
        ),
        ("/admin/admins", json!({"email": "a\u{0}b"}), "email"),
    ] {
        let resp = admin_post(addr, path, body).await;
        let body = expect_bad_request(resp, path).await?;
        assert_eq!(body["message"], format!("\"{field}\": {GENERIC}"), "{path}");
    }

    let token = mint_token(addr, &db).await;
    for (doc, expected) in [
        (
            json!({"projectId": "0".repeat(32), "title": "a\u{0}b", "status": "backlog", "order": 1.0}),
            format!("\"txn.steps[0].doc.title\": {GENERIC}"),
        ),
        // A NUL in an object key: the key itself is never echoed.
        (
            json!({"projectId": "0".repeat(32), "title": "ok", "status": "backlog", "order": 1.0, "note": {"k\u{0}": 1}}),
            format!("an object key under \"txn.steps[0].doc.note\": {GENERIC}"),
        ),
    ] {
        let resp = api_post(
            addr,
            "/api/mutate",
            &token,
            json!({"db": db, "txn": {"steps": [{"op": "insert", "table": "workItems", "doc": doc}]}}),
        )
        .await;
        let body = expect_bad_request(resp, "/api/mutate").await?;
        assert_eq!(body["message"], expected, "{expected}");
        assert!(!body["message"].as_str().expect("message").contains('\0'));
    }

    Ok(())
}

// Query and path parameters are not JSON, so they reach the database and are
// classified there by SQLSTATE (22021 text, 22P05 jsonb).
#[tokio::test]
async fn nul_in_a_query_or_path_parameter_is_a_400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    for path in [
        format!("/admin/tokens?db={db}%00x"),
        format!("/admin/dbs/{db}%00x/schema"),
        format!("/admin/dbs/{db}%00x/stats"),
        "/admin/sessions?user=a%00b".to_string(),
    ] {
        let resp = admin_get(addr, &path).await;
        let body = expect_bad_request(resp, &path).await?;
        assert_eq!(body["message"], GENERIC, "{path}");
    }

    // The query DSL binds filter and index values as text parameters. An HTTP
    // `/api/query` body is JSON, so the extractor above catches it first with
    // the field named; the database layer is what a WebSocket frame reaches.
    let schema = state.schemas.get(&state.pool, &db).await?;
    let ctx = rtdb_server::auth::PrincipalCtx::bypass();
    for query in [
        json!({"table": "workItems", "filter": {"op": "eq", "field": "title", "value": "a\u{0}b"}}),
        json!({"table": "workItems", "index": "by_status", "eq": ["\u{0}"], "take": 5}),
    ] {
        let q: rtdb_server::query::Query = serde_json::from_value(query.clone())?;
        let err = rtdb_server::query::execute_query(&state.pool, &db, &schema, &q, &ctx, false)
            .await
            .expect_err("a NUL filter value must be rejected");
        assert_eq!(
            err.code,
            rtdb_server::error::ErrorCode::BadRequest,
            "{query}"
        );
        // RT-012 (landed on main before this shard) rejects these at the DSL
        // bind seams with a specific message naming NUL, not the generic
        // envelope message — the SQLSTATE net stays the fallback for surfaces
        // without an explicit seam.
        assert!(err.message.contains("NUL"), "{query}: {}", err.message);
    }

    // A document reaches Postgres two ways: an indexed field as a `text`
    // column (SQLSTATE 22021) and an unindexed field only inside the `doc`
    // jsonb (22P05). Both must be the same client error.
    for (doc, via) in [
        (
            json!({"name": "a\u{0}b", "status": "active", "tags": [], "updatedAt": 1}),
            "text column",
        ),
        (
            json!({"name": "ok", "description": "a\u{0}b", "status": "active", "tags": [], "updatedAt": 1}),
            "jsonb document",
        ),
    ] {
        let txn = rtdb_server::txn::Transaction {
            steps: vec![rtdb_server::txn::Step::Insert {
                table: "projects".to_string(),
                doc: doc.as_object().expect("object").clone(),
            }],
        };
        let err = rtdb_server::txn::test_support::execute_txn(
            &state.pool,
            &db,
            &schema,
            &txn,
            &ctx,
            None,
        )
        .await
        .expect_err("a NUL in a document must be rejected");
        // RT-012 (landed on main before this shard) rejects a NUL in a doc
        // at validate_doc — SCHEMA_VIOLATION naming the field path — before
        // any bind exists; the SQLSTATE net below stays the fallback for
        // surfaces without an explicit seam.
        assert_eq!(
            err.code,
            rtdb_server::error::ErrorCode::SchemaViolation,
            "{via}: {doc}"
        );
        assert!(err.message.contains("NUL"), "{via}: {doc}: {}", err.message);
    }

    Ok(())
}

// A body that merely *looks* like it holds a NUL — an escaped backslash
// followed by `u0000` — must still be stored as the six literal characters.
#[tokio::test]
async fn an_escaped_backslash_u0000_is_not_a_nul_and_is_stored() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let title = "\\u0000";
    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": db, "txn": {"steps": [{"op": "insert", "table": "workItems", "doc": {
            "projectId": "0".repeat(32), "title": title, "status": "backlog", "order": 1.0
        }}]}}),
    )
    .await;
    let status = resp.status();
    let text = resp.text().await?;
    assert_eq!(status, StatusCode::OK, "{text}");

    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": db, "query": {"table": "workItems", "filter": {"op": "eq", "field": "title", "value": title}}}),
    )
    .await;
    let body: Value = resp.json().await?;
    assert_eq!(body["result"].as_array().expect("results array").len(), 1);

    Ok(())
}
