//! Regression tests from adversarial round 3 (build 72b17a36): the data group.
//! One module of the single server integration-test binary (see main.rs).

use std::collections::BTreeMap;
use std::net::SocketAddr;

use crate::common::{admin_post, fresh_db, spawn_app, test_state, wrap_test_db};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::ddl::push_schema;
use rtdb_server::error::ErrorCode;
use rtdb_server::schema::{FieldType, IndexDef, SchemaDef, TableDef};
use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{Step, Transaction};
use serde_json::{Value, json};

async fn api_post(addr: SocketAddr, path: &str, token: &str, body: Value) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&body)
        .send()
        .await
        .expect("send api request")
}

async fn mint_token(addr: SocketAddr, db: &str) -> (String, String) {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "adv-r3-data"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("mint-token json");
    (
        body["tokenId"].as_str().expect("tokenId").to_string(),
        body["token"].as_str().expect("token").to_string(),
    )
}

fn work_item_txn(order: Value) -> Value {
    json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
        "projectId": "0".repeat(32),
        "title": "item",
        "status": "backlog",
        "order": order,
        "completedAt": null
    }}]})
}

async fn work_item_count(addr: SocketAddr, db: &str, token: &str) -> usize {
    let resp = api_post(
        addr,
        "/api/query",
        token,
        json!({"db": db, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("query json");
    body["result"].as_array().expect("result array").len()
}

// RT-058: a 3000-char idempotencyKey used to reach Postgres, whose btree
// index rejected the row and answered 500 INTERNAL. It is a client error.
#[tokio::test]
async fn rt058_oversized_idempotency_key_is_a_bad_request_on_mutate() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &db).await;

    let long_key: String = (0..3000)
        .map(|i| char::from(b"0123456789abcdef"[(i * 7 + i / 3) % 16]))
        .collect();
    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": db.as_str(), "idempotencyKey": long_key, "txn": work_item_txn(json!(1.0))}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("BAD_REQUEST"));
    let message = body["message"].as_str().expect("message");
    assert!(message.contains("idempotencyKey"), "got: {message}");
    assert!(message.len() < 200, "message must not echo the key");
    assert_eq!(work_item_count(addr, &db, &token).await, 0);

    // The bound is inclusive: a key of exactly the maximum is accepted.
    let max_key = "k".repeat(rtdb_server::txn::MAX_IDEMPOTENCY_KEY_BYTES);
    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": db.as_str(), "idempotencyKey": max_key, "txn": work_item_txn(json!(1.0))}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn rt058_oversized_idempotency_key_fails_only_its_batch_entry() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &db).await;

    let resp = api_post(
        addr,
        "/api/mutate-batch",
        &token,
        json!({"db": db.as_str(), "txns": [
            {"txn": work_item_txn(json!(1.0)), "idempotencyKey": "x".repeat(3000)},
            {"txn": work_item_txn(json!(2.0)), "idempotencyKey": "short"}
        ]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    let results = body["results"].as_array().expect("results");
    assert_eq!(results[0]["ok"], json!(false));
    assert_eq!(results[0]["error"]["code"], json!("BAD_REQUEST"));
    assert_eq!(results[1]["ok"], json!(true));
    assert_eq!(work_item_count(addr, &db, &token).await, 1);
    Ok(())
}

// RT-058: the bound lives in the committer arm, so the WebSocket transport
// and every other caller of `Committers::mutate` share it.
#[tokio::test]
async fn rt058_committer_rejects_oversized_idempotency_key() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let txn: Transaction = serde_json::from_value(work_item_txn(json!(1.0)))?;

    let err = state
        .realtime
        .committers
        .mutate(&db, Some("z".repeat(3000)), txn, PrincipalCtx::bypass())
        .await
        .expect_err("a 3000-byte key must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest, "got: {err}");
    Ok(())
}

// IMP-016: the mismatch message names only the caller's key (escaped and
// cut), never the principal-scoped identity tuple or a token id.
#[tokio::test]
async fn imp016_mismatch_message_has_no_token_id_and_truncates_the_key() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_id, token) = mint_token(addr, &db).await;

    let key = format!("\u{1b}{}", "k".repeat(200));
    let first = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": db.as_str(), "idempotencyKey": key, "txn": work_item_txn(json!(1.0))}),
    )
    .await;
    assert_eq!(first.status(), reqwest::StatusCode::OK);

    let other = json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
        "projectId": "0".repeat(32),
        "title": "different",
        "status": "backlog",
        "order": 1.0,
        "completedAt": null
    }}]});
    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": db.as_str(), "idempotencyKey": key, "txn": other}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("IDEMPOTENCY_MISMATCH"));
    let message = body["message"].as_str().expect("message");
    assert!(!message.contains(&token_id), "token id leaked: {message}");
    assert!(!message.contains('['), "scope tuple leaked: {message}");
    assert!(!message.contains('\u{1b}'), "raw control char: {message}");
    assert!(message.len() < 200, "key not cut: {} bytes", message.len());
    assert!(message.contains("\\u{1b}kkkk"), "names the key: {message}");
    Ok(())
}

// IMP-016: `1` and `1.0` are the same payload, so a retry that re-serializes
// a number replays instead of answering a mismatch. A truly different value
// still mismatches.
#[tokio::test]
async fn imp016_numerically_equal_payloads_replay() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &db).await;

    let send = |order: Value| {
        let token = token.clone();
        let db = db.as_str().to_string();
        async move {
            api_post(
                addr,
                "/api/mutate",
                &token,
                json!({"db": db, "idempotencyKey": "num-key", "txn": work_item_txn(order)}),
            )
            .await
        }
    };

    let first = send(json!(1.0)).await;
    assert_eq!(first.status(), reqwest::StatusCode::OK);
    let first_body: Value = first.json().await?;

    let replay = send(json!(1)).await;
    assert_eq!(replay.status(), reqwest::StatusCode::OK);
    let replay_body: Value = replay.json().await?;
    assert_eq!(replay_body, first_body);
    assert_eq!(work_item_count(addr, &db, &token).await, 1);

    let changed = send(json!(2)).await;
    assert_eq!(changed.status(), reqwest::StatusCode::CONFLICT);
    let body: Value = changed.json().await?;
    assert_eq!(body["code"], json!("IDEMPOTENCY_MISMATCH"));
    Ok(())
}

fn unique_notes_schema() -> SchemaDef {
    let mut fields = BTreeMap::new();
    fields.insert("title".to_string(), FieldType::String);
    fields.insert("userId".to_string(), FieldType::String);
    fields.insert("k".to_string(), FieldType::String);
    let indexes = vec![IndexDef {
        name: "by_k".into(),
        fields: vec!["k".into()],
        search: false,
        vector: None,
        unique: true,
        r#where: None,
        language: None,
        trgm: false,
    }];
    let mut tables = BTreeMap::new();
    tables.insert(
        "notes".to_string(),
        TableDef {
            fields,
            indexes,
            owner_field: Some("userId".into()),
            ..Default::default()
        },
    );
    SchemaDef { tables }
}

fn user_ctx(id: &str) -> PrincipalCtx {
    PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some(id.to_string()),
        email: None,
        ..Default::default()
    }
}

// RT-059: bob upserting onto a unique key that alice's owner-hidden row holds
// must not learn alice's row id. The denial is the same id-free 404 shape for
// `upsert` and `upsertMany`.
#[tokio::test]
async fn rt059_upsert_on_a_hidden_row_never_names_its_id() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    rtdb_server::db::create_database(&pool, db.as_str()).await?;
    let schema = unique_notes_schema();
    push_schema(&pool, db.as_str(), schema.clone()).await?;

    let mut secret = serde_json::Map::new();
    secret.insert("title".into(), "secret".into());
    secret.insert("userId".into(), "alice".into());
    secret.insert("k".into(), "alice@corp".into());
    let seeded = execute_txn(
        &pool,
        db.as_str(),
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "notes".into(),
                doc: secret,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let hidden_id = seeded.results[0]["id"].as_str().expect("id").to_string();

    let mut insert = serde_json::Map::new();
    insert.insert("title".into(), "x".into());
    insert.insert("k".into(), "alice@corp".into());
    let mut patch = serde_json::Map::new();
    patch.insert("title".into(), "x".into());

    let upsert = Transaction {
        steps: vec![Step::Upsert {
            table: "notes".into(),
            index: "by_k".into(),
            eq: vec!["alice@corp".into()],
            insert: insert.clone(),
            patch,
        }],
    };
    let upsert_many = Transaction {
        steps: vec![Step::UpsertMany {
            table: "notes".into(),
            index: "by_k".into(),
            docs: vec![insert],
        }],
    };
    for (label, txn) in [("upsert", upsert), ("upsertMany", upsert_many)] {
        let err = execute_txn(&pool, db.as_str(), &schema, &txn, &user_ctx("bob"), None)
            .await
            .expect_err("a hidden row must not be upsertable");
        assert_eq!(err.code, ErrorCode::NotFound, "{label}: {err}");
        assert!(
            !err.message.contains(&hidden_id),
            "{label} named the hidden row id: {}",
            err.message
        );
    }
    Ok(())
}
