//! Round-6 adversarial regressions: owner-scoped read paths (PA-008).

use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::WsClient;
use crate::common::{TestDb, admin_post, background_guard, spawn_app, test_state, wrap_test_db};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl::push_schema;
use rtdb_server::protocol::{ClientMessage, ServerMessage};
use rtdb_server::query::{Query, QueryResult, execute_query};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::Transaction;
use rtdb_server::txn::test_support::execute_txn;
use serde_json::{Value, json};

/// `docs` declares an `ownerField` (plus search and vector indexes); `pub` is
/// ownerless.
fn schema() -> SchemaDef {
    serde_json::from_value(json!({"tables": {
        "docs": {
            "fields": {
                "owner": {"type": "string"},
                "title": {"type": "string"},
                "body": {"type": "string"},
                "emb": {"type": "vector", "dimensions": 2}
            },
            "indexes": [
                {"name": "by_emb", "fields": ["emb"], "vector": {"dimensions": 2}},
                {"name": "by_body", "fields": ["body"], "search": true}
            ],
            "ownerField": "owner"
        },
        "pub": {"fields": {"t": {"type": "string"}}}
    }}))
    .expect("schema")
}

async fn setup() -> anyhow::Result<(Arc<AppState>, TestDb)> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&state.pool, &db, schema()).await?;
    Ok((state, db))
}

async fn run(state: &AppState, db: &str, steps: Vec<Value>) -> anyhow::Result<Vec<Value>> {
    let txn: Transaction = serde_json::from_value(json!({ "steps": steps }))?;
    Ok(execute_txn(
        &state.pool,
        db,
        &schema(),
        &txn,
        &PrincipalCtx::bypass(),
        None,
    )
    .await?
    .results)
}

fn insert_doc(owner: &str, title: &str, emb: [f64; 2]) -> Value {
    json!({"op": "insert", "table": "docs",
           "doc": {"owner": owner, "title": title, "body": "postgres", "emb": emb}})
}

/// Bob's row is the nearest neighbour of `[1, 0]`, so an unscoped ranking
/// puts it first.
async fn seed_ranked(state: &AppState, db: &str) -> anyhow::Result<()> {
    run(
        state,
        db,
        vec![
            insert_doc("bob", "BOBSECRET", [1.0, 0.0]),
            insert_doc("alice", "amine", [0.9, 0.1]),
        ],
    )
    .await?;
    Ok(())
}

fn scoped_alice() -> PrincipalCtx {
    PrincipalCtx {
        owner_scope: Some("alice".to_string()),
        ..PrincipalCtx::bypass()
    }
}

async fn owners(state: &AppState, db: &str, query: Value) -> anyhow::Result<Vec<Value>> {
    let q: Query = serde_json::from_value(query)?;
    let result = execute_query(&state.pool, db, &schema(), &q, &scoped_alice(), false).await?;
    let docs = match result {
        QueryResult::Docs(docs) => docs,
        QueryResult::Paginated(page) => page.docs,
        other => panic!("unexpected result {other:?}"),
    };
    Ok(docs.iter().map(|d| d["owner"].clone()).collect())
}

/// Runs the ranked terminal both unpaginated and paginated.
async fn assert_only_alice(
    state: &AppState,
    db: &str,
    terminal: &str,
    body: Value,
) -> anyhow::Result<()> {
    let plain = json!({"table": "docs", terminal: body});
    let mut paged = plain.clone();
    paged["paginate"] = json!({"numItems": 10});
    for query in [plain, paged] {
        let got = owners(state, db, query.clone()).await?;
        assert_eq!(got, vec![json!("alice")], "{query}");
    }
    Ok(())
}

/// RT-292: `vectorSearch` applies the owner scope row predicate.
#[tokio::test]
async fn rt292_vector_search_is_owner_scoped() -> anyhow::Result<()> {
    let (state, db) = setup().await?;
    seed_ranked(&state, &db).await?;
    assert_only_alice(
        &state,
        &db,
        "vectorSearch",
        json!({"index": "by_emb", "vector": [1.0, 0.0], "limit": 10}),
    )
    .await
}

/// RT-293: `hybridSearch` applies the owner scope row predicate.
#[tokio::test]
async fn rt293_hybrid_search_is_owner_scoped() -> anyhow::Result<()> {
    let (state, db) = setup().await?;
    seed_ranked(&state, &db).await?;
    assert_only_alice(
        &state,
        &db,
        "hybridSearch",
        json!({"searchIndex": "by_body", "vectorIndex": "by_emb",
               "query": "postgres", "vector": [1.0, 0.0], "limit": 10}),
    )
    .await
}

async fn mint_alice(addr: std::net::SocketAddr, db: &str) -> String {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "r6-scoped", "owner": "alice"}),
    )
    .await;
    let body: Value = resp.json().await.expect("mint json");
    body["token"].as_str().expect("token").to_string()
}

/// Seqs 1..=3 are foreign or ownerless, 4 is bob's delete, 5 is alice's row.
async fn seed_feed(state: &AppState, db: &str) -> anyhow::Result<()> {
    let bob = run(state, db, vec![insert_doc("bob", "BOBSECRET", [1.0, 0.0])]).await?;
    run(
        state,
        db,
        vec![json!({"op": "insert", "table": "pub", "doc": {"t": "PUBSECRET"}})],
    )
    .await?;
    run(state, db, vec![insert_doc("bob", "BOBSECRET2", [1.0, 0.0])]).await?;
    run(
        state,
        db,
        vec![json!({"op": "delete", "table": "docs", "id": bob[0]["id"]})],
    )
    .await?;
    run(state, db, vec![insert_doc("alice", "amine", [0.9, 0.1])]).await?;
    Ok(())
}

/// RT-291: the HTTP change feed drops foreign, ownerless and delete ops, and a
/// page emptied by the filter does not skip the cursor past alice's rows.
#[tokio::test]
async fn rt291_http_change_feed_is_owner_scoped() -> anyhow::Result<()> {
    let (state, db) = setup().await?;
    let addr = spawn_app(state.clone()).await;
    let _guard = background_guard(&state);
    let token = mint_alice(addr, &db).await;
    seed_feed(&state, &db).await?;

    for params in ["", "?limit=2", "?table=pub"] {
        let mut since = 0;
        let mut seen = Vec::new();
        loop {
            let sep = if params.is_empty() { "?" } else { "&" };
            let url = format!(
                "http://{addr}/api/db/{}/changes{params}{sep}since={since}",
                &*db
            );
            let resp = reqwest::Client::new()
                .get(url)
                .bearer_auth(&token)
                .send()
                .await?;
            assert!(resp.status().is_success(), "{params}: {}", resp.status());
            let body: Value = resp.json().await?;
            for op in body["ops"].as_array().expect("ops") {
                seen.push((op["seq"].clone(), op["doc"]["owner"].clone()));
            }
            let next = body["nextSeq"].as_i64().expect("nextSeq");
            assert!(next > since, "{params}: cursor stalled at {since}");
            // The SDK iterators advance from returned ops only, so an empty
            // page short of `head` would be re-requested forever.
            let returned = body["ops"].as_array().expect("ops").len();
            if returned < 2 {
                assert!(Some(next) >= body["head"].as_i64(), "{params}: {body}");
            }
            since = next;
            if since >= body["head"].as_i64().expect("head") {
                break;
            }
        }
        let want = if params == "?table=pub" {
            Vec::new()
        } else {
            vec![(json!(5), json!("alice"))]
        };
        assert_eq!(seen, want, "{params}");
    }
    Ok(())
}

async fn feed_ops(ws: &mut WsClient, until_seq: i64) -> Vec<(i64, Value)> {
    let mut seen = Vec::new();
    while seen.last().is_none_or(|(seq, _)| *seq < until_seq) {
        match ws.recv_timeout(Duration::from_secs(10)).await {
            Some(ServerMessage::FeedEvents { ops, .. }) => {
                seen.extend(ops.into_iter().map(|op| {
                    let owner = op.doc.map_or(Value::Null, |d| d["owner"].clone());
                    (op.seq, owner)
                }));
            }
            other => panic!("expected feedEvents, got {other:?}"),
        }
    }
    seen
}

fn subscribe() -> ClientMessage {
    ClientMessage::FeedSubscribe {
        feed_id: "f1".to_string(),
        since: Some(0),
        feed_epoch: None,
        tables: Vec::new(),
    }
}

/// RT-294: the WebSocket twin of RT-291.
#[tokio::test]
async fn rt294_ws_change_feed_is_owner_scoped() -> anyhow::Result<()> {
    let (state, db) = setup().await?;
    let addr = spawn_app(state.clone()).await;
    let _guard = background_guard(&state);
    let token = mint_alice(addr, &db).await;
    seed_feed(&state, &db).await?;

    let mut ws = WsClient::connect(addr, &db, &token).await;
    ws.send(&subscribe()).await;
    assert_eq!(feed_ops(&mut ws, 5).await, vec![(5, json!("alice"))]);
    Ok(())
}

/// RT-294: a first page made entirely of foreign rows must not be announced as
/// an empty frame carrying `head`, which a consumer may adopt as its cursor.
#[tokio::test]
async fn rt294_full_foreign_page_does_not_advertise_head() -> anyhow::Result<()> {
    let (state, db) = setup().await?;
    let addr = spawn_app(state.clone()).await;
    let _guard = background_guard(&state);
    let token = mint_alice(addr, &db).await;
    let foreign = (0..501)
        .map(|_| insert_doc("bob", "b", [1.0, 0.0]))
        .collect();
    run(&state, &db, foreign).await?;
    run(&state, &db, vec![insert_doc("alice", "amine", [0.9, 0.1])]).await?;

    let mut ws = WsClient::connect(addr, &db, &token).await;
    ws.send(&subscribe()).await;
    match ws.recv_timeout(Duration::from_secs(10)).await {
        Some(ServerMessage::FeedEvents { ops, .. }) => {
            let seqs: Vec<i64> = ops.iter().map(|op| op.seq).collect();
            assert_eq!(seqs, vec![502], "first frame");
        }
        other => panic!("expected feedEvents, got {other:?}"),
    }
    Ok(())
}

/// RT-480: an owner-scoped upsert on a non-unique index does not count foreign
/// rows, and still updates its own.
#[tokio::test]
async fn rt480_scoped_upsert_ignores_foreign_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(json!({"tables": {"notes": {
        "fields": {"owner": {"type": "string"}, "k": {"type": "string"}},
        "indexes": [{"name": "by_k", "fields": ["k"]}],
        "ownerField": "owner"
    }}}))?;
    push_schema(&state.pool, &db, schema.clone()).await?;
    let insert = json!({"op": "insert", "table": "notes", "doc": {"owner": "bob", "k": "x"}});
    let seed: Transaction = serde_json::from_value(json!({"steps": [insert.clone(), insert]}))?;
    execute_txn(
        &state.pool,
        &db,
        &schema,
        &seed,
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let upsert: Transaction = serde_json::from_value(json!({"steps": [{
        "op": "upsert", "table": "notes", "index": "by_k", "eq": ["x"],
        "insert": {"k": "x"}, "patch": {"k": "x"}
    }]}))?;
    for inserted in [true, false] {
        let outcome =
            execute_txn(&state.pool, &db, &schema, &upsert, &scoped_alice(), None).await?;
        assert_eq!(outcome.results[0]["inserted"], json!(inserted));
    }
    Ok(())
}
