//! RT-018 (adversarial round 1): a table-scoped machine token must not
//! claim, finalize, or signal scheduled/workflow execution whose txns target
//! tables outside its allowlist.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::common::{admin_post, spawn_app, test_state, wrap_test_db};
use rtdb_server::AppState;
use rtdb_server::db;
use rtdb_server::ddl;
use serde_json::json;
use sqlx::PgPool;

async fn api_post(
    addr: SocketAddr,
    path: &str,
    token: &str,
    body: serde_json::Value,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&body)
        .send()
        .await
        .expect("send api request")
}

async fn mint(addr: SocketAddr, _db: &str, body: serde_json::Value) -> String {
    let resp = admin_post(addr, "/admin/mint-token", body).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let v: serde_json::Value = resp.json().await.expect("json");
    v["token"].as_str().expect("token string").to_string()
}

async fn setup(
    pool: &PgPool,
) -> anyhow::Result<(
    SocketAddr,
    Arc<AppState>,
    crate::common::TestDb,
    String,
    String,
)> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(pool, &name).await?;
    let db = wrap_test_db(name);
    let schema: rtdb_server::schema::SchemaDef = serde_json::from_value(json!({"tables":{
      "tasks":{"fields":{"title":{"type":"string"},"done":{"type":"boolean"}}},
      "notes":{"fields":{"body":{"type":"string"}}}
    }}))
    .expect("parse schema");
    ddl::push_schema(pool, &db, schema).await?;
    let full = mint(addr, &db, json!({"db": db, "name": "full"})).await;
    let scoped = mint(
        addr,
        &db,
        json!({"db": db, "name": "scoped", "tables": ["notes"]}),
    )
    .await;
    Ok((addr, state, db, full, scoped))
}

#[tokio::test]
async fn table_scoped_token_cannot_claim_finalize_or_signal_out_of_scope() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let (addr, _state, db, full, scoped) = setup(&pool).await?;

    // FULL enqueues an external job whose txn inserts into `tasks`.
    let resp = api_post(
        addr,
        "/api/schedule",
        &full,
        json!({
            "db": db,
            "external": true,
            "when": {"type": "afterMs", "ms": 0},
            "txn": {"steps": [{"op": "insert", "table": "tasks", "doc": {"title": "secret", "done": false}}]}
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let job_id: String = resp.json::<serde_json::Value>().await?["id"]
        .as_str()
        .expect("job id")
        .to_string();

    // Scoped claim must not return (or lease) the out-of-scope job.
    let resp = api_post(addr, "/api/schedule/claim", &scoped, json!({"db": db})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let claimed: serde_json::Value = resp.json().await?;
    let ids: Vec<&str> = claimed["jobs"]
        .as_array()
        .expect("jobs array")
        .iter()
        .filter_map(|j| j["id"].as_str())
        .collect();
    assert!(
        !ids.contains(&job_id.as_str()),
        "scoped claim leaked out-of-scope job: {ids:?}"
    );

    // FULL claims the job and holds a valid lease; the scoped token must
    // still be unable to finalize it.
    let resp = api_post(addr, "/api/schedule/claim", &full, json!({"db": db})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let claimed: serde_json::Value = resp.json().await?;
    let lease = claimed["jobs"][0]["leaseGeneration"]
        .as_i64()
        .expect("lease");
    let resp = api_post(
        addr,
        &format!("/api/schedule/{job_id}/complete"),
        &scoped,
        json!({"db": db, "lease": lease}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "scoped finalize of out-of-scope job must be Forbidden"
    );

    // Control: the unscoped token finalizes fine.
    let resp = api_post(
        addr,
        &format!("/api/schedule/{job_id}/complete"),
        &full,
        json!({"db": db, "lease": lease}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Workflow signal: FULL starts a run that writes `tasks` after a signal;
    // the scoped token must not be able to drive it.
    let resp = api_post(
        addr,
        "/api/workflows",
        &full,
        json!({
            "db": db,
            "spec": {
                "name": "gate",
                "steps": [
                    {"awaitSignal": {"name": "go"}},
                    {"txn": {"steps": [{"op": "insert", "table": "tasks", "doc": {"title": "after-signal", "done": false}}]}}
                ]
            }
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let run_id: String = resp.json::<serde_json::Value>().await?["id"]
        .as_str()
        .expect("run id")
        .to_string();
    let resp = api_post(
        addr,
        &format!("/api/workflows/{run_id}/signal"),
        &scoped,
        json!({"db": db, "name": "go"}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "scoped signal of out-of-scope workflow must be Forbidden"
    );
    Ok(())
}
