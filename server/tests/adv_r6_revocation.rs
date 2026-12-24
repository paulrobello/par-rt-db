//! Round-6 adversarial regressions: an owner-scope token PATCH must end the
//! token's live subscriptions (RT-330 on the handling replica, RT-420 on a peer
//! replica at its next fan-out).

use std::net::SocketAddr;
use std::time::Duration;

use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::{ClientMessage, ServerMessage};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::Transaction;
use serde_json::{Value, json};

use crate::common::cluster::{Cluster, ReplicaId, WsClient};
use crate::common::{admin_post, spawn_app, test_state, wrap_test_db};

const WAIT: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(800);

fn notes_schema() -> SchemaDef {
    serde_json::from_value(json!({"tables": {"notes": {
        "fields": {"ownerId": {"type": "string"}, "body": {"type": "string"}},
        "ownerField": "ownerId"
    }}}))
    .expect("valid schema")
}

fn insert_note(owner: &str, body: &str) -> Transaction {
    serde_json::from_value(json!({"steps": [
        {"op": "insert", "table": "notes", "doc": {"ownerId": owner, "body": body}}
    ]}))
    .expect("valid txn")
}

/// Returns `(token_id, token)`.
async fn mint(addr: SocketAddr, db: &str, name: &str, owner: Option<&str>) -> (String, String) {
    let mut body = json!({"db": db, "name": name});
    if let Some(owner) = owner {
        body["owner"] = json!(owner);
    }
    let resp = admin_post(addr, "/admin/mint-token", body).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let minted: Value = resp.json().await.expect("mint json");
    (
        minted["tokenId"].as_str().expect("tokenId").to_string(),
        minted["token"].as_str().expect("token").to_string(),
    )
}

async fn patch_owner(addr: SocketAddr, token_id: &str, owner: Option<&str>) {
    let resp = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/token/{token_id}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({"tables": null, "owner": owner}))
        .send()
        .await
        .expect("send patch");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

async fn mutate(addr: SocketAddr, db: &str, token: &str, txn: Transaction) {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"db": db, "txn": txn}))
        .send()
        .await
        .expect("send mutate");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

async fn subscribe(ws: &mut WsClient, query_id: &str) -> Vec<String> {
    ws.send(&ClientMessage::Subscribe {
        query_id: query_id.to_string(),
        query: Box::new(serde_json::from_value(json!({"table": "notes"})).expect("query")),
    })
    .await;
    match ws.recv_timeout(WAIT).await {
        Some(ServerMessage::QueryUpdate { result, .. }) => owners(&result),
        other => panic!("expected initial queryUpdate for {query_id}, got {other:?}"),
    }
}

fn owners(result: &Value) -> Vec<String> {
    result
        .as_array()
        .expect("array result")
        .iter()
        .map(|doc| doc["ownerId"].as_str().expect("ownerId").to_string())
        .collect()
}

/// The next frame must end `query_id` with FORBIDDEN.
async fn assert_ended(ws: &mut WsClient, query_id: &str) -> String {
    match ws.recv_timeout(WAIT).await {
        Some(ServerMessage::SubscribeErr {
            query_id: id,
            error,
        }) => {
            assert_eq!(id, query_id);
            assert_eq!(error.code, ErrorCode::Forbidden);
            error.message
        }
        other => panic!("expected subscribeErr for {query_id}, got {other:?}"),
    }
}

async fn assert_silent(ws: &mut WsClient) {
    if let Some(frame) = ws.recv_timeout(QUIET).await {
        panic!("frame reached an ended subscription: {frame:?}");
    }
}

async fn next_owners(ws: &mut WsClient) -> Vec<String> {
    match ws.recv_timeout(WAIT).await {
        Some(ServerMessage::QueryUpdate { result, .. }) => owners(&result),
        other => panic!("expected queryUpdate, got {other:?}"),
    }
}

/// RT-330: the PATCH itself ends the sub, with no write needed to trigger it.
/// A re-subscribe on the same socket then runs under the new scope and
/// survives later fan-outs, and another token's sub is untouched.
#[tokio::test]
async fn rt330_owner_patch_ends_live_subscriptions() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    state
        .realtime
        .committers
        .push_schema(&db, notes_schema())
        .await?;
    let db = db.as_str();

    let (token_id, token) = mint(addr, db, "leg", None).await;
    let (_, full) = mint(addr, db, "full", None).await;
    mutate(addr, db, &full, insert_note("alice", "a1")).await;
    mutate(addr, db, &full, insert_note("bob", "b1")).await;

    let mut ws = WsClient::connect(addr, db, &token).await;
    assert_eq!(subscribe(&mut ws, "q1").await.len(), 2);
    let mut bystander = WsClient::connect(addr, db, &full).await;
    subscribe(&mut bystander, "b1").await;

    patch_owner(addr, &token_id, Some("alice")).await;
    assert_ended(&mut ws, "q1").await;
    mutate(addr, db, &full, insert_note("bob", "b2")).await;
    assert_silent(&mut ws).await;
    assert_eq!(next_owners(&mut bystander).await.len(), 3);

    assert_eq!(subscribe(&mut ws, "q2").await, ["alice"]);
    mutate(addr, db, &full, insert_note("alice", "a2")).await;
    assert_eq!(next_owners(&mut ws).await, ["alice", "alice"]);

    // Clearing the scope ends the scoped subscription too.
    patch_owner(addr, &token_id, None).await;
    assert_ended(&mut ws, "q2").await;
    Ok(())
}

/// RT-420: a PATCH handled by replica B ends the sub open on replica A at A's
/// next fan-out, for both setting and clearing the scope.
#[tokio::test]
async fn rt420_peer_replica_owner_patch_ends_sub_at_next_fan_out() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(notes_schema()).await;
    let a = cluster.replica(ReplicaId::A).addr;
    let b = cluster.replica(ReplicaId::B).addr;
    let db = cluster.db.as_str().to_string();

    let (token_id, token) = mint(a, &db, "leg", None).await;
    cluster
        .mutate_http(ReplicaId::A, insert_note("alice", "a1"))
        .await;

    let mut ws = WsClient::connect(a, &db, &token).await;
    subscribe(&mut ws, "q1").await;

    patch_owner(b, &token_id, Some("alice")).await;
    cluster
        .mutate_http(ReplicaId::A, insert_note("bob", "b1"))
        .await;
    // RT-460: the fan-out path names the owner change, not the table allowlist.
    assert_eq!(
        assert_ended(&mut ws, "q1").await,
        "token owner scope changed; re-subscribe"
    );
    assert_silent(&mut ws).await;

    // A re-subscribe on the same socket is scoped and stays live.
    assert_eq!(subscribe(&mut ws, "q2").await, ["alice"]);
    cluster
        .mutate_http(ReplicaId::A, insert_note("alice", "a2"))
        .await;
    assert_eq!(next_owners(&mut ws).await, ["alice", "alice"]);

    patch_owner(b, &token_id, None).await;
    cluster
        .mutate_http(ReplicaId::A, insert_note("alice", "a3"))
        .await;
    assert_ended(&mut ws, "q2").await;
    cluster.shutdown().await;
    Ok(())
}
