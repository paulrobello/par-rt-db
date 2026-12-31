//! Regression tests from adversarial round 3 (build 72b17a36): the token_scope group.
//! One module of the single server integration-test binary (see main.rs).
//!
//! RT-043: `PATCH /admin/token/{id}` narrowing a token's `tables` must end the
//! token's live WebSocket subscriptions on the de-scoped tables, with the same
//! `subscribeErr` FORBIDDEN a fresh subscribe gets, and no further `queryUpdate`
//! may reach the connection for them.

use std::net::SocketAddr;
use std::time::Duration;

use crate::common::{admin_post, fresh_db, spawn_app, test_state};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn ws_connect(addr: SocketAddr) -> WsStream {
    let (ws, _) = connect_async(format!("ws://{addr}/sync"))
        .await
        .expect("connect websocket");
    ws
}

async fn send_json(ws: &mut WsStream, msg: Value) {
    ws.send(Message::Text(msg.to_string().into()))
        .await
        .expect("send frame");
}

async fn recv_json(ws: &mut WsStream) -> Value {
    loop {
        match tokio::time::timeout(Duration::from_secs(60), ws.next())
            .await
            .expect("frame within 60s")
            .expect("stream ended")
            .expect("frame ok")
        {
            Message::Text(text) => break serde_json::from_str(&text).expect("parse json"),
            Message::Ping(_) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

/// Every text frame that arrives within `window`.
async fn drain(ws: &mut WsStream, window: Duration) -> Vec<Value> {
    let mut frames = Vec::new();
    loop {
        match tokio::time::timeout(window, ws.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                frames.push(serde_json::from_str(&text).expect("parse json"));
            }
            Ok(Some(Ok(Message::Ping(_)))) => {}
            _ => break,
        }
    }
    frames
}

async fn auth(ws: &mut WsStream, token: &str, db: &str) {
    send_json(ws, json!({"type": "auth", "token": token, "db": db})).await;
    assert_eq!(recv_json(ws).await["type"], json!("authOk"));
}

async fn subscribe(ws: &mut WsStream, query_id: &str, table: &str) {
    send_json(
        ws,
        json!({"type": "subscribe", "queryId": query_id, "query": {"table": table}}),
    )
    .await;
    let initial = recv_json(ws).await;
    assert_eq!(initial["type"], json!("queryUpdate"));
    assert_eq!(initial["queryId"], json!(query_id));
}

async fn mint(addr: SocketAddr, body: Value) -> Value {
    let resp = admin_post(addr, "/admin/mint-token", body).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    resp.json().await.expect("mint json")
}

async fn patch_tables(addr: SocketAddr, token_id: &str, tables: Value) {
    let resp = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/token/{token_id}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({ "tables": tables }))
        .send()
        .await
        .expect("send patch");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

async fn write(ws: &mut WsStream, mut_id: &str, table: &str, doc: Value) {
    send_json(
        ws,
        json!({"type": "mutate", "mutId": mut_id, "txn": {"steps": [
            {"op": "insert", "table": table, "doc": doc}
        ]}}),
    )
    .await;
    assert_eq!(recv_json(ws).await["type"], json!("mutateOk"));
}

fn work_item(title: &str) -> Value {
    json!({
        "projectId": "0".repeat(32),
        "title": title,
        "status": "backlog",
        "order": 1.0,
        "completedAt": null
    })
}

fn project(name: &str) -> Value {
    json!({"name": name, "status": "active", "tags": [], "updatedAt": 1.0})
}

fn assert_ended(frames: &[Value], query_id: &str) {
    let ended = frames
        .iter()
        .find(|f| f["type"] == json!("subscribeErr") && f["queryId"] == json!(query_id))
        .unwrap_or_else(|| panic!("no subscribeErr for {query_id}: {frames:?}"));
    assert_eq!(ended["error"]["code"], json!("FORBIDDEN"));
    assert_eq!(
        ended["error"]["message"],
        json!("token is not scoped for this table")
    );
}

#[tokio::test]
async fn rt043_narrowing_a_token_ends_its_live_subscriptions_on_the_dropped_table()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let reader = mint(addr, json!({"db": db, "name": "reader"})).await;
    let reader_id = reader["tokenId"].as_str().expect("tokenId").to_string();
    let reader_token = reader["token"].as_str().expect("token").to_string();
    let writer = mint(addr, json!({"db": db, "name": "writer"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();
    let other = mint(addr, json!({"db": db, "name": "other"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &reader_token, &db).await;
    subscribe(&mut ws, "q1", "workItems").await;
    subscribe(&mut ws, "q2", "projects").await;

    // A second token's subscription on the same db must be untouched.
    let mut bystander = ws_connect(addr).await;
    auth(&mut bystander, &other, &db).await;
    subscribe(&mut bystander, "b1", "workItems").await;

    patch_tables(addr, &reader_id, json!(["projects"])).await;

    let mut writer_ws = ws_connect(addr).await;
    auth(&mut writer_ws, &writer, &db).await;
    write(&mut writer_ws, "m1", "workItems", work_item("SECRET-1")).await;
    write(&mut writer_ws, "m2", "projects", project("kept")).await;

    let frames = drain(&mut ws, Duration::from_millis(800)).await;
    assert_ended(&frames, "q1");
    for frame in &frames {
        if frame["type"] == json!("queryUpdate") && frame["queryId"] == json!("q1") {
            panic!("queryUpdate reached the de-scoped subscription: {frame}");
        }
        assert!(
            !frame.to_string().contains("SECRET-1"),
            "de-scoped rows leaked: {frame}"
        );
    }
    assert!(
        frames
            .iter()
            .any(|f| f["type"] == json!("queryUpdate") && f["queryId"] == json!("q2")),
        "the in-scope subscription stopped pushing: {frames:?}"
    );

    // The de-scoped id stays dead for later writes, and a fresh subscribe is refused.
    write(&mut writer_ws, "m3", "workItems", work_item("SECRET-2")).await;
    let frames = drain(&mut ws, Duration::from_millis(500)).await;
    assert!(
        !frames.iter().any(|f| f["queryId"] == json!("q1")),
        "q1 produced a frame after it was ended: {frames:?}"
    );
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q3", "query": {"table": "workItems"}}),
    )
    .await;
    assert_ended(&[recv_json(&mut ws).await], "q3");

    // The bystander token's subscription kept receiving.
    let frames = drain(&mut bystander, Duration::from_millis(500)).await;
    let updates = frames
        .iter()
        .filter(|f| f["type"] == json!("queryUpdate") && f["queryId"] == json!("b1"))
        .count();
    assert!(
        updates >= 1,
        "the unrelated token lost its push: {frames:?}"
    );
    assert!(
        !frames.iter().any(|f| f["type"] == json!("subscribeErr")),
        "the unrelated token's subscription was ended: {frames:?}"
    );
    Ok(())
}

#[tokio::test]
async fn rt043_widen_then_narrow_ends_the_subscription_added_in_between() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let minted = mint(
        addr,
        json!({"db": db, "name": "svc", "tables": ["projects"]}),
    )
    .await;
    let token_id = minted["tokenId"].as_str().expect("tokenId").to_string();
    let token = minted["token"].as_str().expect("token").to_string();
    let writer = mint(addr, json!({"db": db, "name": "writer"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    subscribe(&mut ws, "p1", "projects").await;

    patch_tables(addr, &token_id, json!(["projects", "workItems"])).await;
    subscribe(&mut ws, "w1", "workItems").await;
    let mut writer_ws = ws_connect(addr).await;
    auth(&mut writer_ws, &writer, &db).await;
    write(&mut writer_ws, "m1", "workItems", work_item("widened")).await;
    let frames = drain(&mut ws, Duration::from_millis(500)).await;
    assert!(
        frames
            .iter()
            .any(|f| f["type"] == json!("queryUpdate") && f["queryId"] == json!("w1")),
        "the widened subscription must receive while in scope: {frames:?}"
    );

    patch_tables(addr, &token_id, json!(["projects"])).await;
    write(&mut writer_ws, "m2", "workItems", work_item("SECRET-N")).await;
    write(&mut writer_ws, "m3", "projects", project("still-live")).await;
    let frames = drain(&mut ws, Duration::from_millis(800)).await;
    assert_ended(&frames, "w1");
    assert!(
        !frames
            .iter()
            .any(|f| f["type"] == json!("queryUpdate") && f["queryId"] == json!("w1")),
        "queryUpdate reached the re-narrowed subscription: {frames:?}"
    );
    assert!(
        frames
            .iter()
            .any(|f| f["type"] == json!("queryUpdate") && f["queryId"] == json!("p1")),
        "the always-in-scope subscription stopped pushing: {frames:?}"
    );
    Ok(())
}

#[tokio::test]
async fn rt043_fan_out_rechecks_the_live_allowlist_without_the_patch_sweep() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let reader = mint(addr, json!({"db": db, "name": "reader"})).await;
    let reader_id = reader["tokenId"].as_str().expect("tokenId").to_string();
    let reader_token = reader["token"].as_str().expect("token").to_string();
    let writer = mint(addr, json!({"db": db, "name": "writer"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &reader_token, &db).await;
    subscribe(&mut ws, "q1", "workItems").await;

    // A narrowing applied by a path that never reaches this process's
    // subscription registry (another replica's PATCH): only the push-path
    // re-check can stop the subscription.
    sqlx::query("UPDATE rtdb_auth.machine_tokens SET tables = $2 WHERE id = $1")
        .bind(&reader_id)
        .bind(vec!["projects".to_string()])
        .execute(&state.pool)
        .await?;

    let mut writer_ws = ws_connect(addr).await;
    auth(&mut writer_ws, &writer, &db).await;
    write(&mut writer_ws, "m1", "workItems", work_item("SECRET-R")).await;

    let frames = drain(&mut ws, Duration::from_millis(800)).await;
    assert_ended(&frames, "q1");
    assert!(
        !frames
            .iter()
            .any(|f| f["type"] == json!("queryUpdate") || f.to_string().contains("SECRET-R")),
        "the de-scoped table's rows reached the socket: {frames:?}"
    );
    Ok(())
}

/// Round-4 card 01a29039: a stored subscription with a lookup into table T is
/// out-of-scope once T leaves the token's allowlist — the joined VALUES come
/// from T, so the subscription ends with the same `subscribeErr` FORBIDDEN a
/// de-scoped base table gets, and later writes must not re-join T's rows.
#[tokio::test]
async fn rt043_narrowing_ends_subscriptions_whose_lookups_join_the_dropped_table()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let minted = mint(
        addr,
        json!({"db": db, "name": "joiner", "tables": ["workItems", "projects"]}),
    )
    .await;
    let token_id = minted["tokenId"].as_str().expect("tokenId").to_string();
    let token = minted["token"].as_str().expect("token").to_string();
    let writer = mint(addr, json!({"db": db, "name": "writer"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "j1", "query": {"table": "workItems", "lookups": [
            {"field": "projectId", "table": "projects", "as": "project"}
        ]}}),
    )
    .await;
    let initial = recv_json(&mut ws).await;
    assert_eq!(initial["type"], json!("queryUpdate"));

    let mut writer_ws = ws_connect(addr).await;
    auth(&mut writer_ws, &writer, &db).await;
    send_json(
        &mut writer_ws,
        json!({"type": "mutate", "mutId": "p1", "txn": {"steps": [
            {"op": "insert", "table": "projects", "doc": project("SECRET-JOINED")}
        ]}}),
    )
    .await;
    let ok = recv_json(&mut writer_ws).await;
    assert_eq!(ok["type"], json!("mutateOk"));
    let project_id = ok["results"][0]["id"]
        .as_str()
        .expect("inserted id")
        .to_string();
    let mut referenced = work_item("visible-1");
    referenced["projectId"] = json!(project_id);
    write(&mut writer_ws, "w1", "workItems", referenced).await;

    let frames = drain(&mut ws, Duration::from_millis(800)).await;
    let joined = frames.iter().any(|f| {
        f["type"] == json!("queryUpdate")
            && f["queryId"] == json!("j1")
            && f.to_string().contains("SECRET-JOINED")
    });
    assert!(
        joined,
        "precondition: the lookup joined the project row into the push: {frames:?}"
    );

    // Remove projects from the allowlist; the lookup is now out of scope.
    patch_tables(addr, &token_id, json!(["workItems"])).await;

    // Writes to BOTH tables afterwards: the subscription must not re-join T.
    send_json(
        &mut writer_ws,
        json!({"type": "mutate", "mutId": "p2", "txn": {"steps": [
            {"op": "insert", "table": "projects", "doc": project("SECRET-2")}
        ]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer_ws).await["type"], json!("mutateOk"));
    write(&mut writer_ws, "w2", "workItems", work_item("visible-2")).await;

    let frames = drain(&mut ws, Duration::from_millis(800)).await;
    assert_ended(&frames, "j1");
    for frame in &frames {
        if frame["type"] == json!("queryUpdate") && frame["queryId"] == json!("j1") {
            panic!("queryUpdate reached the lookup-narrowed subscription: {frame}");
        }
        assert!(
            !frame.to_string().contains("SECRET"),
            "forbidden lookup values leaked: {frame}"
        );
    }
    Ok(())
}
