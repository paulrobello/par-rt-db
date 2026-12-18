//! Regression tests from adversarial round 3 (build 72b17a36): the ws group.
//! One module of the single server integration-test binary (see main.rs).

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::common::{admin_post, spawn_app, test_state, test_state_with_presence};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::Frame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::{Data, OpCode};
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
    match ws.next().await.expect("stream ended").expect("frame ok") {
        Message::Text(text) => serde_json::from_str(&text).expect("parse json"),
        other => panic!("expected text frame, got {other:?}"),
    }
}

async fn auth(ws: &mut WsStream, token: &str, db: &str) -> Value {
    send_json(ws, json!({"type": "auth", "token": token, "db": db})).await;
    recv_json(ws).await
}

/// Mints a machine token on `db`, returning `(token, tokenId)`.
async fn mint(addr: SocketAddr, db: &str, name: &str) -> (String, String) {
    let resp = admin_post(addr, "/admin/mint-token", json!({"db": db, "name": name})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("mint-token json");
    (
        body["token"].as_str().expect("token").to_string(),
        body["tokenId"].as_str().expect("tokenId").to_string(),
    )
}

/// Creates a bare database holding one table `other{x: string}` and returns
/// its name wrapped for cleanup.
async fn bare_db_with_other(
    state: &std::sync::Arc<rtdb_server::AppState>,
) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create bare database");
    let db = crate::common::wrap_test_db(name);
    let schema: rtdb_server::schema::SchemaDef = serde_json::from_value(json!({
        "tables": {"other": {"idField": "id", "fields": {"x": {"type": "string"}}}}
    }))
    .expect("parse schema");
    rtdb_server::ddl::push_schema(&state.pool, db.as_str(), schema)
        .await
        .expect("push schema");
    db
}

/// Reads frames until the stream yields a close frame, returning every text
/// frame seen on the way plus the close code. Panics when the stream ends
/// without a close frame (the abnormal `1006` the findings describe).
async fn read_until_close(ws: &mut WsStream, within: Duration) -> (Vec<Value>, u16) {
    let deadline = Instant::now() + within;
    let mut texts = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            remaining > Duration::ZERO,
            "no close frame within {within:?}; saw {texts:?}"
        );
        match tokio::time::timeout(remaining, ws.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                texts.push(serde_json::from_str(&text).expect("parse json"));
            }
            Ok(Some(Ok(Message::Close(Some(frame))))) => return (texts, u16::from(frame.code)),
            Ok(Some(Ok(Message::Close(None)))) => {
                panic!("close frame without a code; saw {texts:?}")
            }
            Ok(Some(Ok(_))) => continue,
            other => panic!(
                "stream ended without a close frame (abnormal 1006): {other:?}; saw {texts:?}"
            ),
        }
    }
}

// RT-044: a client that reads promptly but subscribes to enough large queries
// that one fan-out enqueues more than the 16 MB ceiling used to be dropped
// with a bare 1006. It now gets a `protocolErr` and a 4400 close.
#[tokio::test]
async fn rt044_byte_ceiling_drop_sends_protocol_err_and_4400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db_with_other(&state).await;
    let (token, _) = mint(addr, db.as_str(), "rt044").await;

    let mut writer = ws_connect(addr).await;
    auth(&mut writer, &token, db.as_str()).await;
    // 1000 rows of ~1 KB, in 50-doc frames that stay under the 64 KB frame cap.
    for batch in 0..20 {
        let docs: Vec<Value> = (0..50).map(|_| json!({"x": "y".repeat(1000)})).collect();
        send_json(
            &mut writer,
            json!({"type": "mutate", "mutId": format!("seed-{batch}"),
                   "txn": {"steps": [{"op": "insertMany", "table": "other", "docs": docs}]}}),
        )
        .await;
        assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
    }

    // Each subscription is read in full before the next is sent, so the queue
    // is empty and the reader is never behind. Distinct `take` values give
    // distinct queries that all cover the row written below.
    let mut reader = ws_connect(addr).await;
    auth(&mut reader, &token, db.as_str()).await;
    for i in 0..24 {
        let query_id = format!("q{i}");
        send_json(
            &mut reader,
            json!({"type": "subscribe", "queryId": query_id,
                   "query": {"table": "other", "take": 1100 + i}}),
        )
        .await;
        let first = recv_json(&mut reader).await;
        assert_eq!(first["type"], json!("queryUpdate"));
        assert_eq!(first["queryId"], json!(query_id));
    }

    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "trigger",
               "txn": {"steps": [{"op": "insert", "table": "other", "doc": {"x": "trigger"}}]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));

    let (texts, code) = read_until_close(&mut reader, Duration::from_secs(20)).await;
    assert_eq!(
        code, 4400,
        "backlog drop must close with the protocol-violation code"
    );
    let err = texts
        .iter()
        .find(|frame| frame["type"] == json!("protocolErr"))
        .unwrap_or_else(|| {
            panic!(
                "no protocolErr before the close; saw {} frames",
                texts.len()
            )
        });
    assert_eq!(err["error"]["code"], json!("PAYLOAD_TOO_LARGE"));
    Ok(())
}

// RT-045: a token revoked while its socket holds a live subscription is
// closed by the liveness sweep with `authErr` and 4401, not a bare drop. The
// sweep runs on the presence flush task, so presence must be enabled.
#[tokio::test]
async fn rt045_revoked_token_with_live_subscription_gets_auth_err_and_4401() -> anyhow::Result<()> {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db_with_other(&state).await;
    let (writer_token, _) = mint(addr, db.as_str(), "rt045-writer").await;
    let (victim_token, victim_id) = mint(addr, db.as_str(), "rt045-victim").await;

    let mut victim = ws_connect(addr).await;
    assert_eq!(
        auth(&mut victim, &victim_token, db.as_str()).await["type"],
        json!("authOk")
    );
    send_json(
        &mut victim,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "other"}}),
    )
    .await;
    assert_eq!(recv_json(&mut victim).await["type"], json!("queryUpdate"));

    let resp = admin_post(addr, "/admin/revoke-token", json!({"tokenId": victim_id})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let mut writer = ws_connect(addr).await;
    auth(&mut writer, &writer_token, db.as_str()).await;
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "after-revoke",
               "txn": {"steps": [{"op": "insert", "table": "other", "doc": {"x": "after"}}]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));

    let (texts, code) = read_until_close(&mut victim, Duration::from_secs(15)).await;
    assert_eq!(
        code, 4401,
        "revoked credential must close with the auth code"
    );
    let err = texts
        .iter()
        .find(|frame| frame["type"] == json!("authErr"))
        .unwrap_or_else(|| panic!("no authErr before the close; saw {texts:?}"));
    assert_eq!(err["error"]["code"], json!("UNAUTHORIZED"));
    assert!(
        texts
            .iter()
            .all(|frame| frame["type"] != json!("queryUpdate")),
        "a revoked client must not receive the post-revocation push: {texts:?}"
    );
    Ok(())
}

// RT-046: a text frame whose payload is not valid UTF-8 is answered with a
// `protocolErr` and a 4400 close, not a bare TCP drop.
#[tokio::test]
async fn rt046_invalid_utf8_text_frame_gets_protocol_err_and_4400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db_with_other(&state).await;
    let (token, _) = mint(addr, db.as_str(), "rt046").await;

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );

    let payload: Vec<u8> = b"{\"type\":\"ping\",\"x\":\"\xff\"}".to_vec();
    ws.send(Message::Frame(Frame::message(
        payload,
        OpCode::Data(Data::Text),
        true,
    )))
    .await
    .expect("send invalid utf-8 text frame");

    let (texts, code) = read_until_close(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(code, 4400);
    assert_eq!(
        texts.len(),
        1,
        "exactly one error frame before the close: {texts:?}"
    );
    assert_eq!(texts[0]["type"], json!("protocolErr"));
    assert_eq!(texts[0]["error"]["code"], json!("BAD_REQUEST"));
    Ok(())
}

// IMP-019: `presenceErr` for an oversize room name no longer reflects the
// whole name; the echoed room is cut to the room-name cap.
#[tokio::test]
async fn imp019_presence_err_does_not_echo_oversize_room_name() -> anyhow::Result<()> {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db_with_other(&state).await;
    let (token, _) = mint(addr, db.as_str(), "imp019").await;

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );
    send_json(
        &mut ws,
        json!({"type": "presence", "room": "x".repeat(4096)}),
    )
    .await;
    let reply = recv_json(&mut ws).await;
    assert_eq!(reply["type"], json!("presenceErr"));
    assert_eq!(reply["error"]["message"], json!("invalid room name"));
    let echoed = reply["room"].as_str().expect("room field");
    assert!(
        echoed.len() <= 256,
        "echoed room must be at most RTDB_PRESENCE_MAX_ROOM_BYTES (256), got {} bytes",
        echoed.len()
    );
    Ok(())
}

// RT-074: a single frame larger than the outbound byte ceiling enqueues nothing.
// With the queue otherwise empty nothing then woke the writer, so the subscriber
// got neither its result nor an error until it sent another frame. It now gets
// `protocolErr` and a 4400 close without sending anything.
#[tokio::test]
async fn rt074_oversized_frame_on_an_empty_queue_closes_without_client_traffic()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db_with_other(&state).await;
    let (token, _) = mint(addr, db.as_str(), "rt074").await;

    // 4100 rows (over the 4096 `take` cap) of ~5 KB: one subscription's
    // initial result is ~20 MB, over the 16 MB ceiling. Seeding goes over
    // HTTP, 100 rows per request, clear of the WebSocket frame-rate limit.
    let client = reqwest::Client::new();
    for batch in 0..41 {
        let docs: Vec<Value> = (0..100)
            .map(|i| json!({"x": format!("{}-{batch}-{i}", "y".repeat(5000))}))
            .collect();
        let resp = client
            .post(format!("http://{addr}/api/mutate"))
            .bearer_auth(&token)
            .json(&json!({"db": db.as_str(), "txn": {"steps": [
                {"op": "insertMany", "table": "other", "docs": docs}
            ]}}))
            .send()
            .await?;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "seed batch {batch}: {}",
            resp.text().await?
        );
    }

    let mut reader = ws_connect(addr).await;
    auth(&mut reader, &token, db.as_str()).await;
    send_json(
        &mut reader,
        json!({"type": "subscribe", "queryId": "big",
               "query": {"table": "other", "take": 4096}}),
    )
    .await;

    let (texts, code) = read_until_close(&mut reader, Duration::from_secs(10)).await;
    assert_eq!(code, 4400, "an oversized frame closes with 4400");
    let err = texts
        .iter()
        .find(|frame| frame["type"] == json!("protocolErr"))
        .unwrap_or_else(|| {
            panic!(
                "no protocolErr before the close; saw {} frames",
                texts.len()
            )
        });
    assert_eq!(err["error"]["code"], json!("PAYLOAD_TOO_LARGE"));
    Ok(())
}
