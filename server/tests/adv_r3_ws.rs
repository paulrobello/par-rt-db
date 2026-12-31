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

/// The next text frame's payload. The server's keepalive pings are skipped.
async fn recv_text(ws: &mut WsStream) -> String {
    loop {
        match ws.next().await.expect("stream ended").expect("frame ok") {
            Message::Text(text) => break text.to_string(),
            Message::Ping(_) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

async fn recv_json(ws: &mut WsStream) -> Value {
    serde_json::from_str(&recv_text(ws).await).expect("parse json")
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
        "tables": {"other": {"fields": {"x": {"type": "string"}}}}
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

/// Subscribes to `other` with `take`, reads the initial result and returns its
/// wire text.
async fn subscribe_and_read(ws: &mut WsStream, query_id: &str, take: u32) -> String {
    send_json(
        ws,
        json!({"type": "subscribe", "queryId": query_id,
               "query": {"table": "other", "take": take}}),
    )
    .await;
    let text = recv_text(ws).await;
    let frame: Value = serde_json::from_str(&text).expect("parse json");
    assert_eq!(frame["type"], json!("queryUpdate"), "{query_id}: {frame}");
    assert_eq!(frame["queryId"], json!(query_id));
    text
}

// RT-044: a reader that holds live results close to the 16 MB outbound cap and
// then falls behind is dropped with a `protocolErr` and a 4400 close, not a
// bare 1006. Every subscribe is accepted (the live total stays under the cap),
// then one write grows every result, so the pushes queued for the reader that
// has stopped reading pass the cap.
#[tokio::test]
async fn rt044_byte_ceiling_drop_sends_protocol_err_and_4400() -> anyhow::Result<()> {
    const CAP: usize = 16 * 1024 * 1024;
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

    // Each subscription is read in full before the next is sent. Distinct
    // `take` values give distinct queries that all cover the row written
    // below. Full queries are added while they fit 100 KB under the cap, then
    // one partial query tops the live total up to that mark.
    let mut reader = ws_connect(addr).await;
    auth(&mut reader, &token, db.as_str()).await;
    let mut live = 0;
    let mut subscribed = 0;
    let mut full = 0;
    while full == 0 || live + full <= CAP - 100_000 {
        let text =
            subscribe_and_read(&mut reader, &format!("q{subscribed}"), 1100 + subscribed).await;
        if full == 0 {
            full = text.len();
        }
        live += text.len();
        subscribed += 1;
    }
    let row = full / 1000;
    let top_up = (CAP - 100_000 - live) / row;
    if top_up > 0 {
        let text = subscribe_and_read(&mut reader, "top-up", u32::try_from(top_up)?).await;
        live += text.len();
    }
    assert!(
        live <= CAP && live > CAP - 400_000,
        "live total {live} not just under {CAP}"
    );

    // A ~60 KB row (the largest a frame carries) grows every full query's result.
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "trigger",
               "txn": {"steps": [{"op": "insert", "table": "other",
                                  "doc": {"x": "z".repeat(60_000)}}]}}),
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

// RT-074: a single result larger than the outbound byte ceiling used to enqueue
// nothing and, with the queue empty, leave the subscriber with neither a result
// nor an error. It is now refused at subscribe time with `subscribeErr`
// (PAYLOAD_TOO_LARGE) and the connection stays open. The writer wake that
// delivers a terminal frame for an oversized frame on an empty queue is covered
// by `over_limit_on_an_empty_queue_wakes_the_writer` in `ws.rs`.
#[tokio::test]
async fn rt074_single_result_over_the_ceiling_is_refused_at_subscribe() -> anyhow::Result<()> {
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

    let refused = recv_json(&mut reader).await;
    assert_eq!(refused["type"], json!("subscribeErr"));
    assert_eq!(refused["queryId"], json!("big"));
    assert_eq!(refused["error"]["code"], json!("PAYLOAD_TOO_LARGE"));

    send_json(&mut reader, json!({"type": "ping"})).await;
    assert_eq!(recv_json(&mut reader).await["type"], json!("pong"));
    Ok(())
}

// A subscribe whose result would push the connection's live results past the
// 16 MB outbound cap is answered with `subscribeErr` (PAYLOAD_TOO_LARGE) at
// subscribe time. Before, it was accepted and the next write that fanned out to
// every subscription closed a reader that was keeping up with 4400. The
// connection stays open, its existing subscriptions keep receiving pushes, and
// an unsubscribe frees the room again.
#[tokio::test]
async fn subscribe_over_the_outbound_cap_is_refused_and_the_connection_stays_open()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db_with_other(&state).await;
    let (token, _) = mint(addr, db.as_str(), "livecap").await;

    // 1500 rows of ~5 KB: one subscription's result is ~7.7 MB, so two live
    // subscriptions fit under 16 MB and a third does not.
    let client = reqwest::Client::new();
    for batch in 0..15 {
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
    let subscribe = |id: &str, take: u32| json!({"type": "subscribe", "queryId": id, "query": {"table": "other", "take": take}});
    for (id, take) in [("q1", 4096), ("q2", 4095)] {
        send_json(&mut reader, subscribe(id, take)).await;
        let first = recv_json(&mut reader).await;
        assert_eq!(first["type"], json!("queryUpdate"), "{id} must fit");
        assert_eq!(first["queryId"], json!(id));
    }

    send_json(&mut reader, subscribe("q3", 4094)).await;
    let refused = recv_json(&mut reader).await;
    assert_eq!(refused["type"], json!("subscribeErr"));
    assert_eq!(refused["queryId"], json!("q3"));
    assert_eq!(refused["error"]["code"], json!("PAYLOAD_TOO_LARGE"));

    // A write fans out to q1 and q2 and must reach both on the open socket;
    // q3 was never registered, so it gets nothing.
    let mut writer = ws_connect(addr).await;
    auth(&mut writer, &token, db.as_str()).await;
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "trigger",
               "txn": {"steps": [{"op": "insert", "table": "other", "doc": {"x": "trigger"}}]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
    let mut pushed = Vec::new();
    for _ in 0..2 {
        let push = recv_json(&mut reader).await;
        assert_eq!(push["type"], json!("queryUpdate"));
        pushed.push(push["queryId"].as_str().expect("queryId").to_string());
    }
    pushed.sort();
    assert_eq!(pushed, ["q1", "q2"]);

    // Unsubscribing returns the bytes: the same query now fits.
    send_json(&mut reader, json!({"type": "unsubscribe", "queryId": "q2"})).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while state.realtime.subs.count_for_db(db.as_str()).await > 1 {
        assert!(Instant::now() < deadline, "unsubscribe never applied");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    send_json(&mut reader, subscribe("q3", 4094)).await;
    let accepted = recv_json(&mut reader).await;
    assert_eq!(accepted["type"], json!("queryUpdate"));
    assert_eq!(accepted["queryId"], json!("q3"));
    Ok(())
}
