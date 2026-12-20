//! Regression tests from adversarial round 4 (build 0868f236): the ws group.
//! One module of the single server integration-test binary (see main.rs).
//!
//! RT-076: `PATCH /admin/token/{id}` narrowing a token's `tables` must apply
//! to its open WS change feeds without a reconnect — the all-tables feed stops
//! delivering ops of the de-scoped table while still-allowed tables keep
//! flowing, and a feed opened on the narrowed-away table is ended with
//! `feedErr` FORBIDDEN.
//! RT-077: `/admin/stream` announces a broadcast lag with an explicit
//! `{"kind":"lagged","missed":n}` frame and keeps streaming instead of dying
//! with an abnormal 1006.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::common::{admin_post, fresh_db, spawn_app, test_state, test_state_with_presence};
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
        match tokio::time::timeout(Duration::from_secs(20), ws.next())
            .await
            .expect("frame within 20s")
            .expect("stream ended")
            .expect("frame ok")
        {
            Message::Text(text) => return serde_json::from_str(&text).expect("parse json"),
            // The /sync ping cycle sends protocol-level keepalives that can
            // interleave with data frames under load; skip them like the
            // server's own reader does (ws.rs skips Ping/Pong on every read).
            Message::Ping(_) | Message::Pong(_) => continue,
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
            // A keepalive must not truncate the drain window.
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            _ => break,
        }
    }
    frames
}

async fn auth(ws: &mut WsStream, token: &str, db: &str) {
    send_json(ws, json!({"type": "auth", "token": token, "db": db})).await;
    assert_eq!(recv_json(ws).await["type"], json!("authOk"));
}

/// Mints a machine token on `db`, returning `(token, tokenId)`.
async fn mint(addr: SocketAddr, db: &str, name: &str) -> (String, String) {
    let resp = admin_post(addr, "/admin/mint-token", json!({"db": db, "name": name})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("mint json");
    (
        body["token"].as_str().expect("token").to_string(),
        body["tokenId"].as_str().expect("tokenId").to_string(),
    )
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

// RT-076: both a no-filter feed and a workItems-only feed must honor a
// mid-stream narrowing of the token's table allowlist.
#[tokio::test]
async fn rt076_narrowing_a_token_stops_its_open_change_feeds_on_the_dropped_table()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let (reader_token, reader_id) = mint(addr, &db, "reader").await;
    let (writer_token, _) = mint(addr, &db, "writer").await;

    let mut feed_ws = ws_connect(addr).await;
    auth(&mut feed_ws, &reader_token, &db).await;
    send_json(
        &mut feed_ws,
        json!({"type": "feedSubscribe", "feedId": "f1"}),
    )
    .await;
    send_json(
        &mut feed_ws,
        json!({"type": "feedSubscribe", "feedId": "f2", "tables": ["workItems"]}),
    )
    .await;

    // Wait for both confirmation frames so the feeds' first allowlist read has
    // happened BEFORE the patch: f2 must be live on workItems when the patch
    // lands, so the narrowing is a genuine mid-stream transition (a feed
    // opened on already-forbidden tables is documented to stay silent).
    for feed_id in ["f1", "f2"] {
        let frame = recv_json(&mut feed_ws).await;
        assert_eq!(frame["type"], json!("feedEvents"), "{feed_id}: {frame}");
        assert_eq!(frame["feedId"], json!(feed_id), "{feed_id}");
        assert_eq!(frame["ops"], json!([]), "{feed_id} confirm");
    }
    patch_tables(addr, &reader_id, json!(["projects"])).await;

    let mut writer = ws_connect(addr).await;
    auth(&mut writer, &writer_token, &db).await;
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "m1", "txn": {"steps": [
            {"op": "insert", "table": "workItems", "doc": work_item("SECRET-1")}
        ]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "m2", "txn": {"steps": [
            {"op": "insert", "table": "projects", "doc": project("kept")}
        ]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));

    let frames = drain(&mut feed_ws, Duration::from_millis(800)).await;
    let f1_projects = frames.iter().any(|f| {
        f["type"] == json!("feedEvents")
            && f["feedId"] == json!("f1")
            && f["ops"]
                .as_array()
                .expect("ops array")
                .iter()
                .any(|op| op["table"] == json!("projects"))
    });
    assert!(
        f1_projects,
        "the all-tables feed stopped delivering in-scope ops: {frames:?}"
    );
    assert!(
        !frames.iter().any(|f| f.to_string().contains("SECRET-1")),
        "de-scoped table's op leaked: {frames:?}"
    );
    let f2_err = frames
        .iter()
        .find(|f| f["type"] == json!("feedErr") && f["feedId"] == json!("f2"))
        .unwrap_or_else(|| panic!("no feedErr for f2: {frames:?}"));
    assert_eq!(f2_err["error"]["code"], json!("FORBIDDEN"));
    assert_eq!(
        f2_err["error"]["message"],
        json!("token is no longer scoped for this feed's tables")
    );

    // The connection stays open and f1 keeps delivering only in-scope ops.
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "m3", "txn": {"steps": [
            {"op": "insert", "table": "workItems", "doc": work_item("SECRET-2")}
        ]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "m4", "txn": {"steps": [
            {"op": "insert", "table": "projects", "doc": project("still-live")}
        ]}}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
    let frames = drain(&mut feed_ws, Duration::from_millis(800)).await;
    let f1_live = frames.iter().any(|f| {
        f["type"] == json!("feedEvents")
            && f["feedId"] == json!("f1")
            && f["ops"]
                .as_array()
                .expect("ops array")
                .iter()
                .any(|op| op["table"] == json!("projects"))
    });
    assert!(
        f1_live,
        "the in-scope feed did not keep delivering after the narrow: {frames:?}"
    );
    assert!(
        !frames.iter().any(|f| f.to_string().contains("SECRET-2")),
        "de-scoped op leaked after the narrow: {frames:?}"
    );
    assert!(
        !frames.iter().any(|f| f["type"] == json!("feedErr")),
        "unexpected feedErr: {frames:?}"
    );
    Ok(())
}

// RT-077: an /admin/stream reader that falls >1024 events behind the op-feed
// broadcast gets an explicit lagged frame and the stream continues, instead of
// the abnormal 1006 (loop `break` on Lagged with no close frame).
#[tokio::test]
async fn rt077_lagged_admin_stream_announces_the_gap_and_stays_open() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // A bare db keeps the burst cheap: only `other{x}` rows, no fixture tables.
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create bare database");
    let db = crate::common::wrap_test_db(name.clone());
    let schema: rtdb_server::schema::SchemaDef = serde_json::from_value(json!({
        "tables": {"other": {"fields": {"x": {"type": "number"}}}}
    }))
    .expect("parse schema");
    rtdb_server::ddl::push_schema(&state.pool, db.as_str(), schema)
        .await
        .expect("push schema");

    // The admin gate reads the bearer at the HTTP upgrade, so the handshake
    // must carry it (a bare ws:// URL cannot).
    let handshake = tokio_tungstenite::tungstenite::http::Request::builder()
        .uri(format!("ws://{addr}/admin/stream?db={db}"))
        .header("Host", addr.to_string())
        .header("Authorization", "Bearer test-admin-key")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        )
        .header("Sec-WebSocket-Version", "13")
        .body(())
        .expect("build upgrade request");
    let (mut stream, resp) = connect_async(handshake)
        .await
        .expect("connect admin stream");
    assert_eq!(
        resp.status(),
        tokio_tungstenite::tungstenite::http::StatusCode::SWITCHING_PROTOCOLS
    );

    // Hold the stream's reads back while the burst runs: the server's stream
    // loop blocks in the socket send once the kernel buffers fill, the
    // broadcast ring (capacity 1024) overwrites, and its next recv reports
    // Lagged. 45k events were needed on this host in the round-4 repro.
    let mut writer = ws_connect(addr).await;
    let (writer_token, _) = mint(addr, db.as_str(), "burst-writer").await;
    auth(&mut writer, &writer_token, db.as_str()).await;
    for batch in 0..45 {
        let docs: Vec<Value> = (0..1000).map(|i| json!({"x": i as f64})).collect();
        send_json(
            &mut writer,
            json!({"type": "mutate", "mutId": format!("burst-{batch}"),
                   "txn": {"steps": [{"op": "insertMany", "table": "other", "docs": docs}]}}),
        )
        .await;
        assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
    }

    // Drain the backlog: the lagged frame must arrive (after the buffered op
    // frames), followed by more frames — the stream survives the lag.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut saw_lagged = None::<u64>;
    let mut gauges_after_lagged = false;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            remaining > Duration::ZERO,
            "no lagged frame + resumed gauge ticks within 30s"
        );
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let frame: Value = serde_json::from_str(&text).expect("parse json");
                if frame["kind"] == json!("lagged") {
                    saw_lagged = Some(
                        frame["missed"]
                            .as_u64()
                            .expect("lagged carries numeric missed"),
                    );
                } else if saw_lagged.is_some() && frame["kind"] == json!("gauges") {
                    gauges_after_lagged = true;
                }
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                panic!("admin stream closed ({frame:?}) instead of announcing the lag")
            }
            Ok(Some(Ok(_))) => continue,
            other => panic!("stream ended without a lagged frame (abnormal 1006): {other:?}"),
        }
        if let Some(missed) = saw_lagged {
            assert!(missed >= 1, "lagged must carry the skipped count: {missed}");
            if gauges_after_lagged {
                break;
            }
        }
    }
    assert!(
        gauges_after_lagged,
        "the stream did not resume its gauge ticks after the lag"
    );
    Ok(())
}

// RT-182: presence room names are identifiers echoed to every room member and
// rendered by GET /admin/presence, so control characters (NUL, ESC/OSC, BEL,
// DEL, C1 — the Unicode Cc class, the IMP-015 token-name rule) are rejected
// with the same BAD_REQUEST "invalid room name" envelope the size cap uses,
// and the socket stays open. A rejected name is never joined, so it can
// never be listed by the admin presence inspector.
#[tokio::test]
async fn rt182_presence_rejects_control_character_room_names() -> anyhow::Result<()> {
    // Presence-enabled state: the rejects below fire before the presence
    // machinery, but the trailing clean join proves a valid room still joins.
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token, _token_id) = mint(addr, &db, "p").await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    for room in [
        "a\u{0000}b\u{001b}]0;pwned\u{0007}c", // NUL + ESC/OSC + BEL
        "r\u{001b}[31mred\u{001b}[0m",         // ANSI color escape
        "x\u{007f}y",                          // DEL
        "y\u{0085}z",                          // C1 NEL
    ] {
        send_json(&mut ws, json!({"type": "presence", "room": room})).await;
        let msg = recv_json(&mut ws).await;
        assert_eq!(msg["type"], json!("presenceErr"), "room {room:?}");
        assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"), "room {room:?}");
        assert_eq!(
            msg["error"]["message"],
            json!("invalid room name"),
            "room {room:?}"
        );
    }

    // The connection survived and a valid room still joins normally.
    send_json(&mut ws, json!({"type": "presence", "room": "clean"})).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("presenceSnapshot"), "clean join: {msg}");
    assert_eq!(msg["room"], json!("clean"));
    Ok(())
}

// IMP-049: a mutate frame whose step DSL fails at parse time answers the
// documented per-mutation `mutateErr` shape (BAD_REQUEST, message naming the
// failing step index) and the connection stays open — the same error family
// an HTTP client gets for the same body. A frame that cannot be attributed
// to a `mutId` still closes with protocolErr + 4400.
#[tokio::test]
async fn imp049_malformed_step_answers_mutate_err_and_keeps_the_socket() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token, _token_id) = mint(addr, &db, "m").await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // expectFields without `value` — rejected at parse time by the step DSL.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "a", "txn": {"steps": [
            {"op": "expectFields", "table": "tags", "id": "x", "expected": [{"path": ["a"]}]}
        ]}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("mutateErr"), "got: {msg}");
    assert_eq!(msg["mutId"], json!("a"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"), "got: {msg}");
    let message = msg["error"]["message"].as_str().expect("message");
    assert!(
        message.contains("txn.steps[0]") && message.contains("missing field `value`"),
        "got: {message}"
    );

    // The socket lives: a later frame is answered normally.
    send_json(&mut ws, json!({"type": "ping"})).await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("pong"));

    // Unattributable (no `mutId`): still a protocol violation with the 4400
    // close, per the README "malformed or out-of-order frame" contract.
    let mut ws2 = ws_connect(addr).await;
    auth(&mut ws2, &token, &db).await;
    send_json(
        &mut ws2,
        json!({"type": "mutate", "txn": {"steps": [
            {"op": "expectFields", "table": "tags", "id": "x", "expected": [{"path": ["a"]}]}
        ]}}),
    )
    .await;
    loop {
        match tokio::time::timeout(Duration::from_secs(20), ws2.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let frame: Value = serde_json::from_str(&text).expect("parse json");
                assert_eq!(frame["type"], json!("protocolErr"), "got: {frame}");
                assert_eq!(frame["error"]["code"], json!("BAD_REQUEST"));
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                assert_eq!(
                    frame.map(|f| u16::from(f.code)),
                    Some(4400u16),
                    "an unattributable frame must still close 4400"
                );
                break;
            }
            other => panic!("expected protocolErr then close 4400, got {other:?}"),
        }
    }
    Ok(())
}
