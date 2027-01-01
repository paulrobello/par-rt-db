use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::common::{
    admin_post, background_guard, fresh_db, mint_user_session, spawn_app, test_state,
    test_state_with_presence, test_state_with_rate_limits, wrap_test_db,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

async fn mint_token(addr: SocketAddr, db: &str) -> String {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "test-token"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("parse mint-token response");
    body["token"].as_str().expect("token").to_string()
}

async fn send_json(ws: &mut WsStream, msg: Value) {
    ws.send(Message::Text(msg.to_string().into()))
        .await
        .expect("send frame");
}

/// The next text frame. The server's liveness Ping may arrive at any time.
async fn recv_json(ws: &mut WsStream) -> Value {
    loop {
        match ws.next().await.expect("stream ended").expect("frame ok") {
            Message::Text(text) => break serde_json::from_str(&text).expect("parse json"),
            Message::Ping(_) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

async fn auth(ws: &mut WsStream, token: &str, db: &str) -> Value {
    send_json(ws, json!({"type": "auth", "token": token, "db": db})).await;
    recv_json(ws).await
}

fn insert_work_item_txn() -> Value {
    json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
        "projectId": "0".repeat(32),
        "title": "item",
        "status": "backlog",
        "order": 1.0,
        "completedAt": null
    }}]})
}

/// Expects the connection to close with an explicit close frame carrying
/// `expected_code` (A4: auth failures close with `4401`, distinct from
/// `4400` for a generic protocol violation). A missing close frame (`None`
/// or `Close(None)`) fails the assertion — a future regression that drops
/// the frame must not pass silently.
async fn expect_close_with_code(ws: &mut WsStream, expected_code: u16) {
    match ws.next().await {
        Some(Ok(Message::Close(Some(frame)))) => {
            assert_eq!(u16::from(frame.code), expected_code);
        }
        other => panic!("expected a close frame with code {expected_code}, got {other:?}"),
    }
}

// (a) auth -> authOk with user.kind == "machine".
#[tokio::test]
async fn auth_with_valid_machine_token_returns_auth_ok() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    let msg = auth(&mut ws, &token, &db).await;

    assert_eq!(msg["type"], json!("authOk"));
    assert_eq!(msg["user"]["kind"], json!("machine"));
    // ARC-013: a client that never mentions `protocolVersion` gets an
    // `authOk` with no `protocolVersion` key — byte-identical to a
    // pre-ARC-013 server for a pre-ARC-013 client.
    assert!(msg.get("protocolVersion").is_none());
    Ok(())
}

// ARC-013: a client that sends `protocolVersion` on `Auth` gets the server's
// `PROTOCOL_VERSION` echoed back on `authOk`.
#[tokio::test]
async fn auth_with_protocol_version_echoes_server_version() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    send_json(
        &mut ws,
        json!({"type": "auth", "token": token, "db": db, "protocolVersion": 1}),
    )
    .await;
    let msg = recv_json(&mut ws).await;

    assert_eq!(msg["type"], json!("authOk"));
    // The echo is the SERVER's version, not the client's request: the client
    // sent 1, the v2 server answers 2 (wire-v2 bundle).
    assert_eq!(msg["protocolVersion"], json!(3));
    Ok(())
}

// ARC-013: a client requesting a protocol version newer than the server's
// gets `authErr { error: { code: "UNSUPPORTED_PROTOCOL" } }` and the
// connection closes with the auth-failure close code.
#[tokio::test]
async fn auth_with_unsupported_protocol_version_returns_auth_err_and_closes() -> anyhow::Result<()>
{
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    send_json(
        &mut ws,
        json!({"type": "auth", "token": token, "db": db, "protocolVersion": 999}),
    )
    .await;
    let msg = recv_json(&mut ws).await;

    assert_eq!(msg["type"], json!("authErr"));
    assert_eq!(msg["error"]["code"], json!("UNSUPPORTED_PROTOCOL"));
    // Not a credential failure — closes with the generic protocol-violation
    // code (4400), not the auth-failure code (4401).
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

// (a2) C1: a pre-auth protocol-level Ping is tolerated (doesn't consume the
// "first message must be auth" slot) and the following auth frame still succeeds. The
// transport layer auto-replies with a Pong to our Ping before any app data; drain that
// first (tungstenite's `_write`/`read_message_frame` queues a Pong reply on any Ping read,
// independent of the app-level handling this test exercises).
#[tokio::test]
async fn protocol_ping_before_auth_frame_is_tolerated() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    ws.send(Message::Ping(Vec::new().into()))
        .await
        .expect("send ping frame");

    match ws.next().await.expect("stream ended").expect("frame ok") {
        Message::Pong(_) => {}
        other => panic!("expected transport-layer auto pong reply, got {other:?}"),
    }

    let msg = auth(&mut ws, &token, &db).await;
    assert_eq!(msg["type"], json!("authOk"));
    Ok(())
}

// (b) bad token -> authErr then stream closes.
#[tokio::test]
async fn auth_with_bad_token_returns_auth_err_and_closes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    let mut ws = ws_connect(addr).await;
    let msg = auth(&mut ws, "bogus-token", &db).await;
    assert_eq!(msg["type"], json!("authErr"));

    expect_close_with_code(&mut ws, 4401).await;
    Ok(())
}

// (c) first message not auth -> closed.
#[tokio::test]
async fn first_message_not_auth_closes_connection() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;

    let mut ws = ws_connect(addr).await;
    send_json(&mut ws, json!({"type": "ping"})).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("authErr"));

    expect_close_with_code(&mut ws, 4401).await;
    Ok(())
}

// (d) subscribe -> initial queryUpdate.
#[tokio::test]
async fn subscribe_returns_initial_query_update() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("queryUpdate"));
    assert_eq!(msg["queryId"], json!("q1"));
    assert_eq!(msg["result"].as_array().expect("docs array").len(), 0);
    Ok(())
}

// (e) mutate over the SAME connection -> mutateOk AND a fresh queryUpdate.
#[tokio::test]
async fn mutate_on_same_connection_returns_mutate_ok_and_query_update() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;

    let mut saw_mutate_ok = false;
    let mut saw_query_update = false;
    for _ in 0..2 {
        let msg = recv_json(&mut ws).await;
        match msg["type"].as_str() {
            Some("mutateOk") => {
                assert_eq!(msg["mutId"], json!("m1"));
                saw_mutate_ok = true;
            }
            Some("queryUpdate") => {
                assert_eq!(msg["queryId"], json!("q1"));
                saw_query_update = true;
            }
            other => panic!("unexpected message type {other:?}"),
        }
    }
    assert!(saw_mutate_ok && saw_query_update);
    Ok(())
}

// (new) two mutates with the same idempotencyKey dedupe: the second replays
// the first's cached results and produces no queryUpdate (fan-out is
// skipped on a cache hit). mutId stays distinct per call (m1, m2) — proving
// it is independent of the dedup key, not the same value.
#[tokio::test]
async fn mutate_with_same_idempotency_key_dedupes_and_skips_fan_out() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "idempotencyKey": "retry-key", "txn": insert_work_item_txn()}),
    )
    .await;

    let mut first_results = None;
    for _ in 0..2 {
        let msg = recv_json(&mut ws).await;
        match msg["type"].as_str() {
            Some("mutateOk") => {
                assert_eq!(msg["mutId"], json!("m1"));
                first_results = Some(msg["results"].clone());
            }
            Some("queryUpdate") => {
                assert_eq!(msg["queryId"], json!("q1"));
            }
            other => panic!("unexpected message type {other:?}"),
        }
    }
    let first_results = first_results.expect("first mutateOk");

    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "idempotencyKey": "retry-key", "txn": insert_work_item_txn()}),
    )
    .await;
    let second = recv_json(&mut ws).await;
    assert_eq!(second["type"], json!("mutateOk"));
    assert_eq!(second["mutId"], json!("m2"));
    assert_eq!(second["results"], first_results);

    let drained = tokio::time::timeout(Duration::from_millis(300), ws.next()).await;
    assert!(
        drained.is_err(),
        "expected no further message after deduped mutate, got {drained:?}"
    );
    Ok(())
}

// (f) mutate from a SECOND authed connection -> first connection receives queryUpdate.
#[tokio::test]
async fn mutate_from_second_connection_pushes_update_to_first() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws1 = ws_connect(addr).await;
    auth(&mut ws1, &token, &db).await;
    send_json(
        &mut ws1,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws1).await; // initial queryUpdate

    let mut ws2 = ws_connect(addr).await;
    auth(&mut ws2, &token, &db).await;
    send_json(
        &mut ws2,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mutate_ok = recv_json(&mut ws2).await;
    assert_eq!(mutate_ok["type"], json!("mutateOk"));

    let update = recv_json(&mut ws1).await;
    assert_eq!(update["type"], json!("queryUpdate"));
    assert_eq!(update["queryId"], json!("q1"));
    Ok(())
}

// (g) subscribe to unknown index -> subscribeErr with BAD_REQUEST.
#[tokio::test]
async fn subscribe_to_unknown_index_returns_subscribe_err() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems", "index": "no_such_index"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"));
    assert_eq!(msg["queryId"], json!("q1"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    Ok(())
}

// ENH-005 Task 4 (h): a machine token scoped to `["projects"]` cannot subscribe
// to `workItems` — the table-scope gate fires inside `execute_query` (the
// subscribe path's initial run in `handle_subscribe`) AND again inside
// `subs::register` as defense-in-depth. Either way the client sees a
// `subscribeErr` carrying `FORBIDDEN`. Minted directly via the token helper
// because the admin HTTP route doesn't yet accept `tables`.
#[tokio::test]
async fn subscribe_on_forbidden_table_returns_subscribe_err_for_scoped_token() -> anyhow::Result<()>
{
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    let (_, scoped) = rtdb_server::auth::tokens::mint_token(
        &state.pool,
        &db,
        "scoped",
        None,
        false,
        Some(&["projects".to_string()]),
    )
    .await
    .expect("mint scoped token");

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &scoped, &db).await;

    // Subscribe to the forbidden table → subscribeErr / FORBIDDEN.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"));
    assert_eq!(msg["queryId"], json!("q1"));
    assert_eq!(msg["error"]["code"], json!("FORBIDDEN"));

    // Subscribe to the allowed table → initial queryUpdate (empty Docs).
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q2", "query": {"table": "projects"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("queryUpdate"));
    assert_eq!(msg["queryId"], json!("q2"));
    Ok(())
}

// (h) unsubscribe then mutate -> no further queryUpdate (drain with timeout).
#[tokio::test]
async fn unsubscribe_then_mutate_sends_no_further_update() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    send_json(&mut ws, json!({"type": "unsubscribe", "queryId": "q1"})).await;
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;

    let mutate_ok = recv_json(&mut ws).await;
    assert_eq!(mutate_ok["type"], json!("mutateOk"));

    let drained = tokio::time::timeout(Duration::from_millis(300), ws.next()).await;
    assert!(
        drained.is_err(),
        "expected no further message, got {drained:?}"
    );
    Ok(())
}

// (i) ping -> pong.
#[tokio::test]
async fn ping_returns_pong() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(&mut ws, json!({"type": "ping"})).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("pong"));
    Ok(())
}

// F1: revoking a machine token mid-session denies its next mutate on the SAME
// open connection (MutateErr UNAUTHORIZED) without closing it — the
// connection stays usable afterward (verified via a subsequent ping/pong).
#[tokio::test]
async fn revoked_machine_token_denies_mutate_but_keeps_connection_usable() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "test-token"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("parse mint-token response");
    let token_id = body["tokenId"].as_str().expect("tokenId").to_string();
    let token = body["token"].as_str().expect("token").to_string();

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("queryUpdate"));

    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_mutate_ok = false;
    let mut saw_query_update = false;
    for _ in 0..2 {
        let msg = recv_json(&mut ws).await;
        match msg["type"].as_str() {
            Some("mutateOk") => saw_mutate_ok = true,
            Some("queryUpdate") => saw_query_update = true,
            other => panic!("unexpected message type {other:?}"),
        }
    }
    assert!(
        saw_mutate_ok && saw_query_update,
        "subscribe+mutate OK before revocation"
    );

    let resp = admin_post(addr, "/admin/revoke-token", json!({"tokenId": token_id})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // RT-008 closure policy: same open connection, revoked token — the
    // mutate is refused via the closing `authErr` and the socket closes
    // (4401); a revoked credential must not keep a live fan-out session.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": insert_work_item_txn()}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("authErr"));
    assert_eq!(msg["error"]["code"], json!("UNAUTHORIZED"));
    expect_close_with_code(&mut ws, 4401).await;
    Ok(())
}

// Rate limit: >200 messages within the rolling 10s window closes the connection.
#[tokio::test]
async fn rate_limit_exceeded_closes_connection() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    for _ in 0..201 {
        send_json(&mut ws, json!({"type": "ping"})).await;
    }

    let mut saw_protocol_err = false;
    for _ in 0..201 {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let value: Value = serde_json::from_str(&text)?;
                if value["type"] == json!("protocolErr") {
                    saw_protocol_err = true;
                    assert_eq!(value["error"]["code"], json!("BAD_REQUEST"));
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => break,
            Some(Ok(_)) => {}
            Some(Err(_)) => break,
        }
    }
    assert!(
        saw_protocol_err,
        "expected a protocolErr for exceeding the rate limit"
    );
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

/// Sends protocol pings, one more than the rate limit at a time, until a frame
/// satisfies `is_refusal`. Another burst follows once the last one is answered,
/// or after a silence longer than the limiter's window (PONGs can coalesce), so
/// a server slower than the window gets more and, on a fast one, the close does
/// not race unread input.
async fn flood_pings_until(ws: &mut WsStream, is_refusal: fn(&Message) -> bool) -> Message {
    tokio::time::timeout(Duration::from_secs(300), async {
        let mut owed = 0;
        loop {
            if owed == 0 {
                // A send fails once the server has closed: the refusal is
                // then already on its way.
                for _ in 0..201 {
                    let _ = ws.feed(Message::Ping(Vec::new().into())).await;
                }
                let _ = ws.flush().await;
                owed = 201;
            }
            let Ok(next) = tokio::time::timeout(Duration::from_secs(15), ws.next()).await else {
                owed = 0;
                continue;
            };
            match next.expect("stream ended").expect("frame ok") {
                msg if is_refusal(&msg) => break msg,
                Message::Pong(_) => owed -= 1,
                Message::Ping(_) | Message::Text(_) => {}
                other => panic!("expected the refusal, got {other:?}"),
            }
        }
    })
    .await
    .expect("the flood was never refused")
}

/// Floods `/sync` with pings and expects the text flood's answer: the
/// `error_type` frame, then `4400`.
async fn expect_ping_flood_refused(ws: &mut WsStream, error_type: &str) {
    let refusal = flood_pings_until(ws, |msg| matches!(msg, Message::Text(_))).await;
    let Message::Text(text) = refusal else {
        unreachable!()
    };
    let msg: Value = serde_json::from_str(&text).expect("json");
    assert_eq!(msg["type"], json!(error_type));
    assert_eq!(msg["error"]["message"], json!("rate limit exceeded"));
    // Pongs already owed may still precede the close.
    loop {
        match ws.next().await.expect("stream ended").expect("frame ok") {
            Message::Pong(_) | Message::Ping(_) => {}
            Message::Close(Some(frame)) => break assert_eq!(u16::from(frame.code), 4400),
            other => panic!("expected a close frame with code 4400, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn protocol_ping_flood_is_rate_limited() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    expect_ping_flood_refused(&mut ws, "protocolErr").await;
    Ok(())
}

#[tokio::test]
async fn protocol_ping_flood_before_auth_is_rate_limited() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;

    let mut ws = ws_connect(addr).await;
    expect_ping_flood_refused(&mut ws, "authErr").await;
    Ok(())
}

fn fragment(payload: &str, op: Data, fin: bool) -> Message {
    Message::Frame(Frame::message(
        payload.as_bytes().to_vec(),
        OpCode::Data(op),
        fin,
    ))
}

/// Starts a message it never finishes, then sends empty continuation frames
/// until the server answers. Each frame spells its zero length the long way
/// (14 bytes).
async fn expect_fragment_flood_refused(mut ws: WsStream, error_type: &str) {
    ws.send(fragment("{", Data::Text, false))
        .await
        .expect("send first fragment");
    let MaybeTlsStream::Plain(tcp) = ws.get_mut() else {
        panic!("plain stream expected");
    };
    let (mut read, mut write) = tcp.split();
    let mut empty = vec![0x00, 0xff];
    empty.extend_from_slice(&[0; 12]);
    let batch = empty.repeat(4096);
    let flood = async { while write.write_all(&batch).await.is_ok() {} };
    let answer = async {
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        // Ends with the close frame: opcode 8, a 2-byte payload, code 4400.
        while !out.windows(4).any(|w| w == [0x88, 0x02, 0x11, 0x30]) {
            let n = read.read(&mut buf).await.expect("read the refusal");
            assert!(n > 0, "closed without a close frame");
            out.extend_from_slice(&buf[..n]);
        }
        String::from_utf8_lossy(&out).into_owned()
    };
    let answer = tokio::time::timeout(Duration::from_secs(300), async {
        tokio::pin!(answer);
        tokio::select! {
            out = &mut answer => out,
            () = flood => answer.await,
        }
    })
    .await
    .expect("the flood was never refused");
    assert!(answer.contains(error_type), "{answer}");
    assert!(answer.contains("rate limit exceeded"), "{answer}");
}

#[tokio::test]
async fn fragment_flood_is_closed() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    // Without this the server must read faster than the bucket refills.
    let _no_refill = rtdb_server::serve::stop_byte_meter_refill();
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    expect_fragment_flood_refused(ws, "protocolErr").await;
    Ok(())
}

#[tokio::test]
async fn fragment_flood_before_auth_is_closed() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;

    expect_fragment_flood_refused(ws_connect(addr).await, "authErr").await;
    Ok(())
}

// The byte allowance is out of reach of a client inside the documented limits.
#[tokio::test]
async fn full_size_messages_inside_the_frame_rate_pass() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    let frame = padded_frame(64 * 1024);
    let (head, tail) = frame.split_at(1000);
    for i in 0..199 {
        if i % 10 == 0 {
            ws.feed(fragment(head, Data::Text, false)).await?;
            ws.send(fragment(tail, Data::Continue, true)).await?;
        } else {
            send_raw(&mut ws, frame.clone()).await;
        }
        assert_eq!(recv_json(&mut ws).await["type"], json!("pong"), "{i}");
    }
    Ok(())
}

// IMP-010 (adversarial round 1): a frame that fails to decode on an
// authenticated connection is answered with `protocolErr`, not `authErr`.
// `authErr` reads as a rejected credential to a client that treats that frame
// as terminal — the ts-client, for one, drops to `unauthenticated` and stops
// reconnecting — and the old fixed "malformed message" named no field. The
// message now carries serde's own text with the path to the field, the same
// detail the HTTP surface gives for a bad body.
#[tokio::test]
async fn malformed_post_auth_frame_answers_protocol_err_naming_the_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // `limit` is not a query field. The frame names no `queryId`, so there is
    // no one subscription to answer.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "query": {"table": "workItems", "limit": 1}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("protocolErr"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    let message = msg["error"]["message"].as_str().expect("message");
    assert!(
        message.starts_with("malformed subscribe frame: query.limit: unknown field `limit`"),
        "the message must name the frame, the field and its path, got: {message}"
    );
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

/// Sends `frame` verbatim and returns the reply, then proves the same socket
/// still answers a ping.
async fn answered_in_place(ws: &mut WsStream, frame: &str) -> Value {
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send frame");
    let reply = recv_json(ws).await;
    send_json(ws, json!({"type": "ping"})).await;
    assert_eq!(recv_json(ws).await["type"], json!("pong"), "after {frame}");
    reply
}

// r3-clients-01: the clients resend live registrations on every session, so an
// undecodable one that closes the socket closes every later socket too.
#[tokio::test]
async fn undecodable_registration_is_refused_on_its_own_id() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    for (frame, kind, id_key, reply_type) in [
        (
            r#"{"type":"subscribe","queryId":"a","query":{"table":"workItems","take":-1}}"#,
            "subscribe",
            "queryId",
            "subscribeErr",
        ),
        (
            r#"{"type":"subscribe","queryId":"b","query":{"table":"workItems","search":{"index":"i","query":"party \ud83c"}}}"#,
            "subscribe",
            "queryId",
            "subscribeErr",
        ),
        (
            r#"{"type":"presence","room":"r","state":{"name":"\ud83c"}}"#,
            "presence",
            "room",
            "presenceErr",
        ),
        (
            r#"{"type":"presenceState","room":"r","state":{"name":"\ud83c"}}"#,
            "presenceState",
            "room",
            "presenceErr",
        ),
        (
            r#"{"type":"feedSubscribe","feedId":"f","since":1.5}"#,
            "feedSubscribe",
            "feedId",
            "feedErr",
        ),
    ] {
        let msg = answered_in_place(&mut ws, frame).await;
        assert_eq!(msg["type"], json!(reply_type), "{frame}: {msg}");
        let sent: Value = serde_json::from_str(&frame.replace("\\ud83c", "x"))?;
        assert_eq!(msg[id_key], sent[id_key], "{frame}");
        assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"), "{frame}");
        let message = msg["error"]["message"].as_str().expect("message");
        assert!(
            message.starts_with(&format!("malformed {kind} frame: ")),
            "{frame}: {message}"
        );
    }
    Ok(())
}

// r3-clients-02: a mutation closed with 4400 goes back to the head of the
// client's offline queue and is replayed for ever.
#[tokio::test]
async fn mutate_with_a_lone_surrogate_answers_mutate_err() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    let msg = answered_in_place(
        &mut ws,
        r#"{"type":"mutate","mutId":"m","txn":{"steps":[{"op":"insert","table":"workItems","doc":{"title":"party \ud83c"}}]}}"#,
    )
    .await;
    assert_eq!(msg["type"], json!("mutateErr"), "{msg}");
    assert_eq!(msg["mutId"], json!("m"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    Ok(())
}

// IMP-010: the path reaches into nested frames — a bad step op is reported
// at `txn.steps[0].op`, and a frame that is not JSON at all gets serde's
// syntax error with no path prefix.
#[tokio::test]
async fn malformed_post_auth_frame_message_carries_the_nested_path() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    // IMP-049: a step the step DSL rejects at parse time is that mutation's
    // failure, not a connection-wide protocol violation — the frame carries
    // a `mutId` and the txn still parses as an object, so the documented
    // `mutateErr` shape answers in place and the socket stays open.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m", "txn": {"steps": [{"op": "nope", "table": "workItems"}]}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("mutateErr"));
    assert_eq!(msg["mutId"], json!("m"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    let message = msg["error"]["message"].as_str().expect("message");
    assert!(
        message.starts_with("malformed mutate frame: txn.steps[0]")
            && message.contains("unknown variant `nope`"),
        "the path must reach the offending step, got: {message}"
    );
    // The connection survived: a later frame is answered normally.
    send_json(&mut ws, json!({"type": "ping"})).await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("pong"));

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    ws.send(Message::Text(r#"{"type":"ping""#.into()))
        .await
        .expect("send frame");
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("protocolErr"));
    let message = msg["error"]["message"].as_str().expect("message");
    assert!(
        message.starts_with("malformed message: EOF while parsing an object at line 1 column 14"),
        "got: {message}"
    );
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

// RT-024 (adversarial round 1): a subscribe refused by `maxSubsPerDb` gets
// only `subscribeErr`. Pre-fix the committer ran the query and queued the
// initial `QueryUpdate` before the cap check, so the client saw a result and
// then an error for the same queryId — data that was never kept live — and
// every refused subscribe still cost a full query.
#[tokio::test]
async fn subscribe_over_subs_cap_gets_subscribe_err_without_initial_query_update()
-> anyhow::Result<()> {
    let state = test_state().await;
    state
        .runtime
        .hot
        .store(Arc::new(rtdb_server::config::HotConfig {
            max_subs_per_db: 2,
            ..crate::common::test_hot()
        }));
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    for qid in ["q1", "q2"] {
        send_json(
            &mut ws,
            json!({"type": "subscribe", "queryId": qid, "query": {"table": "workItems"}}),
        )
        .await;
        let msg = recv_json(&mut ws).await;
        assert_eq!(
            msg["type"],
            json!("queryUpdate"),
            "still under the cap of 2"
        );
        assert_eq!(msg["queryId"], json!(qid));
    }

    // The third subscribe is over the cap: the FIRST frame back must be the
    // refusal — no initial result may precede it.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q3", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"));
    assert_eq!(msg["queryId"], json!("q3"));
    assert_eq!(msg["error"]["code"], json!("QUOTA_EXCEEDED"));

    // A write that changes every `workItems` result reaches the two live
    // subscriptions only — the refused one was never registered.
    let mut writer = ws_connect(addr).await;
    auth(&mut writer, &token, &db).await;
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let reply = recv_json(&mut writer).await;
    assert_eq!(reply["type"], json!("mutateOk"));

    let mut updated = BTreeSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while updated.len() < 2 {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let frame = tokio::time::timeout(left, ws.next())
            .await
            .expect("both live subscriptions get the update");
        match frame {
            Some(Ok(Message::Text(text))) => {
                let value: Value = serde_json::from_str(&text)?;
                if value["type"] != json!("queryUpdate") {
                    continue;
                }
                let qid = value["queryId"].as_str().expect("queryId");
                assert_ne!(qid, "q3", "a refused subscribe must never be pushed to");
                updated.insert(qid.to_string());
            }
            other => panic!("connection dropped while waiting for updates: {other:?}"),
        }
    }
    Ok(())
}

/// A WS text frame of exactly `bytes` bytes: a `ping` carrying one padded
/// field (extra fields on a `ping` are ignored).
fn padded_frame(bytes: usize) -> String {
    let overhead = r#"{"type":"ping","pad":""}"#.len();
    format!(
        r#"{{"type":"ping","pad":"{}"}}"#,
        "a".repeat(bytes - overhead)
    )
}

async fn send_raw(ws: &mut WsStream, frame: String) {
    ws.send(Message::Text(frame.into()))
        .await
        .expect("send frame");
}

// RT-030 (adversarial round 1): an oversized frame is refused with the
// documented answer — an error frame naming the reason, then `4400`. Pre-fix
// the protocol layer rejected the frame at its own limit first, so the socket
// was dropped with no close frame at all (1006), and before `authOk` the
// client was told `UNAUTHORIZED`.
#[tokio::test]
async fn oversized_frame_is_refused_with_the_documented_error_and_4400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // The cap is inclusive: 64 KB exactly is a valid frame.
    send_raw(&mut ws, padded_frame(64 * 1024)).await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("pong"));

    // One byte over.
    send_raw(&mut ws, padded_frame(64 * 1024 + 1)).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("protocolErr"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    assert_eq!(msg["error"]["message"], json!("frame too large"));
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

#[tokio::test]
async fn oversized_frame_before_auth_is_refused_with_4400_not_unauthorized() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let mut ws = ws_connect(addr).await;

    send_raw(&mut ws, padded_frame(70_000)).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("authErr"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    assert_eq!(msg["error"]["message"], json!("frame too large"));
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

// RT-030: a frame past the protocol layer's own limit is refused too. The
// server cannot read that frame's payload, so this answer is best effort —
// the reader runs alongside the send, as any client that reads while it
// writes would.
#[tokio::test]
async fn frame_over_the_protocol_limit_is_refused_best_effort() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    let (mut sink, mut stream) = ws.split();
    let sender = tokio::spawn(async move {
        // Fails once the server drops its end; the frames below are the test.
        let _ = sink.send(Message::Text(padded_frame(200_000).into())).await;
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let msg = loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, stream.next()).await {
            // The server's protocol-level keepalive may land first.
            Ok(Some(Ok(Message::Ping(_)))) => continue,
            Ok(Some(Ok(Message::Text(text)))) => break serde_json::from_str::<Value>(&text)?,
            Ok(other) => panic!("expected the protocolErr frame, got {other:?}"),
            Err(_) => panic!("the refusal did not arrive before the deadline"),
        }
    };
    assert_eq!(msg["type"], json!("protocolErr"));
    assert_eq!(msg["error"]["message"], json!("frame too large"));
    match tokio::time::timeout(Duration::from_secs(10), stream.next()).await {
        Ok(Some(Ok(Message::Close(frame)))) => {
            assert_eq!(frame.map(|frame| u16::from(frame.code)), Some(4400));
        }
        other => panic!("expected a close frame with code 4400, got {other:?}"),
    }
    sender.abort();
    Ok(())
}

// IMP-005 (adversarial round 1): the replies a client is already owed are
// delivered before the error that ends its connection. Pre-fix the protocol
// error was written straight to the socket, past the outbound queue, so a
// client that sent valid frames and then a bad one lost the replies to the
// valid ones — `mutateOk` for a write that HAD been applied included.
#[tokio::test]
async fn queued_replies_are_delivered_before_the_closing_error() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // All sent back-to-back and none read until the end: a committed write,
    // 150 pings (under the 200-frames-per-10 s limit), then a frame that does
    // not decode (`limit` is not a query field).
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    for _ in 0..150 {
        send_json(&mut ws, json!({"type": "ping"})).await;
    }
    send_json(
        &mut ws,
        json!({"type": "subscribe", "query": {"table": "workItems", "limit": 1}}),
    )
    .await;

    let mut saw_mutate_ok = false;
    let mut pongs = 0;
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let value: Value = serde_json::from_str(&text)?;
                match value["type"].as_str().expect("type") {
                    "mutateOk" => {
                        assert_eq!(value["mutId"], json!("m1"));
                        saw_mutate_ok = true;
                    }
                    "pong" => {
                        pongs += 1;
                        assert!(pongs <= 150, "more pongs than pings were sent");
                    }
                    "protocolErr" => {
                        assert_eq!(value["error"]["code"], json!("BAD_REQUEST"));
                        break;
                    }
                    other => panic!("unexpected frame before the close: {other}"),
                }
            }
            other => panic!("expected the protocolErr before the socket closed, got {other:?}"),
        }
    }
    assert!(
        saw_mutate_ok,
        "the reply to a committed write queued before the bad frame must arrive"
    );
    assert_eq!(
        pongs, 150,
        "every reply queued before the bad frame arrives first"
    );
    expect_close_with_code(&mut ws, 4400).await;
    Ok(())
}

// F2: schedule a one-shot over WS -> scheduleOk with an id; cancel it over the
// same connection -> scheduleAck ok:true. `afterMs` is set well into the
// future so the scheduler loop cannot claim+fire the job before our cancel
// arrives (a 0ms job races the scheduler and flakes).
#[tokio::test]
async fn schedule_one_shot_over_ws() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(
        &mut ws,
        json!({
            "type": "schedule", "scheduleId": "s1",
            "when": {"type": "afterMs", "ms": 60_000},
            "txn": {"steps": [{"op": "insert", "table": "workItems", "doc": {"projectId": "0".repeat(32), "title": "scheduled", "status": "backlog", "order": 1.0, "completedAt": null}}]}
        }),
    )
    .await;
    let reply = recv_json(&mut ws).await;
    assert_eq!(reply["type"], json!("scheduleOk"));
    assert_eq!(reply["scheduleId"], json!("s1"));
    let id = reply["id"].as_str().expect("id").to_string();

    send_json(
        &mut ws,
        json!({"type": "cancelSchedule", "scheduleId": "s2", "id": id}),
    )
    .await;
    let ack = recv_json(&mut ws).await;
    assert_eq!(ack["type"], json!("scheduleAck"));
    assert_eq!(ack["scheduleId"], json!("s2"));
    assert_eq!(ack["ok"], json!(true));
    Ok(())
}

// F3: a garbage cron expr is rejected at resolve_when time -> scheduleErr.
#[tokio::test]
async fn schedule_rejects_bad_cron() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(
        &mut ws,
        json!({
            "type": "schedule", "scheduleId": "s1",
            "when": {"type": "cron", "expr": "garbage"},
            "txn": {"steps": []}
        }),
    )
    .await;
    let reply = recv_json(&mut ws).await;
    assert_eq!(reply["type"], json!("scheduleErr"));
    assert_eq!(reply["scheduleId"], json!("s1"));
    Ok(())
}

// F4: listSchedules -> listSchedulesOk echoing the caller's scheduleId.
#[tokio::test]
async fn list_schedules_over_ws() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    send_json(
        &mut ws,
        json!({"type": "listSchedules", "scheduleId": "l1"}),
    )
    .await;
    let reply = recv_json(&mut ws).await;
    assert_eq!(reply["type"], json!("listSchedulesOk"));
    assert_eq!(reply["scheduleId"], json!("l1"));
    assert!(reply["schedules"].is_array());
    Ok(())
}

// F5: pause and resume round-trip over WS. Schedules a far-future one-shot,
// pauses it (pending -> paused, ack ok:true), then resumes it (paused ->
// pending, ack ok:true), then cancels to clean up. The large afterMs keeps the
// scheduler from claiming/firing the job mid-test, mirroring F2's anti-flake
// guard. Covers the reactive WS path directly — pause/resume were previously
// exercised only at the scheduler (set_paused) and client layers.
#[tokio::test]
async fn pause_and_resume_over_ws() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // Schedule a one-shot far enough out that the scheduler cannot fire it first.
    send_json(
        &mut ws,
        json!({
            "type": "schedule", "scheduleId": "s1",
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": {"steps": [{"op": "insert", "table": "workItems", "doc": {"projectId": "0".repeat(32), "title": "scheduled", "status": "backlog", "order": 1.0, "completedAt": null}}]}
        }),
    )
    .await;
    let reply = recv_json(&mut ws).await;
    assert_eq!(reply["type"], json!("scheduleOk"));
    assert_eq!(reply["scheduleId"], json!("s1"));
    let id = reply["id"].as_str().expect("id").to_string();

    // Pause: pending -> paused.
    send_json(
        &mut ws,
        json!({"type": "pauseSchedule", "scheduleId": "p1", "id": id}),
    )
    .await;
    let ack = recv_json(&mut ws).await;
    assert_eq!(ack["type"], json!("scheduleAck"));
    assert_eq!(ack["scheduleId"], json!("p1"));
    assert_eq!(ack["ok"], json!(true));

    // Resume: paused -> pending.
    send_json(
        &mut ws,
        json!({"type": "resumeSchedule", "scheduleId": "r1", "id": id}),
    )
    .await;
    let ack = recv_json(&mut ws).await;
    assert_eq!(ack["type"], json!("scheduleAck"));
    assert_eq!(ack["scheduleId"], json!("r1"));
    assert_eq!(ack["ok"], json!(true));

    // Clean up so the far-future job does not linger.
    send_json(
        &mut ws,
        json!({"type": "cancelSchedule", "scheduleId": "c1", "id": id}),
    )
    .await;
    let ack = recv_json(&mut ws).await;
    assert_eq!(ack["ok"], json!(true));
    Ok(())
}

// --- Phase 5: /sync admin bypass -----------------------------------------

// An admin OAuth session is admitted to a database it is NOT allowlisted for
// (is_admin bypasses authorize at the handshake); a non-admin is rejected.
#[tokio::test]
async fn admin_ws_bypasses_authorize_for_any_db() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let admin_email = format!("wsadmin-{suffix}@example.com");
    let admin_tok = mint_user_session(&pool, &format!("u-wsadmin-{suffix}"), &admin_email).await;
    sqlx::query("INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, NULL, $2)")
        .bind(&admin_email)
        .bind(rtdb_server::db::now_ms())
        .execute(&pool)
        .await?;

    // Admin: admitted even though not allowlisted for `db`.
    let mut ws = ws_connect(addr).await;
    let msg = auth(&mut ws, &admin_tok, &db).await;
    assert_eq!(msg["type"], json!("authOk"));

    // Non-admin (no admins row, not allowlisted): rejected + closed 4401.
    let stranger_tok = mint_user_session(
        &pool,
        &format!("u-stranger-{suffix}"),
        &format!("stranger-{suffix}@example.com"),
    )
    .await;
    let mut ws2 = ws_connect(addr).await;
    let msg = auth(&mut ws2, &stranger_tok, &db).await;
    assert_eq!(msg["type"], json!("authErr"));
    expect_close_with_code(&mut ws2, 4401).await;
    Ok(())
}

// An admin can Subscribe over /sync to a database they're not allowlisted for
// (the per-op authorize is bypassed): the subscription returns its initial
// queryUpdate, not a subscribeErr.
#[tokio::test]
async fn admin_ws_subscribe_bypasses_authorize() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let admin_email = format!("wssub-{suffix}@example.com");
    let admin_tok = mint_user_session(&pool, &format!("u-wssub-{suffix}"), &admin_email).await;
    sqlx::query("INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, NULL, $2)")
        .bind(&admin_email)
        .bind(rtdb_server::db::now_ms())
        .execute(&pool)
        .await?;

    let mut ws = ws_connect(addr).await;
    let msg = auth(&mut ws, &admin_tok, &db).await;
    assert_eq!(msg["type"], json!("authOk"));

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("queryUpdate"));
    assert_eq!(msg["queryId"], json!("q1"));
    Ok(())
}

// Per-token/per-db rate limiting (shared with HTTP via rate_limit::evaluate):
// with per_token_rpm = 3, the first 3 mutates succeed and the 4th in the same
// minute returns a mutateErr RATE_LIMITED with a positive retryAfter — and the
// connection stays open (a subsequent ping still pongs). Mirrors the HTTP
// assertions in rate_limit_test over the WS transport.
#[tokio::test]
async fn ws_mutate_rate_limited_keeps_connection_open() -> anyhow::Result<()> {
    let state = test_state_with_rate_limits(3, 0).await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    let txn = insert_work_item_txn();
    for i in 1..=3 {
        send_json(
            &mut ws,
            json!({"type": "mutate", "mutId": format!("ok-{i}"), "txn": txn.clone()}),
        )
        .await;
        let msg = recv_json(&mut ws).await;
        assert_eq!(
            msg["type"],
            json!("mutateOk"),
            "mutate {i} under the per-token limit should succeed: {msg}"
        );
    }

    // 4th in the same minute → mutateErr RATE_LIMITED with a retryAfter hint.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "limited", "txn": txn}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("mutateErr"));
    assert_eq!(msg["mutId"], json!("limited"));
    assert_eq!(msg["error"]["code"], json!("RATE_LIMITED"));
    let retry_after = msg["error"]["retryAfter"]
        .as_u64()
        .expect("retryAfter present");
    assert!(
        (1..=60).contains(&retry_after),
        "retryAfter within one fixed-window minute: got {retry_after}"
    );

    // Connection stays open: a ping on the same socket still pongs.
    send_json(&mut ws, json!({"type": "ping"})).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("pong"));
    Ok(())
}

// Same gate on Subscribe: 3 subscribes return their initial queryUpdate, the
// 4th returns subscribeErr RATE_LIMITED, and the connection stays open.
#[tokio::test]
async fn ws_subscribe_rate_limited_keeps_connection_open() -> anyhow::Result<()> {
    let state = test_state_with_rate_limits(3, 0).await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    for i in 1..=3 {
        send_json(
            &mut ws,
            json!({"type": "subscribe", "queryId": format!("q{i}"), "query": {"table": "workItems"}}),
        )
        .await;
        let msg = recv_json(&mut ws).await;
        assert_eq!(
            msg["type"],
            json!("queryUpdate"),
            "subscribe {i} should return its initial queryUpdate: {msg}"
        );
    }

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "qlim", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"));
    assert_eq!(msg["queryId"], json!("qlim"));
    assert_eq!(msg["error"]["code"], json!("RATE_LIMITED"));
    let retry_after = msg["error"]["retryAfter"]
        .as_u64()
        .expect("retryAfter present");
    assert!(
        (1..=60).contains(&retry_after),
        "retryAfter within one fixed-window minute: got {retry_after}"
    );

    send_json(&mut ws, json!({"type": "ping"})).await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("pong"));
    Ok(())
}

// (ro1) A read-only machine token connecting over WS is authed (authOk), but
// its Mutate frame is rejected with mutateErr FORBIDDEN. The WS Mutate
// read-only gate landed in ENH-005 Task 3 but had no WS test coverage — this
// establishes the read-only-over-WS pattern (mint directly with read_only=true
// via auth::tokens::mint_token, since the /admin/mint-token helper can't set
// the flag, then connect with the shared `auth` helper).
#[tokio::test]
async fn read_only_token_ws_mutate_is_forbidden() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    let (_id, ro_token) =
        rtdb_server::auth::tokens::mint_token(&state.pool, &db, "ro", None, true, None)
            .await
            .expect("mint read-only token");

    let mut ws = ws_connect(addr).await;
    let msg = auth(&mut ws, &ro_token, &db).await;
    assert_eq!(msg["type"], json!("authOk"));

    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("mutateErr"));
    assert_eq!(msg["mutId"], json!("m1"));
    assert_eq!(msg["error"]["code"], json!("FORBIDDEN"));

    Ok(())
}

// (ro2) A read-only machine token cannot manage scheduled jobs over WS: each
// of cancelSchedule/pauseSchedule/resumeSchedule returns a scheduleAck with
// ok:false and error.code FORBIDDEN. The job is created on a separate
// full-access connection, then the read-only token attempts to tamper with it
// — covering the new WS gate in run_simple_schedule (ENH-005 follow-up: the
// schedule-create arm was gated, but the manage arms were not).
#[tokio::test]
async fn read_only_token_ws_cannot_manage_schedule() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let full_token = mint_token(addr, &db).await;

    // Connection 1 (full-access): schedule a far-future one-shot so the
    // scheduler loop cannot claim+fire it before the manage frames land.
    let mut ws_full = ws_connect(addr).await;
    auth(&mut ws_full, &full_token, &db).await;
    send_json(
        &mut ws_full,
        json!({
            "type": "schedule", "scheduleId": "s1",
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": {"steps": [{"op": "insert", "table": "workItems", "doc": {
                "projectId": "0".repeat(32),
                "title": "scheduled",
                "status": "backlog",
                "order": 1.0,
                "completedAt": null
            }}]}
        }),
    )
    .await;
    let reply = recv_json(&mut ws_full).await;
    assert_eq!(reply["type"], json!("scheduleOk"));
    let id = reply["id"].as_str().expect("id").to_string();

    // Connection 2 (read-only): each manage arm is forbidden.
    let (_id, ro_token) =
        rtdb_server::auth::tokens::mint_token(&state.pool, &db, "ro", None, true, None)
            .await
            .expect("mint read-only token");
    let mut ws = ws_connect(addr).await;
    let msg = auth(&mut ws, &ro_token, &db).await;
    assert_eq!(msg["type"], json!("authOk"));

    for (frame_ty, sched_id) in [
        ("pauseSchedule", "p1"),
        ("resumeSchedule", "r1"),
        ("cancelSchedule", "c1"),
    ] {
        send_json(
            &mut ws,
            json!({"type": frame_ty, "scheduleId": sched_id, "id": id}),
        )
        .await;
        let ack = recv_json(&mut ws).await;
        assert_eq!(ack["type"], json!("scheduleAck"), "for {frame_ty}");
        assert_eq!(ack["scheduleId"], json!(sched_id), "for {frame_ty}");
        assert_eq!(ack["ok"], json!(false), "for {frame_ty}");
        assert_eq!(ack["error"]["code"], json!("FORBIDDEN"), "for {frame_ty}");
    }

    Ok(())
}

// Live session revocation: a session deleted mid-connection is rejected on the
// NEXT mutate over the SAME open socket (UNAUTHORIZED, and per the RT-008
// closure policy the socket closes), and the
// connection stays usable (a following ping still pongs). Revoke is done by the
// same row DELETE the admin endpoint performs — proving the per-op check.
#[tokio::test]
async fn revoked_session_is_rejected_on_next_ws_op_over_open_connection() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-rev-{suffix}");
    let email = format!("rev-{suffix}@example.com");

    let token = mint_user_session(&state.pool, &user_id, &email).await;
    let add = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db.as_str(), "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add.status(), reqwest::StatusCode::OK);

    let mut ws = ws_connect(addr).await;
    let auth_msg = auth(&mut ws, &token, db.as_str()).await;
    assert_eq!(auth_msg["type"], json!("authOk"));

    // Subscribe so the mutate produces both mutateOk and a queryUpdate (the
    // loop below drains both). Mirrors the (e) test pattern.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    // mutate succeeds while the session is live
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_ok = false;
    for _ in 0..2 {
        let m = recv_json(&mut ws).await;
        if m["type"] == json!("mutateOk") {
            assert_eq!(m["mutId"], json!("m1"));
            saw_ok = true;
        }
    }
    assert!(saw_ok, "expected mutateOk before revocation");

    // revoke the session directly (exactly what DELETE /admin/sessions/{hash} does)
    let hash = rtdb_server::db::sha256_hex(&token);
    sqlx::query("DELETE FROM rtdb_auth.sessions WHERE token_hash = $1")
        .bind(&hash)
        .execute(&state.pool)
        .await?;

    // the NEXT mutate on the SAME open connection is now rejected
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": insert_work_item_txn()}),
    )
    .await;
    // RT-008 closure policy: the refusal arrives as the closing `authErr`,
    // followed by the 4401 close frame — a revoked credential must not keep
    // a live fan-out session on an open socket.
    let err_msg = recv_json(&mut ws).await;
    assert_eq!(err_msg["type"], json!("authErr"));
    assert_eq!(err_msg["error"]["code"], json!("UNAUTHORIZED"));
    expect_close_with_code(&mut ws, 4401).await;

    Ok(())
}

// The SAME per-op rejection, driven through the real capability endpoint: a
// session tombstoned by POST /auth/session/revoke (row retained with
// revoked_at set) is rejected on the NEXT mutate over an open socket — the
// tombstone must not pass session_still_valid's liveness check. Regression for
// the b5c27c3 source finding (EXISTS by token_hash alone saw the tombstone as
// live).
#[tokio::test]
async fn capability_revoked_session_is_rejected_on_next_ws_op() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-rev-{suffix}");
    let email = format!("rev-{suffix}@example.com");

    let token = mint_user_session(&state.pool, &user_id, &email).await;
    let add = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db.as_str(), "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add.status(), reqwest::StatusCode::OK);

    // Stamp the durable capability exactly as the bearer settlement path does.
    let session_id = rtdb_server::db::random_token();
    let secret = rtdb_server::db::random_token();
    rtdb_server::auth::session::stamp_revoke_capability(
        &state.pool,
        &token,
        &session_id,
        &rtdb_server::db::sha256_hex(&secret),
    )
    .await?;

    let mut ws = ws_connect(addr).await;
    let auth_msg = auth(&mut ws, &token, db.as_str()).await;
    assert_eq!(auth_msg["type"], json!("authOk"));

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    // mutate succeeds while the session is live
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_ok = false;
    for _ in 0..2 {
        let m = recv_json(&mut ws).await;
        if m["type"] == json!("mutateOk") {
            saw_ok = true;
        }
    }
    assert!(saw_ok, "expected mutateOk before capability revocation");

    // Revoke through the HTTP capability endpoint (tombstone, not delete).
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/auth/session/revoke"))
        .json(&json!({"sessionId": session_id, "revokeSecret": secret}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        resp.json::<serde_json::Value>().await?["status"],
        json!("revoked")
    );

    // the NEXT mutate on the SAME open connection is now rejected
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": insert_work_item_txn()}),
    )
    .await;
    // RT-008 closure policy: the refusal arrives as the closing `authErr`,
    // followed by the 4401 close frame — a revoked credential must not keep
    // a live fan-out session on an open socket.
    let err_msg = recv_json(&mut ws).await;
    assert_eq!(err_msg["type"], json!("authErr"));
    assert_eq!(err_msg["error"]["code"], json!("UNAUTHORIZED"));
    expect_close_with_code(&mut ws, 4401).await;

    Ok(())
}

// An admin OAuth session bypasses per-db `authorize` (the WS Subscribe/Mutate
// arms take the `if admin` branch), so the per-op session-liveness check must
// run on the admin branch too: revoking an admin's session rejects the next
// mutate over the SAME open connection (UNAUTHORIZED, and the RT-008
// closure policy closes the socket).
#[tokio::test]
async fn revoked_admin_session_is_rejected_on_next_ws_op() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    // uuid suffix: `mint_user_session` writes the GLOBAL rtdb_auth.users row
    // (PK on id); tests don't clean those rows, so a literal id collides on the
    // second run.
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-adm-{suffix}");
    let email = format!("adm-{suffix}@example.com");

    let token = mint_user_session(&state.pool, &user_id, &email).await;
    // make the user a dashboard admin (server-wide) so `is_admin` returns true
    // and the WS admin branch runs.
    sqlx::query("INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, NULL, $2)")
        .bind(&email)
        .bind(rtdb_server::db::now_ms())
        .execute(&state.pool)
        .await?;

    let mut ws = ws_connect(addr).await;
    let auth_msg = auth(&mut ws, &token, db.as_str()).await;
    assert_eq!(auth_msg["type"], json!("authOk"));

    // Subscribe so the mutate produces both mutateOk and a queryUpdate (the
    // loop below drains both). Without this the second recv_json would block
    // until the server's liveness timer fires a Ping the helper panics on.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    // admin mutate succeeds (bypasses authorize) while the session is live
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_ok = false;
    for _ in 0..2 {
        let m = recv_json(&mut ws).await;
        if m["type"] == json!("mutateOk") {
            assert_eq!(m["mutId"], json!("m1"));
            saw_ok = true;
        }
    }
    assert!(saw_ok, "expected mutateOk before revocation");

    // revoke the session directly (exactly what DELETE /admin/sessions/{hash}
    // does — Task 3 wires that endpoint).
    let hash = rtdb_server::db::sha256_hex(&token);
    sqlx::query("DELETE FROM rtdb_auth.sessions WHERE token_hash = $1")
        .bind(&hash)
        .execute(&state.pool)
        .await?;

    // the NEXT mutate on the SAME open connection is now rejected — proves the
    // admin branch runs session_still_valid per op.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": insert_work_item_txn()}),
    )
    .await;
    // RT-008 closure policy: the refusal arrives as the closing `authErr`,
    // followed by the 4401 close frame — a revoked credential must not keep
    // a live fan-out session on an open socket.
    let err_msg = recv_json(&mut ws).await;
    assert_eq!(err_msg["type"], json!("authErr"));
    assert_eq!(err_msg["error"]["code"], json!("UNAUTHORIZED"));
    expect_close_with_code(&mut ws, 4401).await;

    Ok(())
}

// SEC-201: `session_still_valid` covers revocation only, so the admin WS
// branch must compare the cached `expires_at` itself — an admin session that
// EXPIRES mid-connection (the row still exists, `revoked_at` untouched) loses
// `admin_bypass()` on the NEXT op over the SAME open connection
// (UNAUTHORIZED, and the RT-008 closure policy closes the socket). Mirrors
// the revocation sibling above.
#[tokio::test]
async fn expired_admin_session_is_rejected_on_next_ws_op() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-adm-exp-{suffix}");
    let email = format!("adm-exp-{suffix}@example.com");

    let token = mint_user_session(&state.pool, &user_id, &email).await;
    sqlx::query("INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, NULL, $2)")
        .bind(&email)
        .bind(rtdb_server::db::now_ms())
        .execute(&state.pool)
        .await?;

    // The per-op expiry check compares the `expires_at` CACHED on the
    // principal at auth time (the same contract the HTTP user branch runs), so
    // the TTL must pass in real time. Give the session a 1.5s window: connect,
    // auth, subscribe, and one admin mutate all land inside it, then the test
    // sleeps past it. (Setting a past `expires_at` post-connect would not
    // exercise anything — the cached value is a fixed future timestamp.)
    let hash = rtdb_server::db::sha256_hex(&token);
    sqlx::query("UPDATE rtdb_auth.sessions SET expires_at = $1 WHERE token_hash = $2")
        .bind(rtdb_server::db::now_ms() + 1_500)
        .bind(&hash)
        .execute(&state.pool)
        .await?;

    let mut ws = ws_connect(addr).await;
    let auth_msg = auth(&mut ws, &token, db.as_str()).await;
    assert_eq!(auth_msg["type"], json!("authOk"));

    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    recv_json(&mut ws).await; // initial queryUpdate

    // admin mutate succeeds (bypasses authorize) while the session is live
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_work_item_txn()}),
    )
    .await;
    let mut saw_ok = false;
    for _ in 0..2 {
        let m = recv_json(&mut ws).await;
        if m["type"] == json!("mutateOk") {
            assert_eq!(m["mutId"], json!("m1"));
            saw_ok = true;
        }
    }
    assert!(saw_ok, "expected mutateOk before expiry");

    // let the wall clock pass the cached `expires_at`
    tokio::time::sleep(std::time::Duration::from_millis(1_600)).await;

    // the NEXT mutate on the SAME open connection is now rejected — proves the
    // admin branch runs the expiry comparison per op.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": insert_work_item_txn()}),
    )
    .await;
    // RT-008 closure policy: the refusal arrives as the closing `authErr`,
    // followed by the 4401 close frame (an expired credential must not keep
    // a live fan-out session on an open socket).
    let err_msg = recv_json(&mut ws).await;
    assert_eq!(err_msg["type"], json!("authErr"));
    assert_eq!(err_msg["error"]["code"], json!("UNAUTHORIZED"));
    expect_close_with_code(&mut ws, 4401).await;

    Ok(())
}

// SEC-105: the /sync WS upgrade must reject an Origin that is neither on the
// hot-reloaded allowlist nor equal to public_url, since the cookie
// authenticates a browser-opened handshake and CORS does not apply to WS.
// `connect_async` surfaces a non-101 response (403 here) as a connect error.
#[tokio::test]
async fn sync_upgrade_rejects_disallowed_origin() -> anyhow::Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let state = test_state().await;
    let addr = spawn_app(state).await;

    let mut req = format!("ws://{addr}/sync").into_client_request()?;
    req.headers_mut().insert(
        "origin",
        reqwest::header::HeaderValue::from_static("https://evil.example"),
    );
    let result = connect_async(req).await;
    assert!(
        result.is_err(),
        "a disallowed Origin must be rejected before the WS upgrade"
    );
    Ok(())
}

// SEC-105: an allowed Origin upgrades normally. The test hot allowlist seeds
// `http://localhost:5173`. The upgrade succeeds even though no Auth frame has
// been sent — `/sync` authenticates post-upgrade, so the handshake itself only
// gates on Origin.
#[tokio::test]
async fn sync_upgrade_allows_allowlisted_origin() -> anyhow::Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let state = test_state().await;
    let addr = spawn_app(state).await;

    let mut req = format!("ws://{addr}/sync").into_client_request()?;
    req.headers_mut().insert(
        "origin",
        reqwest::header::HeaderValue::from_static("http://localhost:5173"),
    );
    let (_ws, resp) = connect_async(req).await?;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::SWITCHING_PROTOCOLS,
        "an allowlisted Origin must upgrade to 101"
    );
    Ok(())
}

// SEC-105: no Origin header = non-browser client (CLI/SDK/machine token); the
// existing auth gates (post-upgrade Auth frame) validate the credential
// regardless, so the upgrade itself admits the connection.
#[tokio::test]
async fn sync_upgrade_admits_absent_origin() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;

    // connect_async does not set Origin by default.
    let (_ws, resp) = connect_async(format!("ws://{addr}/sync")).await?;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::SWITCHING_PROTOCOLS,
        "an absent Origin (non-browser client) must upgrade to 101"
    );
    Ok(())
}

// SEC-006: /admin/stream authenticates once at the handshake, so without a
// periodic re-check a revoked session keeps reading the op feed until the
// client disconnects. The gauge tick re-validates the credential and closes
// the socket with 4401.
#[tokio::test]
async fn admin_stream_closes_when_session_is_revoked() -> anyhow::Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let state = test_state().await;
    let addr = spawn_app(state).await;

    // Mint an admin-key login session (SEC-120) and use its opaque token as the
    // stream's subprotocol bearer — the dashboard's path.
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_store(true)
        .build()?;
    let resp = client
        .post(format!("http://{addr}/admin/login"))
        .json(&json!({"adminKey": "test-admin-key"}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);
    let session = resp
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find_map(|s| s.strip_prefix("rtdb_session="))
        .map(|s| s.split(';').next().unwrap_or_default().to_string())
        .expect("login set rtdb_session cookie");

    let mut req = format!("ws://{addr}/admin/stream").into_client_request()?;
    req.headers_mut().insert(
        "sec-websocket-protocol",
        reqwest::header::HeaderValue::from_str(&format!("rtdb-admin.{session}"))?,
    );
    let (mut ws, _) = connect_async(req).await.expect("admin stream upgrades");

    // Revoke exactly this session's row (sibling tests in this binary hold
    // their own admin-key sessions against the shared rtdb_auth).
    let hash = rtdb_server::db::sha256_hex(&session);
    let resp = crate::common::admin_delete(addr, &format!("/admin/sessions/{hash}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // The next gauge tick (~1s) must tear the socket down.
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(frame) = ws.next().await {
            match frame {
                Ok(Message::Close(_)) | Err(_) => return true,
                Ok(_) => continue,
            }
        }
        true
    })
    .await;
    assert!(
        closed.unwrap_or(false),
        "SEC-006: a revoked admin session must not keep an open /admin/stream"
    );
    Ok(())
}

// SEC-105: the /admin/stream WS upgrade applies the same Origin check. A
// disallowed Origin is rejected before WS negotiation begins, regardless of
// whether the bearer is offered via the subprotocol.
#[tokio::test]
async fn admin_stream_rejects_disallowed_origin() -> anyhow::Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let state = test_state().await;
    let addr = spawn_app(state).await;

    let mut req = format!("ws://{addr}/admin/stream").into_client_request()?;
    req.headers_mut().insert(
        "origin",
        reqwest::header::HeaderValue::from_static("https://evil.example"),
    );
    req.headers_mut().insert(
        "sec-websocket-protocol",
        reqwest::header::HeaderValue::from_static("rtdb-admin.test-admin-key"),
    );
    let result = connect_async(req).await;
    assert!(
        result.is_err(),
        "a disallowed Origin must be rejected before the /admin/stream upgrade, \
         even with a valid subprotocol bearer"
    );
    Ok(())
}

// Reactive aggregates over /sync: scalar and grouped subscriptions push on an
// in-window change, stay silent on a change that doesn't move the result, and
// a bad spec and an unknown aggregate op are both a subscribeErr that keeps
// the connection open.
#[tokio::test]
async fn subscribe_aggregate_pushes_on_change_over_sync() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let proj = "0".repeat(32);

    let insert_item = |order: f64| {
        json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
            "projectId": proj, "title": "item", "status": "backlog",
            "order": order, "completedAt": null
        }}]})
    };

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // (a) legacy scalar sum over an empty window -> null.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "sum", "query": {
            "table": "workItems", "index": "by_project_status_order",
            "eq": [proj, "backlog"], "aggregate": {"op": "sum"}}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("queryUpdate"));
    assert_eq!(msg["queryId"], json!("sum"));
    assert_eq!(msg["result"], Value::Null);

    // (b) in-window insert -> mutateOk + queryUpdate with sum 10.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m1", "txn": insert_item(10.0)}),
    )
    .await;
    let mut item_id = None;
    let mut saw_update = false;
    for _ in 0..2 {
        let msg = recv_json(&mut ws).await;
        match msg["type"].as_str() {
            Some("mutateOk") => {
                item_id = Some(msg["results"][0]["id"].as_str().expect("id").to_string());
            }
            Some("queryUpdate") => {
                assert_eq!(msg["queryId"], json!("sum"));
                assert_eq!(msg["result"].as_f64(), Some(10.0));
                saw_update = true;
            }
            other => panic!("unexpected message type {other:?}"),
        }
    }
    let item_id = item_id.expect("mutateOk");
    assert!(saw_update, "expected a queryUpdate with the new sum");

    // (c) patching a non-aggregated field leaves the sum unchanged -> only
    // mutateOk arrives, nothing else within 300ms.
    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m2", "txn": {"steps": [
            {"op": "patch", "table": "workItems", "id": item_id,
             "fields": {"title": "renamed"}}]}}),
    )
    .await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("mutateOk"));
    let drained = tokio::time::timeout(Duration::from_millis(300), ws.next()).await;
    assert!(
        drained.is_err(),
        "expected no queryUpdate after a non-aggregated patch, got {drained:?}"
    );

    // (d) multi-alias grouped aggregate -> {keys, values} rows.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "grp", "query": {
            "table": "workItems", "index": "by_project_status_order",
            "eq": [proj],
            "aggregate": {"aggregates": {"total": "sum", "n": "count"}, "groupBy": true}}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("queryUpdate"));
    assert_eq!(msg["queryId"], json!("grp"));
    assert_eq!(
        msg["result"],
        json!([{"keys": ["backlog"], "values": {"total": 10, "n": 1}}])
    );

    send_json(
        &mut ws,
        json!({"type": "mutate", "mutId": "m3", "txn": insert_item(5.0)}),
    )
    .await;
    let mut grouped = None;
    let mut saw_ok = false;
    // Both live subscriptions move (sum 10 -> 15, group n 1 -> 2): three frames.
    for _ in 0..3 {
        let msg = recv_json(&mut ws).await;
        match (msg["type"].as_str(), msg["queryId"].as_str()) {
            (Some("mutateOk"), _) => saw_ok = true,
            (Some("queryUpdate"), Some("grp")) => grouped = Some(msg["result"].clone()),
            (Some("queryUpdate"), Some("sum")) => {
                assert_eq!(msg["result"].as_f64(), Some(15.0));
            }
            other => panic!("unexpected message {other:?}"),
        }
    }
    assert!(saw_ok);
    assert_eq!(
        grouped.expect("grouped queryUpdate"),
        json!([{"keys": ["backlog"], "values": {"total": 15, "n": 2}}])
    );

    // (e) `op` together with `aggregates` -> subscribeErr BAD_REQUEST, socket stays open.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "bad", "query": {
            "table": "workItems", "index": "by_project_status_order",
            "eq": [proj, "backlog"],
            "aggregate": {"op": "sum", "aggregates": {"n": "count"}}}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"));
    assert_eq!(msg["queryId"], json!("bad"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    send_json(&mut ws, json!({"type": "ping"})).await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("pong"));

    // (f) unknown aggregate op fails to decode -> subscribeErr, socket stays open.
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "median", "query": {
            "table": "workItems", "index": "by_project_status_order",
            "eq": [proj, "backlog"], "aggregate": {"op": "median"}}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"), "{msg}");
    assert_eq!(msg["queryId"], json!("median"));
    assert_eq!(msg["error"]["code"], json!("BAD_REQUEST"));
    send_json(&mut ws, json!({"type": "ping"})).await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("pong"));
    Ok(())
}

// --- SEC-301: push-path re-authorization -----------------------------------
//
// A push carries data without any new client frame, so the per-op
// `authorize_op` checks can never close a revoked subscriber's stream. Each
// test subscribes, proves the stream is live with a control write, drops the
// subscriber's access, then writes again through a second (unrestricted
// machine-token) connection and asserts no `queryUpdate` reaches the
// subscriber.

/// Subscribes `ws` to `workItems`, consuming the initial result.
async fn subscribe_work_items(ws: &mut WsStream) {
    send_json(
        ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(recv_json(ws).await["type"], json!("queryUpdate"));
}

/// A second connection that writes one row and waits for its `mutateOk`.
async fn write_via_second_client(addr: SocketAddr, token: &str, db: &str, mut_id: &str) {
    let mut writer = ws_connect(addr).await;
    assert_eq!(auth(&mut writer, token, db).await["type"], json!("authOk"));
    send_json(
        &mut writer,
        json!({"type": "mutate", "mutId": mut_id, "txn": insert_work_item_txn()}),
    )
    .await;
    assert_eq!(recv_json(&mut writer).await["type"], json!("mutateOk"));
}

/// A control write that must push, then (after `revoke` ran) a write that must not.
async fn assert_push_stops_after<F, Fut>(
    addr: SocketAddr,
    writer_token: &str,
    db: &str,
    sub_ws: &mut WsStream,
    revoke: F,
) where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    write_via_second_client(addr, writer_token, db, "control").await;
    let live = tokio::time::timeout(Duration::from_secs(5), recv_json(sub_ws))
        .await
        .expect("control write must push while access is intact");
    assert_eq!(live["type"], json!("queryUpdate"));

    revoke().await;

    write_via_second_client(addr, writer_token, db, "after-revoke").await;
    let drained = tokio::time::timeout(Duration::from_millis(700), sub_ws.next()).await;
    assert!(
        drained.is_err() || matches!(drained, Ok(None) | Ok(Some(Ok(Message::Close(_))))),
        "revoked subscriber must receive no push, got {drained:?}"
    );
}

async fn insert_admin(state: &std::sync::Arc<rtdb_server::AppState>, email: &str) {
    sqlx::query("INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, NULL, $2)")
        .bind(email)
        .bind(rtdb_server::db::now_ms())
        .execute(&state.pool)
        .await
        .expect("insert admin");
}

#[tokio::test]
async fn sec301_de_admined_subscriber_stops_receiving_pushes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let writer_token = mint_token(addr, db.as_str()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let email = format!("sec301-adm-{suffix}@example.com");
    let token = mint_user_session(&state.pool, &format!("u-s301a-{suffix}"), &email).await;
    insert_admin(&state, &email).await;

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );
    subscribe_work_items(&mut ws).await;

    assert_push_stops_after(addr, &writer_token, db.as_str(), &mut ws, || async {
        sqlx::query("DELETE FROM rtdb_auth.admins WHERE email = $1")
            .bind(&email)
            .execute(&state.pool)
            .await
            .expect("remove admin");
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn sec301_revoked_admin_session_subscriber_stops_receiving_pushes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let writer_token = mint_token(addr, db.as_str()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let email = format!("sec301-rev-{suffix}@example.com");
    let token = mint_user_session(&state.pool, &format!("u-s301r-{suffix}"), &email).await;
    insert_admin(&state, &email).await;

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );
    subscribe_work_items(&mut ws).await;

    let hash = rtdb_server::db::sha256_hex(&token);
    assert_push_stops_after(addr, &writer_token, db.as_str(), &mut ws, || async {
        sqlx::query("DELETE FROM rtdb_auth.sessions WHERE token_hash = $1")
            .bind(&hash)
            .execute(&state.pool)
            .await
            .expect("revoke session");
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn sec301_expired_admin_session_subscriber_stops_receiving_pushes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let writer_token = mint_token(addr, db.as_str()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let email = format!("sec301-exp-{suffix}@example.com");
    let token = mint_user_session(&state.pool, &format!("u-s301e-{suffix}"), &email).await;
    insert_admin(&state, &email).await;
    // The expiry check compares the `expires_at` cached on the principal at
    // auth time, so the TTL must elapse in real time (see the SEC-201 test).
    let hash = rtdb_server::db::sha256_hex(&token);
    sqlx::query("UPDATE rtdb_auth.sessions SET expires_at = $1 WHERE token_hash = $2")
        .bind(rtdb_server::db::now_ms() + 4_000)
        .bind(&hash)
        .execute(&state.pool)
        .await?;

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );
    subscribe_work_items(&mut ws).await;

    assert_push_stops_after(addr, &writer_token, db.as_str(), &mut ws, || async {
        tokio::time::sleep(Duration::from_millis(4_200)).await;
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn sec301_revoked_machine_token_subscriber_stops_receiving_pushes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let writer_token = mint_token(addr, db.as_str()).await;

    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db.as_str(), "name": "sec301-sub"}),
    )
    .await;
    let body: Value = resp.json().await?;
    let token_id = body["tokenId"].as_str().expect("tokenId").to_string();
    let sub_token = body["token"].as_str().expect("token").to_string();

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &sub_token, db.as_str()).await["type"],
        json!("authOk")
    );
    subscribe_work_items(&mut ws).await;

    assert_push_stops_after(addr, &writer_token, db.as_str(), &mut ws, || async {
        let resp = admin_post(addr, "/admin/revoke-token", json!({"tokenId": token_id})).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn sec301_de_allowlisted_user_stops_receiving_pushes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let writer_token = mint_token(addr, db.as_str()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let email = format!("sec301-al-{suffix}@example.com");
    let token = mint_user_session(&state.pool, &format!("u-s301l-{suffix}"), &email).await;
    let add = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db.as_str(), "action": "add", "email": email}),
    )
    .await;
    assert_eq!(add.status(), reqwest::StatusCode::OK);

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );
    subscribe_work_items(&mut ws).await;

    assert_push_stops_after(addr, &writer_token, db.as_str(), &mut ws, || async {
        let rm = admin_post(
            addr,
            "/admin/allowlist",
            json!({"db": db.as_str(), "action": "remove", "email": email}),
        )
        .await;
        assert_eq!(rm.status(), reqwest::StatusCode::OK);
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn sec301_anonymous_access_disabled_subscriber_stops_receiving_pushes() -> anyhow::Result<()>
{
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let writer_token = mint_token(addr, db.as_str()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-s301n-{suffix}");
    let token = mint_user_session(
        &state.pool,
        &user_id,
        &format!("sec301-an-{suffix}@example.com"),
    )
    .await;
    // Turn the minted session into an anonymous principal, opted in for `db`.
    sqlx::query("UPDATE rtdb_auth.users SET anonymous = TRUE, email = NULL WHERE id = $1")
        .bind(&user_id)
        .execute(&state.pool)
        .await?;
    let set_anon = |enabled: bool| {
        let pool = state.pool.clone();
        let name = db.as_str().to_string();
        async move {
            sqlx::query("UPDATE rtdb_auth.databases SET anonymous_enabled = $1 WHERE name = $2")
                .bind(enabled)
                .bind(name)
                .execute(&pool)
                .await
                .expect("toggle anonymous access");
        }
    };
    set_anon(true).await;

    let mut ws = ws_connect(addr).await;
    assert_eq!(
        auth(&mut ws, &token, db.as_str()).await["type"],
        json!("authOk")
    );
    subscribe_work_items(&mut ws).await;

    assert_push_stops_after(addr, &writer_token, db.as_str(), &mut ws, || {
        set_anon(false)
    })
    .await;
    Ok(())
}

// =====================================================================
// RT-001 regression (adversarial round 1, critical): a subscriber that
// stops reading its socket must be dropped by the enqueue-time outbound
// caps instead of buffering the process into an OOM kill. Pre-fix, 20
// full-table subscriptions plus a stream of writes grew the unbounded
// outbound queue past gigabytes; post-fix the byte ceiling trips at
// enqueue and the slow connection is torn down while every other client
// keeps working.
// =====================================================================
#[tokio::test]
async fn slow_reader_is_dropped_by_outbound_caps_without_ooming_the_server() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // A bare database (no kanban fixture): the fixture schema would reject a
    // push that drops its tables.
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create bare database");
    let db = crate::common::wrap_test_db(name);
    let token = mint_token(addr, &db).await;

    // `big{pad:string, n:number}`: push explicitly (matches the campaign
    // repro).
    let big_schema: rtdb_server::schema::SchemaDef = serde_json::from_value(json!({
        "tables": {"big": {
                           "fields": {"pad": {"type": "string"}, "n": {"type": "number"}}}}
    }))
    .expect("parse big schema");
    rtdb_server::ddl::push_schema(&state.pool, db.as_str(), big_schema)
        .await
        .expect("push big schema");

    let mut writer = ws_connect(addr).await;
    auth(&mut writer, &token, &db).await;
    // WS text frames are hard-capped at 64 KiB (MAX_FRAME_BYTES), so seed
    // 2x1000 x ~1 KB docs in 50-doc batches (~52 KB per frame).
    for batch in 0..40 {
        let base = batch * 50;
        let docs: Vec<Value> = (0..50)
            .map(|i| json!({"pad": "y".repeat(1000), "n": base + i}))
            .collect();
        send_json(
            &mut writer,
            json!({"type": "mutate", "mutId": format!("seed-{batch}"),
                   "txn": {"steps": [{"op": "insertMany", "table": "big", "docs": docs}]}}),
        )
        .await;
        let reply = recv_json(&mut writer).await;
        assert_eq!(
            reply["type"],
            json!("mutateOk"),
            "seed batch {batch} must land: {}",
            reply
        );
    }

    // The slow reader: 20 subscriptions on one connection, then it stops
    // reading. Each subscription enqueues a ~2 MB initial snapshot, which
    // alone is well past the 16 MB byte ceiling — the server must drop this
    // connection at enqueue time.
    let mut slow = ws_connect(addr).await;
    auth(&mut slow, &token, &db).await;
    for i in 0..20 {
        // Best-effort sends: once the byte ceiling trips (20 x ~2 MB initial
        // snapshots > 16 MB), the server drops this connection, which is the
        // behavior under test — later subscribe frames may fail with a reset.
        let _ = slow
            .send(Message::Text(
                json!({"type": "subscribe", "queryId": format!("slow-q{i}"), "query": {"table": "big"}})
                    .to_string()
                    .into(),
            ))
            .await;
    }
    let (mut slow_sink, slow_stream) = slow.split();
    let reader = tokio::spawn(async move {
        let mut stream = slow_stream;
        // Read whatever is already in flight; the server dropping us ends
        // this loop with None or a close frame.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_secs(10), stream.next()).await {
                Ok(Some(Ok(_))) => continue,
                _ => break,
            }
        }
        let _ = slow_sink.close().await;
    });

    // 50 ordinary writes through the writer connection. Pre-fix these
    // starved/fan-out'd behind the dying process; post-fix they all
    // complete.
    for i in 0..50 {
        send_json(
            &mut writer,
            json!({"type": "mutate", "mutId": format!("w-{i}"),
                   "txn": {"steps": [{"op": "patchByQuery", "table": "big",
                                      "filter": {"op": "eq", "field": "n", "value": i},
                                      "patch": {"pad": "z".repeat(1000)}}]}}),
        )
        .await;
        let reply = recv_json(&mut writer).await;
        assert_eq!(reply["type"], json!("mutateOk"), "write {i} must complete");
    }

    // The slow connection must be gone within a few seconds of the caps
    // tripping.
    tokio::time::timeout(Duration::from_secs(12), reader)
        .await
        .expect("slow reader dropped in time")
        .expect("reader task join");

    // And the server itself is still healthy: a brand-new connection can
    // authenticate and subscribe.
    let mut fresh = ws_connect(addr).await;
    auth(&mut fresh, &token, &db).await;
    send_json(
        &mut fresh,
        json!({"type": "subscribe", "queryId": "probe", "query": {"table": "big"}}),
    )
    .await;
    let msg = recv_json(&mut fresh).await;
    assert_eq!(msg["type"], json!("queryUpdate"));
    Ok(())
}

// RT-038: graceful shutdown answers open `/sync` sockets with a proper
// `1001 Going Away` close frame instead of the abnormal `1006` drop a
// drain-bound abort produces. The connection tears down cleanly (the
// stream ends with a Close frame the client can read), and a shutdown
// initiated before any frame arrives still closes without hanging the
// handshake.
#[tokio::test]
async fn graceful_shutdown_sends_going_away_close_frame() -> anyhow::Result<()> {
    use tokio_tungstenite::tungstenite::Message;

    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // Cancel the token main.rs cancels at signal time.
    state.ws_shutdown.cancel();

    use futures_util::StreamExt as _;
    let frame = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .expect("close frame arrives in time")
        .expect("stream not ended before the close frame")
        .expect("frame read ok");
    match frame {
        Message::Close(Some(close)) => {
            use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
            assert!(
                matches!(close.code, CloseCode::Away),
                "expected 1001 Going Away, got {:?}",
                close.code
            );
            assert_eq!(close.reason.as_str(), "server shutting down");
        }
        other => panic!("expected a Close frame, got {other:?}"),
    }
    // The stream is done — the handler returned after the close frame.
    assert!(ws.next().await.is_none());

    // An unauthenticated socket sees the same close code.
    let mut ws2 = ws_connect(addr).await;
    state.ws_shutdown.cancel(); // idempotent
    let frame2 = tokio::time::timeout(Duration::from_secs(10), ws2.next())
        .await
        .expect("unauthenticated close arrives in time")
        .expect("stream not ended")
        .expect("frame read ok");
    match frame2 {
        Message::Close(Some(close)) => {
            use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
            assert!(
                matches!(close.code, CloseCode::Away),
                "expected 1001, got {:?}",
                close.code
            );
        }
        other => panic!("expected a Close frame, got {other:?}"),
    }
    Ok(())
}

// PATCH /admin/token/{tokenId}: in-place table-scope updates (the-cube
// incident 2026-12-15 — a token scoped before a new table existed needed a
// secret-rotating re-mint to gain it). Grant + revoke on ONE open WS
// connection: no re-mint, no reconnect; the response carries the updated
// record; unknown fields and unknown ids fail per RT-017 strictness / 404.
#[tokio::test]
async fn patch_token_tables_updates_scope_in_place() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // A bare db: the patch test pushes its own two-table schema, which would
    // be a destructive push against fresh_db's kanban fixture.
    let db = {
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        rtdb_server::db::create_database(&state.pool, &name).await?;
        crate::common::wrap_test_db(name)
    };
    let db = db.as_str().to_string();

    let schema = serde_json::json!({"tables": {
        "t1": {"fields": {"name": {"type": "string"}},
               "indexes": [{"name": "by_name", "fields": ["name"]}]},
        "t2": {"fields": {"name": {"type": "string"}},
               "indexes": [{"name": "by_name", "fields": ["name"]}]}
    }});
    let resp = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({"db": db, "schema": schema}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "push-schema: {}",
        resp.text().await.expect("push-schema body")
    );

    let resp = admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({"db": db, "name": "svc", "tables": ["t1"]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let minted: serde_json::Value = resp.json().await.expect("mint response");
    let token = minted["token"].as_str().expect("token str").to_string();
    let token_id = minted["tokenId"].as_str().expect("tokenId str").to_string();

    async fn patch_token(
        addr: SocketAddr,
        token_id: &str,
        tables: serde_json::Value,
    ) -> reqwest::Response {
        reqwest::Client::new()
            .patch(format!("http://{addr}/admin/token/{token_id}"))
            .header("Authorization", "Bearer test-admin-key")
            .json(&serde_json::json!({ "tables": tables }))
            .send()
            .await
            .expect("send token patch")
    }
    let mutate_txn = |table: &str| {
        serde_json::json!({"type": "mutate", "mutId": "m", "txn": {"steps": [
            {"op": "insert", "table": table, "doc": {"name": "x"}}
        ]}})
    };

    // Open ONE connection and authenticate — the principal is captured here.
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;

    // t1 allowed, t2 out of scope.
    send_json(&mut ws, mutate_txn("t1")).await;
    assert_eq!(
        recv_json(&mut ws).await["type"],
        serde_json::json!("mutateOk")
    );
    send_json(&mut ws, mutate_txn("t2")).await;
    let denied = recv_json(&mut ws).await;
    assert_eq!(
        denied["type"],
        serde_json::json!("mutateErr"),
        "got {denied}"
    );
    assert_eq!(denied["error"]["code"], serde_json::json!("FORBIDDEN"));

    // PATCH to include t2: the SAME connection's next op is allowed.
    let resp = patch_token(addr, &token_id, serde_json::json!(["t1", "t2"])).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let record: serde_json::Value = resp.json().await.expect("patch record");
    assert_eq!(record["id"], serde_json::json!(token_id));
    assert_eq!(record["tables"], serde_json::json!(["t1", "t2"]));
    send_json(&mut ws, mutate_txn("t2")).await;
    assert_eq!(
        recv_json(&mut ws).await["type"],
        serde_json::json!("mutateOk")
    );

    // PATCH back to t1 only: the same connection is denied again.
    let resp = patch_token(addr, &token_id, serde_json::json!(["t1"])).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    send_json(&mut ws, mutate_txn("t2")).await;
    let denied = recv_json(&mut ws).await;
    assert_eq!(
        denied["type"],
        serde_json::json!("mutateErr"),
        "got {denied}"
    );

    // An empty array is the documented no-restriction form.
    let resp = patch_token(addr, &token_id, serde_json::json!([])).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let record: serde_json::Value = resp.json().await.expect("patch record");
    assert!(
        record["tables"].is_null(),
        "cleared scope stores null, got {record}"
    );
    send_json(&mut ws, mutate_txn("t2")).await;
    assert_eq!(
        recv_json(&mut ws).await["type"],
        serde_json::json!("mutateOk")
    );

    // IMP-004: the idempotency-key namespace is the token id — NEVER the
    // tables allowlist — so a keyed retry after an in-place scope update
    // still replays the first result instead of re-executing.
    let keyed = serde_json::json!({"type": "mutate", "mutId": "m-rk", "idempotencyKey": "rk",
        "txn": {"steps": [{"op": "insert", "table": "t1", "doc": {"name": "keyed"}}]}});
    send_json(&mut ws, keyed.clone()).await;
    let ok1 = recv_json(&mut ws).await;
    assert_eq!(ok1["type"], serde_json::json!("mutateOk"), "got {ok1}");
    let replayed_id = ok1["results"][0]["id"].clone();
    let resp = patch_token(addr, &token_id, serde_json::json!(["t1", "t2"])).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    send_json(&mut ws, keyed).await;
    let ok2 = recv_json(&mut ws).await;
    assert_eq!(ok2["type"], serde_json::json!("mutateOk"), "got {ok2}");
    assert_eq!(
        ok2["results"][0]["id"], replayed_id,
        "the keyed retry after the scope update must replay, not re-execute"
    );

    // Strictness: unknown fields are a 400; an unknown token id is a 404.
    let resp = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/token/{token_id}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&serde_json::json!({"tables": ["t1"], "readOnly": true}))
        .send()
        .await
        .expect("send strict patch");
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let err: serde_json::Value = resp.json().await?;
    assert_eq!(err["code"], serde_json::json!("BAD_REQUEST"));

    let resp = patch_token(addr, "does-not-exist", serde_json::json!([])).await;
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    Ok(())
}

/// The next text frame matching `pred`, skipping every other frame.
async fn recv_until(ws: &mut WsStream, pred: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(300), async {
        loop {
            match ws.next().await.expect("stream ended").expect("frame ok") {
                Message::Text(text) => {
                    let msg: Value = serde_json::from_str(&text).expect("json");
                    if pred(&msg) {
                        break msg;
                    }
                }
                Message::Close(frame) => panic!("socket closed: {frame:?}"),
                _ => {}
            }
        }
    })
    .await
    .expect("the expected frame never arrived")
}

/// Whether `msg` is a result of `q0` holding exactly `bodies`, all owned by `owner`.
fn shows_notes(msg: &Value, owner: &str, bodies: &[&str]) -> bool {
    let Some(rows) = msg["result"].as_array() else {
        return false;
    };
    let mut got: Vec<&str> = rows.iter().filter_map(|r| r["body"].as_str()).collect();
    got.sort_unstable();
    got == bodies && rows.iter().all(|r| r["owner"] == json!(owner))
}

fn insert_note(mut_id: &str, body: &str) -> Value {
    json!({"type": "mutate", "mutId": mut_id, "txn": {"steps": [
        {"op": "insert", "table": "notes", "doc": {"body": body}}
    ]}})
}

// r2-auth-01: an open socket follows its session through an anon-to-real merge.
#[tokio::test]
async fn open_sockets_are_promoted_by_an_anonymous_merge() -> anyhow::Result<()> {
    let state = test_state_with_presence().await;
    let _bg = background_guard(&state);
    state
        .background
        .track(state.realtime.presence.run_flush_task());
    let addr = spawn_app(state.clone()).await;

    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    rtdb_server::db::create_database(&state.pool, db.as_str()).await?;
    let schema = serde_json::from_value(json!({"tables": {"notes": {
        "fields": {"owner": {"type": "string"}, "body": {"type": "string"}},
        "ownerField": "owner"
    }}}))?;
    rtdb_server::ddl::push_schema(&state.pool, db.as_str(), schema).await?;
    sqlx::query("UPDATE rtdb_auth.databases SET anonymous_enabled = TRUE WHERE name = $1")
        .bind(db.as_str())
        .execute(&state.pool)
        .await?;

    let suffix = uuid::Uuid::now_v7().simple();
    let anon = format!("u-promo-anon-{suffix}");
    let real = format!("u-promo-real-{suffix}");
    let anon_token = mint_user_session(&state.pool, &anon, &format!("{anon}@example.com")).await;
    sqlx::query("UPDATE rtdb_auth.users SET anonymous = TRUE, email = NULL WHERE id = $1")
        .bind(&anon)
        .execute(&state.pool)
        .await?;
    let real_email = format!("{real}@example.com");
    mint_user_session(&state.pool, &real, &real_email).await;
    let add = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db.as_str(), "action": "add", "email": real_email}),
    )
    .await;
    assert_eq!(add.status(), reqwest::StatusCode::OK);

    let subscribe = json!({"type": "subscribe", "queryId": "q0", "query": {"table": "notes"}});
    let mut active = ws_connect(addr).await;
    send_json(
        &mut active,
        json!({"type": "auth", "token": anon_token, "db": db.as_str(), "protocolVersion": 3}),
    )
    .await;
    assert_eq!(recv_json(&mut active).await["type"], json!("authOk"));
    send_json(&mut active, subscribe.clone()).await;
    recv_until(&mut active, |m| m["queryId"] == json!("q0")).await;
    send_json(&mut active, insert_note("m1", "d1")).await;
    recv_until(&mut active, |m| shows_notes(m, &anon, &["d1"])).await;
    send_json(&mut active, json!({"type": "presence", "room": "r"})).await;
    recv_until(&mut active, |m| m["type"] == json!("presenceSnapshot")).await;

    let mut idle = ws_connect(addr).await;
    auth(&mut idle, &anon_token, db.as_str()).await;
    send_json(&mut idle, subscribe).await;
    recv_until(&mut idle, |m| shows_notes(m, &anon, &["d1"])).await;

    rtdb_server::merge::merge_users(&state, &anon, &real).await?;

    send_json(&mut active, insert_note("m2", "d2")).await;
    // The reply, the held subscription and the presence member, in any order.
    let (mut wrote, mut held, mut member) = (false, false, false);
    while !(wrote && held && member) {
        let msg = recv_until(&mut active, |_| true).await;
        wrote |= msg["type"] == json!("mutateOk") && msg["mutId"] == json!("m2");
        held |= shows_notes(&msg, &real, &["d1", "d2"]);
        member |= msg["type"] == json!("presenceDelta")
            && msg["stateChanged"][0]["user"]["userId"] == json!(real);
    }

    recv_until(&mut idle, |m| shows_notes(m, &real, &["d1", "d2"])).await;
    Ok(())
}

/// Subscribes `marker`, a second live query that the same write changes.
async fn subscribe_marker(ws: &mut WsStream, query: Value) {
    send_json(
        ws,
        json!({"type": "subscribe", "queryId": "marker", "query": query}),
    )
    .await;
    assert_eq!(recv_json(ws).await["queryId"], json!("marker"));
}

/// After a write: waits for the marker's push, so the fan-out pass has run,
/// then expects no push for `q1` up to the pong.
async fn expect_only_the_marker_pushed(ws: &mut WsStream) {
    let mut marker = false;
    let mut pinged = false;
    loop {
        let msg = recv_json(ws).await;
        assert_ne!(msg["queryId"], json!("q1"), "the replaced query pushed");
        marker |= msg["queryId"] == json!("marker");
        if marker && !pinged {
            send_json(ws, json!({"type": "ping"})).await;
            pinged = true;
        }
        if msg["type"] == json!("pong") {
            break;
        }
    }
}

/// Holds the rate limiter's clock mid-minute, so a slow run cannot roll into a
/// fresh allowance. Drop restores the wall clock.
struct PinnedMinute;

impl PinnedMinute {
    fn pin() -> Self {
        let now = u64::try_from(rtdb_server::db::now_ms()).expect("clock after epoch") / 1000;
        rtdb_server::rate_limit::pin_rate_limit_clock((now / 60) * 60 + 30);
        PinnedMinute
    }
}

impl Drop for PinnedMinute {
    fn drop(&mut self) {
        rtdb_server::rate_limit::unpin_rate_limit_clock();
    }
}

/// Sends `query` under the live queryId `q1`, expects it to be refused with
/// `code`, then writes and expects the replaced query to stay silent.
async fn expect_refusal_ends_q1(
    addr: SocketAddr,
    writer: &str,
    db: &str,
    ws: &mut WsStream,
    query: Value,
    code: &str,
) {
    send_json(
        ws,
        json!({"type": "subscribe", "queryId": "q1", "query": query}),
    )
    .await;
    let msg = recv_json(ws).await;
    assert_eq!(msg["type"], json!("subscribeErr"), "{msg}");
    assert_eq!(msg["error"]["code"], json!(code), "{msg}");
    write_via_second_client(addr, writer, db, "after-refusal").await;
    expect_only_the_marker_pushed(ws).await;
}

// r2-txn-subs-02: a refused re-subscribe ends the subscription it replaces.
#[tokio::test]
async fn refused_resubscribe_with_a_bad_query_ends_the_old_subscription() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    subscribe_work_items(&mut ws).await;
    subscribe_marker(&mut ws, json!({"table": "workItems"})).await;

    let bad = json!({"table": "workItems", "index": "no_such_index", "eq": ["x"]});
    expect_refusal_ends_q1(addr, &token, db.as_str(), &mut ws, bad, "BAD_REQUEST").await;
    Ok(())
}

#[tokio::test]
async fn refused_resubscribe_over_the_rate_limit_ends_the_old_subscription() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(2, 0).await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    // The writer needs its own bucket.
    let writer = mint_token(addr, &db).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    subscribe_work_items(&mut ws).await;
    subscribe_marker(&mut ws, json!({"table": "workItems"})).await;

    let query = json!({"table": "workItems"});
    expect_refusal_ends_q1(addr, &writer, db.as_str(), &mut ws, query, "RATE_LIMITED").await;
    Ok(())
}

#[tokio::test]
async fn refused_resubscribe_with_a_too_large_result_ends_the_old_subscription()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;
    // 17 MB of backlog rows: over the live-result ceiling for the replacement.
    let writer_id = "0".repeat(32);
    for _ in 0..34 {
        let docs: Vec<Value> = (0..10)
            .map(|i| {
                json!({"projectId": writer_id, "title": "x".repeat(50_000),
                       "status": "backlog", "order": i, "completedAt": null})
            })
            .collect();
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/api/mutate"))
            .bearer_auth(&token)
            .json(&json!({"db": db.as_str(), "txn": {"steps": [
                {"op": "insertMany", "table": "workItems", "docs": docs}
            ]}}))
            .send()
            .await?;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    }

    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1",
               "query": {"table": "workItems", "index": "by_status", "eq": ["done"]}}),
    )
    .await;
    assert_eq!(recv_json(&mut ws).await["type"], json!("queryUpdate"));
    let done = json!({"table": "workItems", "index": "by_status", "eq": ["done"], "count": true});
    subscribe_marker(&mut ws, done).await;
    send_json(
        &mut ws,
        json!({"type": "subscribe", "queryId": "q1", "query": {"table": "workItems"}}),
    )
    .await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(
        msg["error"]["code"],
        json!("PAYLOAD_TOO_LARGE"),
        "{}",
        msg["type"]
    );
    // A row the replaced query would push.
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .bearer_auth(&token)
        .json(&json!({"db": db.as_str(), "txn": {"steps": [
            {"op": "insert", "table": "workItems", "doc": {"projectId": writer_id,
             "title": "t", "status": "done", "order": 1, "completedAt": null}}
        ]}}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    expect_only_the_marker_pushed(&mut ws).await;
    Ok(())
}

#[tokio::test]
async fn refused_feed_resubscribe_ends_the_old_feed() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(1, 0).await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    // One request per token per minute, so every request gets its own token.
    let mut tokens = Vec::new();
    for _ in 0..5 {
        tokens.push(mint_token(addr, &db).await);
    }
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &tokens[0], db.as_str()).await;
    let subscribe = json!({"type": "feedSubscribe", "feedId": "f1", "tables": ["workItems"]});
    send_json(&mut ws, subscribe.clone()).await;
    // The live feed delivers its confirmation, so a refusal has something to end.
    assert_eq!(recv_json(&mut ws).await["type"], json!("feedEvents"));

    send_json(&mut ws, subscribe).await;
    let msg = recv_json(&mut ws).await;
    assert_eq!(msg["type"], json!("feedErr"), "{msg}");
    assert_eq!(msg["error"]["code"], json!("RATE_LIMITED"));

    // A feed on another connection marks that a write reached the feeds.
    let mut marker = ws_connect(addr).await;
    auth(&mut marker, &tokens[1], db.as_str()).await;
    let marker_feed = json!({"type": "feedSubscribe", "feedId": "m", "tables": ["workItems"]});
    send_json(&mut marker, marker_feed).await;
    for writer in &tokens[2..4] {
        write_via_second_client(addr, writer, db.as_str(), "after").await;
        loop {
            let msg = recv_json(&mut marker).await;
            if msg["ops"].as_array().is_some_and(|ops| !ops.is_empty()) {
                break;
            }
        }
    }
    send_json(&mut ws, json!({"type": "ping"})).await;
    let next = recv_json(&mut ws).await;
    assert_eq!(
        next["type"],
        json!("pong"),
        "the old feed delivered: {next}"
    );
    Ok(())
}

/// Sends `Close(1000)` and expects the server's Close frame, then the end of
/// the stream.
async fn expect_close_handshake(mut ws: WsStream) {
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    ws.close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "".into(),
    }))
    .await
    .expect("send close");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(Some(frame)))) => {
                    assert_eq!(frame.code, CloseCode::Normal);
                    break;
                }
                // Stream traffic already on its way.
                Some(Ok(Message::Text(_) | Message::Ping(_))) => {}
                other => panic!("expected a close frame, got {other:?}"),
            }
        }
        match ws.next().await {
            None => {}
            other => panic!("expected the end of the stream, got {other:?}"),
        }
    })
    .await
    .expect("the close handshake never finished");
}

async fn admin_stream(addr: SocketAddr) -> WsStream {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{addr}/admin/stream")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "Authorization",
        "Bearer test-admin-key".parse().expect("header"),
    );
    connect_async(request).await.expect("connect stream").0
}

// r2-transport-2-02: a client's close is acknowledged and its ping answered.
#[tokio::test]
async fn sync_acknowledges_a_client_close() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    expect_close_handshake(ws_connect(addr).await).await;
    let mut ws = ws_connect(addr).await;
    auth(&mut ws, &token, &db).await;
    expect_close_handshake(ws).await;
    Ok(())
}

#[tokio::test]
async fn admin_stream_answers_pings_and_close() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;

    let mut ws = admin_stream(addr).await;
    ws.send(Message::Ping(b"hi".to_vec().into())).await?;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match ws.next().await.expect("stream ended").expect("frame ok") {
                Message::Pong(payload) => break assert_eq!(&payload[..], b"hi"),
                Message::Text(_) => {}
                other => panic!("expected a pong, got {other:?}"),
            }
        }
    })
    .await
    .expect("the ping was never answered");
    expect_close_handshake(ws).await;
    Ok(())
}

#[tokio::test]
async fn admin_stream_ping_flood_is_closed() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;

    let mut ws = admin_stream(addr).await;
    let refusal = flood_pings_until(&mut ws, |msg| matches!(msg, Message::Close(_))).await;
    let Message::Close(Some(frame)) = refusal else {
        panic!("expected a close frame with a code, got {refusal:?}");
    };
    assert_eq!(u16::from(frame.code), 4400);
    Ok(())
}

/// Text `ping` frames adding up to about `bytes` on the wire (18 bytes of
/// payload, 2 of header and 4 of mask each): what a client writes behind
/// the frame that ends its connection. More of it than the server reads
/// before it closes is still unread in the kernel then, unless the server
/// keeps reading: one read takes at most 128 KiB.
fn ping_tail(bytes: usize) -> Vec<Message> {
    std::iter::repeat_with(|| Message::Text(json!({"type": "ping"}).to_string().into()))
        .take(bytes / 24)
        .collect()
}

/// Reads to the server's close frame, which must carry `code`, then to the
/// end of the stream. A reset instead of the close frame, or after it, means
/// the socket was dropped with input still unread.
async fn expect_clean_close(ws: &mut WsStream, code: u16) {
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(Some(frame)))) => {
                    assert_eq!(u16::from(frame.code), code);
                    break;
                }
                Some(Ok(_)) => {}
                other => panic!("expected the close frame {code}, got {other:?}"),
            }
        }
        loop {
            match ws.next().await {
                None => break,
                Some(Ok(_)) => {}
                other => panic!("the connection was reset after its close frame: {other:?}"),
            }
        }
    })
    .await
    .expect("the close never arrived");
}

// r4-transport-05: after a frame that ends the connection the server sent
// its error frame and close frame, then dropped the socket while frames the
// client had written behind that frame were still unread. A socket dropped
// with unread data is reset by the kernel, and the reset threw away the
// frames just sent, so the client lost the close frame and often the error
// frame too. The bad frame, the frames behind it and the client's close are
// written together, so none of it depends on the client being scheduled
// again before the server closes.
#[tokio::test]
async fn frames_behind_a_terminal_frame_do_not_cost_the_close_frame() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db).await;

    for _ in 0..3 {
        let mut ws = ws_connect(addr).await;
        auth(&mut ws, &token, &db).await;
        // An unknown frame type names no operation to refuse on an id.
        ws.feed(Message::Text(
            json!({"type": "Z".repeat(60_000)}).to_string().into(),
        ))
        .await?;
        for frame in ping_tail(200_000) {
            // A write fails once the server has dropped the socket.
            if ws.feed(frame).await.is_err() {
                break;
            }
        }
        let _ = ws.feed(Message::Close(None)).await;
        let _ = tokio::time::timeout(Duration::from_secs(10), ws.flush()).await;

        let msg = recv_json(&mut ws).await;
        assert_eq!(msg["type"], json!("protocolErr"), "{msg}");
        expect_clean_close(&mut ws, 4400).await;
    }
    Ok(())
}
