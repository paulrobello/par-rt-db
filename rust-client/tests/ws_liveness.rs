//! Driver regression tests against an in-process mock `/sync` server.
//!
//! Liveness: the WS liveness check must count app-level pongs.
//! The heartbeat is an app-level `{type:"ping"}` TEXT frame and the server
//! answers with an app-level `{type:"pong"}` TEXT frame — neither side sends
//! protocol-level pings, so before the fix `Liveness::last_pong` never
//! refreshed and every session was force-reconnected at exactly `2 × heartbeat`.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#![cfg(feature = "ws")]

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt, poll};
use par_rt_db_client::{
    ChangeFeedOptions, Config, ConnectionState, Mutation, RtDbClient, RtDbError, StepResult,
    TableQuery,
};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::{WebSocketStream, accept_async};

/// Minimal `/sync` stand-in: completes the auth handshake, then answers every
/// app-level ping with an app-level pong. Sends no protocol-level pings.
/// Counts accepted connections and observed pings for the assertions below.
async fn mock_sync_server(
    listener: TcpListener,
    connections: Arc<AtomicU32>,
    pings: Arc<AtomicU32>,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        connections.fetch_add(1, Ordering::SeqCst);
        let pings = Arc::clone(&pings);
        tokio::spawn(async move {
            let Ok(mut ws) = accept_async(stream).await else {
                return;
            };
            // Auth must be the first frame; complete the handshake like the
            // real server (no token validation — this tests session liveness,
            // not auth).
            let Some(Ok(WsMessage::Text(auth))) = ws.next().await else {
                return;
            };
            let Ok(auth_json) = serde_json::from_str::<serde_json::Value>(auth.as_str()) else {
                return;
            };
            if auth_json["type"] != "auth" {
                return;
            }
            let ok = r#"{"type":"authOk","user":{"kind":"user","email":null,"name":null}}"#;
            if ws.send(WsMessage::Text(ok.into())).await.is_err() {
                return;
            }
            while let Some(Ok(msg)) = ws.next().await {
                match msg {
                    WsMessage::Text(t) => {
                        let Ok(v) = serde_json::from_str::<serde_json::Value>(t.as_str()) else {
                            continue;
                        };
                        if v["type"] == "ping" {
                            pings.fetch_add(1, Ordering::SeqCst);
                            let pong = r#"{"type":"pong"}"#.to_string();
                            if ws.send(WsMessage::Text(pong.into())).await.is_err() {
                                return;
                            }
                        }
                    }
                    WsMessage::Close(_) => break,
                    _ => {}
                }
            }
        });
    }
}

#[tokio::test]
async fn session_survives_past_2x_heartbeat_on_app_pongs() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connections = Arc::new(AtomicU32::new(0));
    let pings = Arc::new(AtomicU32::new(0));
    tokio::spawn(mock_sync_server(
        listener,
        Arc::clone(&connections),
        Arc::clone(&pings),
    ));

    let heartbeat = Duration::from_millis(100);
    let client = RtDbClient::with_config(
        &format!("ws://{addr}"),
        "liveness-test-db",
        {
            let token = "test-token".to_string();
            move || {
                let token = token.clone();
                async move { Some(token) }
            }
        },
        Config {
            heartbeat,
            ..Config::default()
        },
    );
    client.connect();

    // Watch the status channel for the whole window: any Reconnecting/Closed
    // transition means the driver dropped a healthy session.
    let mut status = client.status_receiver();
    let saw_drop = Arc::new(AtomicBool::new(false));
    let monitor = {
        let saw_drop = Arc::clone(&saw_drop);
        tokio::spawn(async move {
            while let Ok(()) = status.changed().await {
                let st = status.borrow().clone();
                if !matches!(
                    st.state,
                    ConnectionState::Connecting | ConnectionState::Connected
                ) {
                    saw_drop.store(true, Ordering::SeqCst);
                }
            }
        })
    };

    // The liveness window is 2 × heartbeat = 200ms; run well past it with no
    // traffic other than the heartbeat itself.
    tokio::time::sleep(heartbeat * 4 + Duration::from_millis(50)).await;

    assert!(
        !saw_drop.load(Ordering::SeqCst),
        "status must never leave Connected while app-level pongs keep arriving"
    );
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "a session answering app-level pongs must not be reconnected"
    );
    assert!(
        pings.load(Ordering::SeqCst) >= 2,
        "heartbeats must have actually flowed for this test to mean anything"
    );
    assert!(matches!(client.status().state, ConnectionState::Connected));

    monitor.abort();
    client.close();
}

// ── Scripted mock: the test drives each server-side connection itself ────────

const WAIT: Duration = Duration::from_secs(5);

type ServerWs = WebSocketStream<TcpStream>;

async fn client_with_backoff(base: Duration, max: Duration) -> (TcpListener, RtDbClient) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = RtDbClient::with_config(
        &format!("ws://{addr}"),
        "driver-test-db",
        || async { Some("test-token".to_string()) },
        Config {
            backoff_base: base,
            backoff_max: max,
            ..Config::default()
        },
    );
    (listener, client)
}

/// Next client frame other than the heartbeat ping.
async fn recv(ws: &mut ServerWs) -> Value {
    loop {
        let msg = timeout(WAIT, ws.next())
            .await
            .expect("timed out waiting for a client frame")
            .expect("client closed the socket")
            .unwrap();
        if let WsMessage::Text(t) = msg {
            let v: Value = serde_json::from_str(t.as_str()).unwrap();
            if v["type"] != "ping" {
                return v;
            }
        }
    }
}

async fn send(ws: &mut ServerWs, frame: Value) {
    ws.send(WsMessage::Text(frame.to_string().into()))
        .await
        .unwrap();
}

/// Accept the next dial and consume its auth frame.
async fn accept_dial(listener: &TcpListener) -> ServerWs {
    let (stream, _) = timeout(WAIT, listener.accept())
        .await
        .expect("client did not dial")
        .unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    assert_eq!(recv(&mut ws).await["type"], "auth");
    ws
}

async fn auth_ok(ws: &mut ServerWs) {
    send(
        ws,
        json!({"type":"authOk","user":{"kind":"user","email":null,"name":null}}),
    )
    .await;
}

async fn wait_state(client: &RtDbClient, want: ConnectionState) {
    let mut status = client.status_receiver();
    timeout(WAIT, status.wait_for(|s| s.state == want))
        .await
        .expect("state not reached")
        .unwrap();
}

#[tokio::test]
async fn dropping_one_of_two_handles_keeps_the_subscription_live() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;

    let a = client.subscribe(TableQuery::new("items").collect());
    let mut b = client.subscribe(TableQuery::new("items").collect());
    let subscribe = recv(&mut ws).await;
    assert_eq!(subscribe["type"], "subscribe");
    let items_id = subscribe["queryId"].clone();

    drop(a);
    // Commands are processed in order, so this marker proves the drop was.
    let _marker = client.subscribe(TableQuery::new("marker").collect());
    let next = recv(&mut ws).await;
    assert_eq!(
        next["type"], "subscribe",
        "a live handle remains, so no unsubscribe may be sent: {next}"
    );

    send(
        &mut ws,
        json!({"type":"queryUpdate","queryId":items_id,"result":[{"_id":"x"}]}),
    )
    .await;
    timeout(WAIT, b.changed()).await.unwrap().unwrap();

    drop(b);
    let last = recv(&mut ws).await;
    assert_eq!(last["type"], "unsubscribe");
    assert_eq!(last["queryId"], items_id);
    client.close();
}

#[tokio::test]
async fn handles_dropped_during_backoff_are_not_replayed() {
    let (listener, client) =
        client_with_backoff(Duration::from_secs(1), Duration::from_secs(1)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;

    let sub = client.subscribe(TableQuery::new("items").collect());
    assert_eq!(recv(&mut ws).await["type"], "subscribe");
    let feed = client.watch_changes(ChangeFeedOptions::default());
    assert_eq!(recv(&mut ws).await["type"], "feedSubscribe");

    ws.close(None).await.unwrap();
    wait_state(&client, ConnectionState::Reconnecting).await;
    drop(sub);
    drop(feed);

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    let _marker = client.subscribe(TableQuery::new("marker").collect());
    let first = recv(&mut ws).await;
    assert_eq!(first["type"], "subscribe", "unexpected replay: {first}");
    assert_eq!(
        first["query"]["table"], "marker",
        "unexpected replay: {first}"
    );
    client.close();
}

/// Reject the handshake the way the server's `reject_handshake` does.
async fn auth_err(ws: &mut ServerWs, code: &str, close_code: u16) {
    send(
        ws,
        json!({"type":"authErr","error":{"code":code,"message":"rejected"}}),
    )
    .await;
    let _ = ws
        .close(Some(CloseFrame {
            code: close_code.into(),
            reason: "".into(),
        }))
        .await;
}

#[tokio::test]
async fn transient_auth_err_is_retried() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    // No calls before the rejection: a queued command would poke an idle driver.
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "OVERLOADED", 4400).await;

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    client.close();
}

#[tokio::test]
async fn credential_auth_err_is_terminal() {
    for code in ["UNAUTHORIZED", "FORBIDDEN"] {
        let (listener, client) =
            client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
        let mut ws = accept_dial(&listener).await;
        auth_err(&mut ws, code, 4401).await;

        wait_state(&client, ConnectionState::Idle).await;
        assert!(
            timeout(Duration::from_millis(500), listener.accept())
                .await
                .is_err(),
            "{code} must not be redialed"
        );
        client.close();
    }
}

// ── Calls made without a session ────────────────────────────────────────────

type Call<T> = JoinHandle<Result<T, RtDbError>>;

fn spawn_call<T, F, Fut>(client: &RtDbClient, call: F) -> Call<T>
where
    T: Send + 'static,
    F: FnOnce(RtDbClient) -> Fut,
    Fut: Future<Output = Result<T, RtDbError>> + Send + 'static,
{
    tokio::spawn(call(client.clone()))
}

fn spawn_mutate(client: &RtDbClient, key: &'static str) -> Call<Vec<StepResult>> {
    spawn_call(client, |c| async move {
        let txn = Mutation::new().delete("items", "x").build();
        c.mutate(&txn, Some(key)).await
    })
}

async fn outcome<T>(call: Call<T>) -> Result<T, RtDbError> {
    timeout(WAIT, call)
        .await
        .expect("call never resolved")
        .unwrap()
}

async fn assert_rejected<T: std::fmt::Debug>(call: Call<T>, message: &str) {
    assert_eq!(outcome(call).await.unwrap_err().message, message);
}

async fn mutate_ok(ws: &mut ServerWs, frame: &Value) {
    send(
        ws,
        json!({"type":"mutateOk","mutId":frame["mutId"],"results":[]}),
    )
    .await;
}

/// A client that has had one good session and is now waiting out a backoff
/// far longer than the test, so only a call can wake it.
async fn client_in_backoff(config: Config) -> (TcpListener, RtDbClient) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = RtDbClient::with_config(
        &format!("ws://{addr}"),
        "driver-test-db",
        || async { Some("test-token".to_string()) },
        Config {
            backoff_base: Duration::from_secs(60),
            backoff_max: Duration::from_secs(60),
            ..config
        },
    );
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    ws.close(None).await.unwrap();
    wait_state(&client, ConnectionState::Reconnecting).await;
    (listener, client)
}

#[tokio::test]
async fn mutate_during_backoff_is_sent_on_reconnect() {
    let (listener, client) = client_in_backoff(Config::default()).await;
    let call = spawn_mutate(&client, "k1");

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = recv(&mut ws).await;
    assert_eq!(frame["type"], "mutate");
    mutate_ok(&mut ws, &frame).await;
    assert!(outcome(call).await.unwrap().is_empty());
    client.close();
}

#[tokio::test]
async fn schedule_during_backoff_is_sent_on_reconnect() {
    let (listener, client) = client_in_backoff(Config::default()).await;
    let call = spawn_call(&client, |c| async move { c.cancel_schedule("s1").await });

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = recv(&mut ws).await;
    assert_eq!(frame["type"], "cancelSchedule");
    send(
        &mut ws,
        json!({"type":"scheduleAck","scheduleId":frame["scheduleId"],"ok":true}),
    )
    .await;
    assert!(outcome(call).await.unwrap());
    client.close();
}

#[tokio::test]
async fn workflow_during_backoff_is_sent_on_reconnect() {
    let (listener, client) = client_in_backoff(Config::default()).await;
    let call = spawn_call(&client, |c| async move { c.cancel_workflow("w1").await });

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = recv(&mut ws).await;
    assert_eq!(frame["type"], "cancelWorkflow");
    send(
        &mut ws,
        json!({"type":"workflowAck","workflowId":frame["workflowId"],"ok":true}),
    )
    .await;
    assert!(outcome(call).await.unwrap());
    client.close();
}

#[tokio::test]
async fn queued_calls_keep_call_order_across_kinds_and_failed_dials() {
    let (listener, client) = client_in_backoff(Config::default()).await;
    // Each call wakes one redial; failing it leaves the call queued. The
    // workflow goes first so a per-kind replay would reorder it.
    let _workflow = spawn_call(&client, |c| async move { c.cancel_workflow("w1").await });
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "OVERLOADED", 4400).await;
    wait_state(&client, ConnectionState::Reconnecting).await;
    let _first = spawn_mutate(&client, "first");
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "OVERLOADED", 4400).await;
    wait_state(&client, ConnectionState::Reconnecting).await;
    let _schedule = spawn_call(&client, |c| async move { c.cancel_schedule("s1").await });
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "OVERLOADED", 4400).await;
    wait_state(&client, ConnectionState::Reconnecting).await;
    let _second = spawn_mutate(&client, "second");

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    assert_eq!(recv(&mut ws).await["type"], "cancelWorkflow");
    assert_eq!(recv(&mut ws).await["idempotencyKey"], "first");
    assert_eq!(recv(&mut ws).await["type"], "cancelSchedule");
    assert_eq!(recv(&mut ws).await["idempotencyKey"], "second");
    client.close();
}

#[tokio::test]
async fn call_without_a_token_is_queued_until_one_exists() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let has_token = Arc::new(AtomicBool::new(false));
    let token_flag = Arc::clone(&has_token);
    let client = RtDbClient::new(&format!("ws://{addr}"), "driver-test-db", move || {
        let token = token_flag
            .load(Ordering::SeqCst)
            .then(|| "test-token".to_string());
        async move { token }
    });
    wait_state(&client, ConnectionState::Idle).await;
    let mut call = spawn_mutate(&client, "k1");
    assert!(
        timeout(Duration::from_millis(200), &mut call)
            .await
            .is_err(),
        "call must stay pending without a token"
    );

    has_token.store(true, Ordering::SeqCst);
    client.connect();
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = recv(&mut ws).await;
    assert_eq!(frame["type"], "mutate");
    mutate_ok(&mut ws, &frame).await;
    outcome(call).await.unwrap();
    client.close();
}

#[tokio::test]
async fn call_after_a_rejected_credential_is_refused_and_never_sent() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    wait_state(&client, ConnectionState::Idle).await;

    let first = spawn_mutate(&client, "dead-1");
    let second = spawn_mutate(&client, "dead-2");
    assert_rejected(first, "client is closed").await;
    assert_rejected(second, "client is closed").await;

    // The refused calls still trigger a redial; it must not carry them.
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    let _live = spawn_mutate(&client, "live");
    assert_eq!(recv(&mut ws).await["idempotencyKey"], "live");
    client.close();
}

#[tokio::test]
async fn queued_call_is_rejected_when_the_redial_rejects_the_credential() {
    let (listener, client) = client_in_backoff(Config::default()).await;
    let call = spawn_mutate(&client, "k1");
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    assert_rejected(call, "authentication failed").await;
    client.close();
}

#[tokio::test]
async fn queued_call_is_rejected_by_close() {
    let (listener, client) = client_in_backoff(Config::default()).await;
    let call = spawn_mutate(&client, "k1");
    // The redial proves the driver has taken the call off the channel.
    let mut ws = accept_dial(&listener).await;
    client.close();
    // close() does not abort a handshake already in progress.
    auth_ok(&mut ws).await;
    assert_rejected(call, "client is closed").await;
    while let Some(Ok(msg)) = timeout(WAIT, ws.next()).await.unwrap() {
        assert!(!msg.is_text(), "sent after close: {msg}");
    }
}

#[tokio::test]
async fn calls_made_during_a_rejected_handshake_share_the_rejection() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    let first = spawn_mutate(&client, "first");
    let second = spawn_mutate(&client, "second");
    tokio::time::sleep(Duration::from_millis(100)).await;
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;

    assert_rejected(first, "authentication failed").await;
    assert_rejected(second, "authentication failed").await;
    client.close();
}

#[tokio::test]
async fn refused_call_reverts_its_optimistic_overlay() {
    let (listener, client) = client_in_backoff(Config {
        optimistic_updates: true,
        ..Config::default()
    })
    .await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = recv(&mut ws).await;
    let rows = json!([{"_id":"x"}]);
    send(
        &mut ws,
        json!({"type":"queryUpdate","queryId":frame["queryId"],"result":rows}),
    )
    .await;
    timeout(WAIT, sub.changed()).await.unwrap().unwrap();
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    wait_state(&client, ConnectionState::Idle).await;

    assert_rejected(spawn_mutate(&client, "dead"), "client is closed").await;
    assert_eq!(sub.value::<Value>().unwrap(), Some(rows));
    client.close();
}

#[tokio::test]
async fn call_right_after_an_explicit_connect_is_queued() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    wait_state(&client, ConnectionState::Idle).await;

    client.connect();
    let txn = Mutation::new().delete("items", "x").build();
    let mut call = Box::pin(client.mutate(&txn, Some("k1")));
    // Puts the call on the channel before the driver runs again.
    assert!(poll!(&mut call).is_pending());

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = tokio::select! {
        frame = recv(&mut ws) => frame,
        result = &mut call => panic!("resolved without being sent: {result:?}"),
    };
    mutate_ok(&mut ws, &frame).await;
    timeout(WAIT, call).await.unwrap().unwrap();
    client.close();
}

// ── Published status ────────────────────────────────────────────────────────

/// Waits on [`RtDbClient::status`] alone: `wait_state` takes a receiver, and
/// these transitions must be stored without one.
async fn poll_status(client: &RtDbClient, want: ConnectionState) {
    timeout(WAIT, async {
        while client.status().state != want {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("state not reached");
}

#[tokio::test]
async fn status_tracks_every_transition_without_a_receiver() {
    let (listener, client) =
        client_with_backoff(Duration::from_secs(60), Duration::from_secs(60)).await;
    let mut ws = accept_dial(&listener).await;
    assert_eq!(client.status().state, ConnectionState::Connecting);

    auth_ok(&mut ws).await;
    poll_status(&client, ConnectionState::Connected).await;
    assert!(client.status().user.is_some());

    ws.close(None).await.unwrap();
    poll_status(&client, ConnectionState::Reconnecting).await;

    client.connect();
    let mut ws = accept_dial(&listener).await;
    assert_eq!(client.status().state, ConnectionState::Connecting);

    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    poll_status(&client, ConnectionState::Idle).await;
    assert!(client.status().user.is_none());

    client.close();
    assert_eq!(client.status().state, ConnectionState::Closed);
}

#[tokio::test]
async fn connect_on_an_open_session_publishes_nothing() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    let status = client.status_receiver();

    client.connect();
    assert!(!status.has_changed().unwrap());

    // Commands are processed in order, so this marker proves the wake was.
    let _marker = client.subscribe(TableQuery::new("marker").collect());
    assert_eq!(recv(&mut ws).await["type"], "subscribe");
    assert!(!status.has_changed().unwrap());
    assert_eq!(client.status().state, ConnectionState::Connected);
    client.close();
}

#[tokio::test]
async fn rev5_oversize_call_is_rejected_not_resent_forever() {
    use tokio_tungstenite::accept_async_with_config;
    use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_secs(15)).await;
    let sessions = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&sessions);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let config = WebSocketConfig::default()
                .max_message_size(Some(128 * 1024))
                .max_frame_size(Some(128 * 1024));
            let mut ws = accept_async_with_config(stream, Some(config))
                .await
                .unwrap();
            ws.next().await;
            auth_ok(&mut ws).await;
            seen.fetch_add(1, Ordering::SeqCst);
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(t) = msg {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    if v["type"] == "mutate" {
                        mutate_ok(&mut ws, &v).await;
                    }
                }
            }
            // refuse_oversize: error frame, close, short grace, drop.
            let _ = ws
                .send(WsMessage::Text(
                    json!({"type":"protocolErr","error":{"code":"BAD_REQUEST","message":"too large"}})
                        .to_string()
                        .into(),
                ))
                .await;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });
    wait_state(&client, ConnectionState::Connected).await;
    let big = spawn_call(&client, |c| async move {
        let doc = json!({"blob": "x".repeat(16 * 1024 * 1024)});
        let txn = Mutation::new().insert("items", doc).build();
        c.mutate(&txn, None).await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let small = spawn_mutate(&client, "small");
    let small_result = timeout(Duration::from_secs(8), small).await;
    let n = sessions.load(Ordering::SeqCst);
    assert!(
        big.is_finished() && small_result.is_ok(),
        "after 8s: sessions={n}, oversize call finished={}, later small call finished={}",
        big.is_finished(),
        small_result.is_ok()
    );
}

#[tokio::test]
async fn rev11_oversize_threshold() {
    use tokio_tungstenite::accept_async_with_config;
    use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
    let mut looping = Vec::new();
    for kib in [100usize, 200, 512, 1024, 2048, 4096] {
        let (listener, client) =
            client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let config = WebSocketConfig::default()
                    .max_message_size(Some(128 * 1024))
                    .max_frame_size(Some(128 * 1024));
                let mut ws = accept_async_with_config(stream, Some(config))
                    .await
                    .unwrap();
                ws.next().await;
                auth_ok(&mut ws).await;
                while let Some(Ok(msg)) = ws.next().await {
                    if let WsMessage::Text(t) = msg {
                        let v: Value = serde_json::from_str(t.as_str()).unwrap();
                        mutate_ok(&mut ws, &v).await;
                    }
                }
                let _ = ws.close(None).await;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        });
        let call = spawn_call(&client, move |c| async move {
            let doc = json!({"blob": "x".repeat(kib * 1024)});
            c.mutate(&Mutation::new().insert("items", doc).build(), None)
                .await
        });
        if timeout(Duration::from_secs(4), call).await.is_err() {
            looping.push(kib);
        }
        server.abort();
        client.close();
    }
    assert!(
        looping.is_empty(),
        "never resolved within 4s, KiB: {looping:?}"
    );
}

#[tokio::test]
async fn rev1a_close_during_a_rejected_handshake_ends_closed() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    client.close();
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(client.status().state, ConnectionState::Closed);
}

#[tokio::test]
async fn rev1b_client_dropped_during_a_rejected_handshake_ends_its_subscriptions() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    assert_eq!(recv(&mut ws).await["type"], "subscribe");
    ws.close(None).await.unwrap();
    let mut ws = accept_dial(&listener).await;
    drop(client);
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    timeout(Duration::from_secs(3), sub.changed())
        .await
        .expect("driver leaked: changed() never reports the client is gone")
        .unwrap_err();
}

#[tokio::test]
async fn rev1c_control_client_dropped_during_an_accepted_handshake() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    assert_eq!(recv(&mut ws).await["type"], "subscribe");
    ws.close(None).await.unwrap();
    let mut ws = accept_dial(&listener).await;
    drop(client);
    auth_ok(&mut ws).await;
    timeout(Duration::from_secs(3), sub.changed())
        .await
        .expect("driver leaked")
        .unwrap_err();
}

#[tokio::test]
async fn rev9_closed_is_the_last_state_published_after_close() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    client.close();
    let mut status = client.status_receiver();
    assert_eq!(status.borrow_and_update().state, ConnectionState::Closed);
    let log = tokio::spawn(async move {
        let mut seen = Vec::new();
        while timeout(Duration::from_millis(500), status.changed())
            .await
            .is_ok_and(|r| r.is_ok())
        {
            seen.push(status.borrow_and_update().state);
        }
        seen
    });
    auth_err(&mut ws, "OVERLOADED", 4400).await;
    let seen = log.await.unwrap();
    assert!(
        seen.iter().all(|s| *s == ConnectionState::Closed),
        "published after Closed: {seen:?}"
    );
}

#[tokio::test]
async fn rev2_calls_buffered_during_a_handshake_do_not_skip_later_backoffs() {
    let (listener, client) =
        client_with_backoff(Duration::from_secs(60), Duration::from_secs(60)).await;
    let mut ws = accept_dial(&listener).await;
    let _calls: Vec<_> = (0..20).map(|_| spawn_mutate(&client, "k")).collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    auth_err(&mut ws, "OVERLOADED", 4400).await;
    let mut redials = 0;
    while let Ok(Ok((stream, _))) = timeout(Duration::from_secs(1), listener.accept()).await {
        redials += 1;
        let mut ws = accept_async(stream).await.unwrap();
        recv(&mut ws).await;
        auth_err(&mut ws, "OVERLOADED", 4400).await;
    }
    assert!(
        redials <= 1,
        "{redials} immediate redials under a 60s backoff"
    );
}

#[tokio::test]
async fn rev8_rejected_credential_is_not_redialed_when_a_subscribe_was_pending() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let _sub = client.subscribe(TableQuery::new("items").collect());
    let mut ws = accept_dial(&listener).await;
    auth_err(&mut ws, "UNAUTHORIZED", 4401).await;
    assert!(
        timeout(Duration::from_millis(500), listener.accept())
            .await
            .is_err(),
        "the rejected credential was dialed again"
    );
}

#[tokio::test]
async fn zev13a_a_stalled_send_times_out() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = RtDbClient::with_config(
        &format!("ws://{addr}"),
        "db",
        || async { Some("t".to_string()) },
        Config {
            heartbeat: Duration::from_millis(100),
            ..Config::default()
        },
    );
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    // The peer keeps the socket open but stops reading; enough frames under the
    // size cap fill both socket buffers.
    let calls: Vec<_> = (0..800)
        .map(|_| {
            spawn_call(&client, |c| async move {
                let doc = json!({"blob": "x".repeat(60 * 1024)});
                c.mutate(&Mutation::new().insert("items", doc).build(), None)
                    .await
            })
        })
        .collect();
    // Filling the buffers takes seconds on a loaded host, so poll to a deadline.
    timeout(Duration::from_secs(20), async {
        while client.status().state == ConnectionState::Connected {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a stalled send must end the session");
    client.close();
    drop(calls);
    drop(ws);
}

#[tokio::test]
async fn zev13b_close_interrupts_a_stalled_send() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = RtDbClient::with_config(
        &format!("ws://{addr}"),
        "db",
        || async { Some("t".to_string()) },
        Config {
            heartbeat: Duration::from_secs(60),
            ..Config::default()
        },
    );
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    // The peer keeps the socket open but stops reading; enough frames under the
    // size cap fill both socket buffers.
    let calls: Vec<_> = (0..800)
        .map(|_| {
            spawn_call(&client, |c| async move {
                let doc = json!({"blob": "x".repeat(60 * 1024)});
                c.mutate(&Mutation::new().insert("items", doc).build(), None)
                    .await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(2)).await;
    client.close();
    for call in calls {
        outcome(call).await.unwrap_err();
    }
    drop(ws);
}

#[tokio::test]
async fn rev4_close_reverts_overlays_of_calls_still_on_the_channel() {
    let (listener, client) = client_in_backoff(Config {
        optimistic_updates: true,
        ..Config::default()
    })
    .await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = recv(&mut ws).await;
    let rows = json!([{"_id":"x"}]);
    send(
        &mut ws,
        json!({"type":"queryUpdate","queryId":frame["queryId"],"result":rows}),
    )
    .await;
    timeout(WAIT, sub.changed()).await.unwrap().unwrap();
    ws.close(None).await.unwrap();
    wait_state(&client, ConnectionState::Reconnecting).await;
    client.connect();
    let mut ws = accept_dial(&listener).await;
    let call = spawn_mutate(&client, "k1");
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.close();
    auth_ok(&mut ws).await;
    assert_rejected(call, "client is closed").await;
    assert_eq!(sub.value::<Value>().unwrap(), Some(rows));
}

#[tokio::test]
async fn rev6_close_resolves_calls_while_the_token_is_pending() {
    let client = RtDbClient::new("ws://127.0.0.1:9", "db", std::future::pending);
    let call = spawn_mutate(&client, "k1");
    tokio::time::sleep(Duration::from_millis(50)).await;
    client.close();
    assert_rejected(call, "client is closed").await;
}

#[tokio::test]
async fn handles_asked_for_after_close_are_already_ended() {
    let client = RtDbClient::new("ws://127.0.0.1:9", "db", std::future::pending);
    client.close();
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let mut room = client.presence("room", None);
    let mut feed = client.watch_changes(ChangeFeedOptions::default());
    timeout(WAIT, sub.changed()).await.unwrap().unwrap_err();
    timeout(WAIT, room.changed()).await.unwrap().unwrap_err();
    assert!(timeout(WAIT, feed.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn zev12_close_ends_subscriptions_while_a_handle_is_held() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let mut feed = client.watch_changes(ChangeFeedOptions::default());
    client.close();
    let s = timeout(Duration::from_secs(2), sub.changed()).await.is_ok();
    let f = timeout(Duration::from_secs(2), feed.next()).await.is_ok();
    assert!(
        s && f,
        "after close(): changed() resolved={s}, feed.next() resolved={f}"
    );
}

#[tokio::test]
async fn rev3_presence_snapshot_without_a_handle_is_kept() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    drop(client.presence("room", None));
    assert_eq!(recv(&mut ws).await["type"], "presence");
    send(
        &mut ws,
        json!({"type":"presenceSnapshot","room":"room","members":[]}),
    )
    .await;
    let mut marker = client.subscribe(TableQuery::new("marker").collect());
    let frame = recv(&mut ws).await;
    send(
        &mut ws,
        json!({"type":"queryUpdate","queryId":frame["queryId"],"result":[]}),
    )
    .await;
    timeout(WAIT, marker.changed()).await.unwrap().unwrap();
    let again = client.presence("room", None);
    let rejoin = timeout(Duration::from_millis(500), ws.next()).await.is_ok();
    assert!(!rejoin, "a second join was sent");
    assert!(
        again.members().unwrap().is_some(),
        "snapshot lost and no join was re-sent: the handle stays Pending"
    );
}

#[tokio::test]
async fn rev7_second_subscriber_stream_yields_the_current_value() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let mut a = client.subscribe(TableQuery::new("items").collect());
    let frame = recv(&mut ws).await;
    send(
        &mut ws,
        json!({"type":"queryUpdate","queryId":frame["queryId"],"result":[1]}),
    )
    .await;
    timeout(WAIT, a.changed()).await.unwrap().unwrap();
    let b = client.subscribe(TableQuery::new("items").collect());
    assert!(b.value::<Value>().unwrap().is_some());
    let mut stream = Box::pin(b.into_stream());
    timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("stream yields nothing for an already-resolved query");
}

#[tokio::test(flavor = "multi_thread")]
async fn rev10_concurrent_drop_of_the_last_two_handles_closes() {
    let mut leaked = 0;
    for _ in 0..20_000 {
        let a = RtDbClient::new("ws://127.0.0.1:9", "db", std::future::pending);
        let status = a.status_receiver();
        let b = a.clone();
        let gate = Arc::new(std::sync::Barrier::new(2));
        let g = Arc::clone(&gate);
        let t = std::thread::spawn(move || {
            g.wait();
            drop(a);
        });
        gate.wait();
        drop(b);
        t.join().unwrap();
        if status.borrow().state != ConnectionState::Closed {
            leaked += 1;
        }
    }
    assert_eq!(leaked, 0, "of 20000 pairs, this many never closed");
}

// ── Oversize frames ──────────────────────────────────────────────────────────

fn huge() -> String {
    "x".repeat(70 * 1024)
}

async fn connected() -> (TcpListener, RtDbClient, ServerWs) {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_millis(100)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    (listener, client, ws)
}

/// The next frame after `call` must be the marker, both live and on the replay
/// of a fresh session, which must otherwise hold only `replayed`.
async fn assert_nothing_sent_or_replayed(
    listener: &TcpListener,
    client: &RtDbClient,
    mut ws: ServerWs,
    replayed: &[Value],
) {
    let _marker = client.subscribe(TableQuery::new("marker").collect());
    let next = recv(&mut ws).await;
    assert_eq!(
        next["query"]["table"],
        "marker",
        "sent: {:.120}",
        next.to_string()
    );

    ws.close(None).await.unwrap();
    let mut ws = accept_dial(listener).await;
    auth_ok(&mut ws).await;
    wait_state(client, ConnectionState::Connected).await;
    let _end = client.subscribe(TableQuery::new("end").collect());
    let mut seen = Vec::new();
    loop {
        let mut frame = recv(&mut ws).await;
        assert!(frame.to_string().len() < 1024, "oversize frame replayed");
        if frame["query"]["table"] == "end" {
            break;
        }
        if frame["query"]["table"] != "marker" {
            frame.as_object_mut().unwrap().remove("queryId");
            seen.push(frame);
        }
    }
    assert_eq!(seen, replayed);
}

fn assert_too_large(error: Option<RtDbError>) {
    let error = error.expect("the call must fail locally");
    assert!(error.message.starts_with("frame too large"), "{error}");
}

#[tokio::test]
async fn oversize_subscribe_fails_locally() {
    let (listener, client, ws) = connected().await;
    for _ in 0..2 {
        let mut sub = client.subscribe(TableQuery::new(&huge()).collect());
        assert_too_large(sub.error());
        timeout(WAIT, sub.changed()).await.unwrap().unwrap();
    }
    assert_nothing_sent_or_replayed(&listener, &client, ws, &[]).await;
    client.close();
}

#[tokio::test]
async fn oversize_presence_join_fails_locally() {
    let (listener, client, ws) = connected().await;
    let room = client.presence("big", Some(json!(huge())));
    assert_too_large(room.error());
    // Fits as `presence`, but not as the longer `leavePresence`.
    let name = "r".repeat(64 * 1024 - r#"{"type":"presence","room":""}"#.len());
    let edge = client.presence(&name, None);
    assert_too_large(edge.error());
    assert_nothing_sent_or_replayed(&listener, &client, ws, &[]).await;
    client.close();
}

#[tokio::test]
async fn oversize_rejoin_state_is_not_cached_for_replay() {
    let (listener, client, mut ws) = connected().await;
    let first = client.presence("lobby", Some(json!(1)));
    assert_eq!(recv(&mut ws).await["type"], "presence");
    let again = client.presence("lobby", Some(json!(huge())));
    assert_too_large(again.error());
    assert!(first.error().is_none(), "the joined handle is unaffected");
    let join = json!({"type":"presence","room":"lobby","state":1});
    assert_nothing_sent_or_replayed(&listener, &client, ws, &[join]).await;
    client.close();
}

#[tokio::test]
async fn oversize_presence_update_fails_locally_and_the_room_recovers() {
    let (listener, client, mut ws) = connected().await;
    let room = client.presence("lobby", Some(json!(1)));
    assert_eq!(recv(&mut ws).await["type"], "presence");
    client.update_presence("lobby", json!(huge()), None);
    assert_too_large(room.error());
    let join = json!({"type":"presence","room":"lobby","state":1});
    assert_eq!(
        recv(&mut ws).await,
        join,
        "re-join with the last good state"
    );
    send(
        &mut ws,
        json!({"type":"presenceSnapshot","room":"lobby","members":[]}),
    )
    .await;
    let mut room = client.presence("lobby", None);
    timeout(WAIT, async {
        while room.error().is_some() {
            room.changed().await.unwrap();
        }
    })
    .await
    .expect("the snapshot replaces the error");
    assert_nothing_sent_or_replayed(&listener, &client, ws, &[join]).await;
    client.close();
}

#[tokio::test]
async fn oversize_feed_subscribe_fails_locally() {
    let (listener, client, ws) = connected().await;
    let mut feed = client.watch_changes(ChangeFeedOptions {
        tables: vec![huge()],
        ..ChangeFeedOptions::default()
    });
    let first = timeout(WAIT, feed.next()).await.expect("no local error");
    assert_too_large(first.and_then(Result::err));
    assert!(timeout(WAIT, feed.next()).await.unwrap().is_none());
    drop(feed);
    // Fits now, but not once the cursor and epoch are filled in for a replay.
    let frame = r#"{"type":"feedSubscribe","feedId":"feed-2","tables":[""]}"#;
    let mut late = client.watch_changes(ChangeFeedOptions {
        tables: vec!["t".repeat(64 * 1024 - frame.len())],
        ..ChangeFeedOptions::default()
    });
    let first = timeout(WAIT, late.next()).await.expect("no local error");
    assert_too_large(first.and_then(Result::err));
    assert_nothing_sent_or_replayed(&listener, &client, ws, &[]).await;
    client.close();
}

#[tokio::test]
async fn oversize_auth_token_is_never_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = RtDbClient::new(&format!("ws://{addr}"), "driver-test-db", || async {
        Some(huge())
    });
    let txn = Mutation::new().delete("items", "a").build();
    tokio::select! {
        biased;
        _ = listener.accept() => panic!("dialed with an unsendable auth frame"),
        result = client.mutate(&txn, None) => assert!(result.is_err()),
    }
    client.close();
}

#[tokio::test]
async fn oversize_update_then_leave_while_dialing_does_not_rejoin_the_room() {
    let (listener, client, mut ws) = connected().await;
    let _room = client.presence("lobby", None);
    assert_eq!(recv(&mut ws).await["type"], "presence");
    ws.close(None).await.unwrap();
    let mut ws = accept_dial(&listener).await;
    client.update_presence("lobby", json!(huge()), None);
    client.leave_presence("lobby");
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    let _marker = client.subscribe(TableQuery::new("marker").collect());
    let first = recv(&mut ws).await;
    assert_eq!(first["query"]["table"], "marker", "sent: {first}");
    client.close();
}

// ── Zero heartbeat ───────────────────────────────────────────────────────────

#[tokio::test]
async fn zero_heartbeat_disables_the_heartbeat() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = RtDbClient::with_config(
        &format!("ws://{addr}"),
        "driver-test-db",
        || async { Some("test-token".to_string()) },
        Config {
            heartbeat: Duration::ZERO,
            ..Config::default()
        },
    );
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;

    let idle = timeout(Duration::from_millis(300), ws.next()).await;
    assert!(idle.is_err(), "an idle session sent {idle:?}");
    let _sub = client.subscribe(TableQuery::new("items").collect());
    assert_eq!(recv(&mut ws).await["type"], "subscribe");
    assert_eq!(client.status().state, ConnectionState::Connected);
    client.close();
}

// ── Presence traffic and the backoff ─────────────────────────────────────────

/// Join `lobby`, then leave the client in a 60s backoff (or, with `reject`,
/// refused by the server) and prove presence updates and a leave do not dial.
async fn presence_traffic_dials(reject: bool) {
    let (listener, client) =
        client_with_backoff(Duration::from_secs(60), Duration::from_secs(60)).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    wait_state(&client, ConnectionState::Connected).await;
    let _room = client.presence("lobby", None);
    assert_eq!(recv(&mut ws).await["type"], "presence");

    if reject {
        ws.send(WsMessage::Close(Some(CloseFrame {
            code: 4401.into(),
            reason: "revoked".into(),
        })))
        .await
        .unwrap();
        wait_state(&client, ConnectionState::Idle).await;
    } else {
        ws.close(None).await.unwrap();
        wait_state(&client, ConnectionState::Reconnecting).await;
    }

    client.update_presence("lobby", json!(1), None);
    client.leave_presence("lobby");
    assert!(
        timeout(Duration::from_millis(500), listener.accept())
            .await
            .is_err(),
        "presence traffic dialed again"
    );
    client.close();
}

#[tokio::test]
async fn presence_updates_do_not_cut_the_backoff_short() {
    presence_traffic_dials(false).await;
}

#[tokio::test]
async fn presence_updates_do_not_redial_a_rejected_credential() {
    presence_traffic_dials(true).await;
}

// ── presenceErr after a confirmed join ───────────────────────────────────────

fn snapshot_of(connection: &str) -> Value {
    json!({"type":"presenceSnapshot","room":"lobby","members":[
        {"connectionId":connection,"user":{"kind":"user","email":null,"name":null},"state":null}]})
}

fn presence_err(code: &str) -> Value {
    json!({"type":"presenceErr","room":"lobby","error":{"code":code,"message":"refused"}})
}

fn member_ids(room: &par_rt_db_client::Presence) -> Vec<String> {
    let members = room.members().expect("the room must not be in error");
    let members = members.unwrap_or_default();
    members.into_iter().map(|m| m.connection_id).collect()
}

#[tokio::test]
async fn presence_err_after_the_snapshot_keeps_the_room() {
    let (_listener, client, mut ws) = connected().await;
    let mut room = client.presence("lobby", None);
    assert_eq!(recv(&mut ws).await["type"], "presence");
    send(&mut ws, snapshot_of("a")).await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();

    send(&mut ws, presence_err("RATE_LIMITED")).await;
    send(
        &mut ws,
        json!({"type":"presenceDelta","room":"lobby","seq":1,"left":[],"stateChanged":[],
               "joined":[{"connectionId":"b","user":{"kind":"user","email":null,"name":null},"state":null}]}),
    )
    .await;
    timeout(WAIT, async {
        while member_ids(&room) != ["a", "b"] {
            room.changed().await.unwrap();
        }
    })
    .await
    .expect("the delta after the error must still be folded");
    let error = room.update_error().expect("the refusal is reported");
    assert_eq!(error.message, "refused");
    client.close();
}

#[tokio::test]
async fn presence_err_before_the_snapshot_ends_the_room() {
    let (_listener, client, mut ws) = connected().await;
    let mut room = client.presence("lobby", None);
    assert_eq!(recv(&mut ws).await["type"], "presence");
    send(&mut ws, presence_err("FORBIDDEN")).await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    assert!(room.error().is_some());
    client.close();
}

#[tokio::test]
async fn presence_err_on_a_rejoin_after_reconnect_ends_the_room() {
    let (listener, client, mut ws) = connected().await;
    let mut room = client.presence("lobby", None);
    assert_eq!(recv(&mut ws).await["type"], "presence");
    send(&mut ws, snapshot_of("a")).await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    ws.close(None).await.unwrap();

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    assert_eq!(recv(&mut ws).await["type"], "presence");
    send(&mut ws, presence_err("FORBIDDEN")).await;
    timeout(WAIT, async {
        while room.error().is_none() {
            room.changed().await.unwrap();
        }
    })
    .await
    .expect("a refused re-join must not hide behind the old member list");
    client.close();
}
