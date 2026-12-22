//! Driver regression tests against an in-process mock `/sync` server.
//!
//! Liveness: the WS liveness check must count app-level pongs.
//! The heartbeat is an app-level `{type:"ping"}` TEXT frame and the server
//! answers with an app-level `{type:"pong"}` TEXT frame — neither side sends
//! protocol-level pings, so before the fix `Liveness::last_pong` never
//! refreshed and every session was force-reconnected at exactly `2 × heartbeat`.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#![cfg(feature = "ws")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use par_rt_db_client::{ChangeFeedOptions, Config, ConnectionState, RtDbClient, TableQuery};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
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
async fn backoff_resets_after_a_successful_session() {
    let (listener, client) =
        client_with_backoff(Duration::from_millis(20), Duration::from_secs(10)).await;

    // Without a reset the first nine delays sum to at least 5.1s.
    timeout(Duration::from_secs(2), async {
        for _ in 0..10 {
            let mut ws = accept_dial(&listener).await;
            auth_ok(&mut ws).await;
            ws.close(None).await.unwrap();
        }
    })
    .await
    .expect("reconnect delay kept growing across good sessions");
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
