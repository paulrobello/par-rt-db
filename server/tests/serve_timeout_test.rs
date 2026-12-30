//! The bounds on unfinished requests: a connection that never completes its
//! request head, or stalls its body, is closed. The bounds are shortened here;
//! "the bound has passed" is observed through a later silent connection being
//! closed rather than by sleeping.

use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::extract::ws::{WebSocket, WebSocketUpgrade};
use axum::response::Response;
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;

use crate::common::{spawn_app_with_timeouts, test_state};

/// Only catches a hang.
const CEILING: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(500);
/// A bound that must not be the one that fires.
const LONG: Duration = Duration::from_secs(600);

async fn spawn_router(app: Router, header_read: Duration) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("read local addr");
    tokio::spawn(rtdb_server::serve::serve(
        listener,
        app,
        header_read,
        std::future::pending(),
    ));
    addr
}

async fn connect(addr: SocketAddr, bytes: &[u8]) -> TcpStream {
    let mut socket = TcpStream::connect(addr).await.expect("connect");
    socket.write_all(bytes).await.expect("write");
    socket
}

/// Everything the server sends until it closes the connection.
async fn read_to_close(socket: &mut TcpStream) -> String {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    tokio::time::timeout(CEILING, async {
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => out.extend_from_slice(&buf[..n]),
            }
        }
    })
    .await
    .expect("the server still holds the connection");
    String::from_utf8_lossy(&out).into_owned()
}

/// Returns once a silent connection opened now has been closed, so every
/// header timer started before the call has expired too.
async fn outlast_header_bound(addr: SocketAddr) {
    read_to_close(&mut connect(addr, b"").await).await;
}

/// Reads one response whose body is `ok`.
async fn read_ok(socket: &mut TcpStream) {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    tokio::time::timeout(CEILING, async {
        while !out.ends_with(b"\r\n\r\nok") {
            let n = socket.read(&mut buf).await.expect("read response");
            assert!(n > 0, "connection closed before the response");
            out.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .expect("no response");
    assert!(out.starts_with(b"HTTP/1.1 200"));
}

fn ok_router() -> Router {
    Router::new().route("/", get(|| async { "ok" }))
}

#[tokio::test]
async fn connection_that_sends_nothing_is_closed() {
    let addr = spawn_router(ok_router(), SHORT).await;
    read_to_close(&mut connect(addr, b"").await).await;
}

#[tokio::test]
async fn connection_with_a_partial_header_is_closed() {
    let addr = spawn_router(ok_router(), SHORT).await;
    read_to_close(&mut connect(addr, b"GET / HTTP/1.1\r\n").await).await;
}

#[tokio::test]
async fn stalled_request_body_is_closed() {
    let addr = spawn_app_with_timeouts(test_state().await, LONG, SHORT).await;
    let mut socket = connect(
        addr,
        b"POST /admin/login HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
          Content-Length: 1000\r\n\r\n{",
    )
    .await;
    let reply = read_to_close(&mut socket).await;
    assert!(reply.starts_with("HTTP/1.1 4"), "reply: {reply}");
}

#[tokio::test]
async fn keep_alive_connection_is_reused_inside_the_bound() {
    let addr = spawn_router(ok_router(), LONG).await;
    let request = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
    let mut socket = connect(addr, request).await;
    read_ok(&mut socket).await;
    socket.write_all(request).await.expect("second request");
    read_ok(&mut socket).await;
}

#[tokio::test]
async fn idle_keep_alive_connection_is_closed_after_the_bound() {
    let addr = spawn_router(ok_router(), SHORT).await;
    let mut socket = connect(addr, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").await;
    read_ok(&mut socket).await;
    read_to_close(&mut socket).await;
}

#[tokio::test]
async fn handlers_see_the_peer_address() {
    let app = Router::new().route(
        "/peer",
        get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
    );
    let addr = spawn_router(app, LONG).await;
    let mut socket = connect(
        addr,
        b"GET /peer HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    let local = socket.local_addr().expect("local addr").to_string();
    let reply = read_to_close(&mut socket).await;
    assert!(reply.ends_with(&local), "reply: {reply}");
}

#[tokio::test]
async fn websocket_idle_past_the_header_bound_stays_open() {
    async fn echo(ws: WebSocketUpgrade) -> Response {
        ws.on_upgrade(|mut socket: WebSocket| async move {
            while let Some(Ok(msg)) = socket.recv().await {
                if socket.send(msg).await.is_err() {
                    break;
                }
            }
        })
    }
    let addr = spawn_router(Router::new().route("/ws", get(echo)), SHORT).await;
    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .expect("websocket upgrade");

    outlast_header_bound(addr).await;

    client
        .send(Message::Text("still here".to_string().into()))
        .await
        .expect("send");
    let echoed = tokio::time::timeout(CEILING, client.next())
        .await
        .expect("no echo")
        .expect("websocket stream ended")
        .expect("websocket error");
    assert_eq!(echoed.into_text().expect("text frame"), "still here");
}

#[tokio::test]
async fn response_streaming_past_the_header_bound_completes() {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    let rx = std::sync::Arc::new(tokio::sync::Mutex::new(Some(rx)));
    let app = Router::new().route(
        "/slow",
        get(move || async move {
            let rx = rx.lock().await.take().expect("one request");
            let stream = futures_util::stream::unfold(rx, |mut rx| async {
                rx.recv()
                    .await
                    .map(|chunk| (Ok::<_, std::io::Error>(chunk), rx))
            });
            Response::new(Body::from_stream(stream))
        }),
    );
    let addr = spawn_router(app, SHORT).await;
    let mut socket = connect(
        addr,
        b"GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    tx.send(Bytes::from_static(b"first")).expect("first chunk");

    outlast_header_bound(addr).await;

    tx.send(Bytes::from_static(b"last")).expect("last chunk");
    drop(tx);
    let reply = read_to_close(&mut socket).await;
    assert!(reply.contains("first") && reply.contains("last"), "{reply}");
}
