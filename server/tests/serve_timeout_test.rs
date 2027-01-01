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
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;

use crate::common::{TestDb, admin_post, spawn_app_with_timeouts, test_state, wrap_test_db};

/// Only catches a hang.
const CEILING: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(500);
/// A bound that must not be the one that fires.
const LONG: Duration = Duration::from_secs(600);
/// A write-stall bound that a client reading with short pauses outlasts.
const READING_BOUND: Duration = Duration::from_secs(1);

const MIB: usize = 1024 * 1024;
/// Documents of a mebibyte each: read together they overflow the socket
/// buffers of a connection that has stopped reading.
const DOCS: usize = 24;
/// The start of every document's text, in a query answer and in an export line.
const MARKER: &str = "\"s\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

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
    String::from_utf8_lossy(&read_bytes_to_close(socket).await).into_owned()
}

async fn read_bytes_to_close(socket: &mut TcpStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 65536];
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
    out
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

/// A server whose write-stall bound is `stall`, over one database whose table
/// `b` holds [`DOCS`] documents. Sending on the channel starts a graceful
/// shutdown; the task ends only once every connection has closed.
struct StallApp {
    addr: SocketAddr,
    db: TestDb,
    token: String,
    shutdown: tokio::sync::oneshot::Sender<()>,
    served: tokio::task::JoinHandle<std::io::Result<()>>,
}

async fn stall_app(stall: Duration, header_read: Duration) -> StallApp {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create database");
    let schema = serde_json::from_value::<rtdb_server::schema::SchemaDef>(
        json!({"tables": {"b": {"fields": {"s": {"type": "string"}, "n": {"type": "number"}}}}}),
    )
    .expect("schema");
    rtdb_server::ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("push schema");
    let db = wrap_test_db(name);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("read local addr");
    let (shutdown, closing) = tokio::sync::oneshot::channel();
    let served = tokio::spawn(rtdb_server::serve::serve(
        listener,
        rtdb_server::build_router_with_timeouts(state.clone(), LONG, stall),
        header_read,
        async move {
            let _ = closing.await;
        },
    ));
    let minted = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db.as_str(), "name": "stall"}),
    )
    .await;
    let token = minted.json::<Value>().await.expect("minted token")["token"]
        .as_str()
        .expect("token")
        .to_string();
    for n in 0..DOCS {
        let status = reqwest::Client::new()
            .post(format!("http://{addr}/api/mutate"))
            .bearer_auth(&token)
            .json(&json!({"db": db.as_str(), "txn": {"steps": [
                {"op": "insert", "table": "b", "doc": {"s": "x".repeat(MIB), "n": n}}
            ]}}))
            .send()
            .await
            .expect("seed a document")
            .status();
        assert_eq!(status, 200);
    }
    StallApp {
        addr,
        db,
        token,
        shutdown,
        served,
    }
}

/// HTTP/1.0, so a whole answer is the raw bytes up to the close, unframed.
fn post_request(path: &str, credential: &str, body: &str) -> Vec<u8> {
    format!(
        "POST {path} HTTP/1.0\r\nHost: localhost\r\n\
         Authorization: Bearer {credential}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Waits for the response to start, without consuming any of it.
async fn response_started(socket: &mut TcpStream) {
    tokio::time::timeout(CEILING, socket.peek(&mut [0u8; 1]))
        .await
        .expect("no response")
        .expect("peek");
}

/// The client reads the status line and then nothing: the server must end the
/// connection, which a graceful shutdown waits for.
async fn stalled_answer_is_closed(app: StallApp, request: &[u8]) {
    let mut socket = connect(app.addr, request).await;
    response_started(&mut socket).await;
    app.shutdown.send(()).expect("server is running");
    tokio::time::timeout(CEILING, app.served)
        .await
        .expect("the server still holds the unread answer")
        .expect("serve task")
        .expect("serve loop");
    let received = read_bytes_to_close(&mut socket).await;
    assert!(
        received.len() < DOCS * MIB,
        "got the whole answer: {} bytes",
        received.len()
    );
}

#[tokio::test]
async fn a_stalled_query_answer_is_closed() {
    let app = stall_app(SHORT, LONG).await;
    let body = json!({"db": app.db.as_str(), "query": {"table": "b", "take": DOCS}}).to_string();
    let request = post_request("/api/query", &app.token, &body);
    stalled_answer_is_closed(app, &request).await;
}

#[tokio::test]
async fn a_stalled_admin_query_answer_is_closed() {
    let app = stall_app(SHORT, LONG).await;
    let path = format!("/admin/db/{}/query", app.db.as_str());
    let body = json!({"query": {"table": "b", "take": DOCS}}).to_string();
    let request = post_request(&path, "test-admin-key", &body);
    stalled_answer_is_closed(app, &request).await;
}

/// The body of an HTTP/1.0 answer: everything after the response head.
fn body_of(reply: &[u8]) -> &[u8] {
    let end = reply
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("response head")
        + 4;
    &reply[end..]
}

#[tokio::test]
async fn a_slow_reading_client_keeps_the_whole_answer() {
    let app = stall_app(READING_BOUND, LONG).await;
    let body = json!({"db": app.db.as_str(), "query": {"table": "b", "take": DOCS}}).to_string();
    let request = post_request("/api/query", &app.token, &body);

    let whole = read_bytes_to_close(&mut connect(app.addr, &request).await).await;
    let whole = body_of(&whole);
    assert_eq!(
        whole
            .windows(MARKER.len())
            .filter(|w| *w == MARKER.as_bytes())
            .count(),
        DOCS
    );

    let mut socket = connect(app.addr, &request).await;
    let mut read = Vec::new();
    // On the heap: a mebibyte on the test thread's stack overflows it.
    let mut buf = vec![0u8; MIB];
    let started = tokio::time::Instant::now();
    // No pause comes near the bound; together they outlast it.
    while started.elapsed() < READING_BOUND * 3 {
        let n = tokio::time::timeout(CEILING, socket.read(&mut buf))
            .await
            .expect("no answer")
            .expect("read");
        assert!(
            n > 0,
            "the server closed the answer after {} bytes",
            read.len()
        );
        read.extend_from_slice(&buf[..n]);
        tokio::time::sleep(READING_BOUND / 10).await;
    }
    read.extend(read_bytes_to_close(&mut socket).await);
    let slow = body_of(&read);
    assert!(
        slow == whole,
        "a slow reader got {} bytes of a {}-byte answer",
        slow.len(),
        whole.len()
    );
}

#[tokio::test]
async fn a_stalled_export_stays_open() {
    let app = stall_app(SHORT, SHORT).await;
    let request = format!(
        "GET /admin/export-db?db={} HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: Bearer test-admin-key\r\nConnection: close\r\n\r\n",
        app.db.as_str()
    );
    let mut socket = connect(app.addr, request.as_bytes()).await;
    response_started(&mut socket).await;

    outlast_header_bound(app.addr).await;

    let reply = read_to_close(&mut socket).await;
    assert_eq!(reply.matches(MARKER).count(), DOCS, "export was cut short");
}
