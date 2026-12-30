//! The HTTP serve loop, with a bound on how long a request head may take.
//!
//! `axum::serve` gives hyper no timer, which silently disables hyper's header
//! read timeout: a connection that sends nothing, or half a header, is then
//! held for as long as the client likes and costs one file descriptor.

use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use axum::http::Request;
use axum::serve::Listener;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tower::ServiceExt;

/// How long a connection may take to deliver a complete request head. hyper
/// runs the same timer while a keep-alive connection is idle, so this stays
/// above the 90 s idle pool of cloudflared and reqwest.
pub const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(120);

/// The longest gap allowed between two frames of a request body. It does not
/// bound the total time of an upload.
pub const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Serves `router` on `listener` over HTTP/1.1, passing each peer address as
/// `ConnectInfo<SocketAddr>`.
///
/// When `shutdown` resolves, the loop stops accepting, asks every connection
/// to finish its current request and returns once all of them have closed. An
/// upgraded WebSocket is not waited for. The future never yields an error; the
/// `io::Result` matches what [`crate::shutdown::serve_with_drain_bound`] takes.
pub async fn serve<F>(
    mut listener: TcpListener,
    router: Router,
    header_read_timeout: Duration,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()>,
{
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout);
    let closing = CancellationToken::new();
    let connections = TaskTracker::new();
    let mut shutdown = pin!(shutdown);

    loop {
        // `Listener::accept` logs accept errors and backs off instead of
        // returning them.
        let (io, peer): (_, SocketAddr) = tokio::select! {
            accepted = Listener::accept(&mut listener) => accepted,
            () = shutdown.as_mut() => break,
        };
        let service = router
            .clone()
            .map_request(move |mut request: Request<Incoming>| {
                request.extensions_mut().insert(ConnectInfo(peer));
                request
            });
        let connection = builder
            .serve_connection(TokioIo::new(io), TowerToHyperService::new(service))
            .with_upgrades();
        let closing = closing.clone();
        connections.spawn(async move {
            let mut connection = pin!(connection);
            let result = tokio::select! {
                result = connection.as_mut() => result,
                () = closing.cancelled() => {
                    connection.as_mut().graceful_shutdown();
                    connection.await
                }
            };
            if let Err(err) = result {
                tracing::trace!(%peer, error = %err, "connection ended with an error");
            }
        });
    }

    drop(listener);
    closing.cancel();
    connections.close();
    connections.wait().await;
    Ok(())
}
