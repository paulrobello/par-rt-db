//! The HTTP serve loop, with a bound on how long a request head may take and,
//! for the responses that ask for it, on how long a write may stall.
//!
//! `axum::serve` gives hyper no timer, which silently disables hyper's header
//! read timeout: a connection that sends nothing, or half a header, is then
//! held for as long as the client likes and costs one file descriptor.

use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::Router;
use axum::extract::{ConnectInfo, State};
use axum::http::Request;
use axum::middleware::Next;
use axum::response::Response;
use axum::serve::Listener;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::time::{Instant, Sleep};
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

/// How long a blob download, or any other answer, may go without the client
/// accepting a byte before its connection is closed. It bounds the time an
/// unread answer is held, not how many are held at once: that still follows
/// the number of connections and the size of their answers, and memory freed
/// by a closed connection stays with the allocator. It does not bound the
/// total time of a response.
pub const WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Test-only switch (`test-support` feature): while set, no meter refills, so
/// a test can spend a bucket however slowly the server reads.
#[cfg(any(test, feature = "test-support"))]
static TEST_NO_REFILL: AtomicBool = AtomicBool::new(false);

/// Stops every [`ByteMeter`] from refilling until the returned guard drops.
#[cfg(any(test, feature = "test-support"))]
pub fn stop_byte_meter_refill() -> RefillStopped {
    TEST_NO_REFILL.store(true, Ordering::Relaxed);
    RefillStopped
}

/// Restores the refill when dropped. See [`stop_byte_meter_refill`].
#[cfg(any(test, feature = "test-support"))]
pub struct RefillStopped;

#[cfg(any(test, feature = "test-support"))]
impl Drop for RefillStopped {
    fn drop(&mut self) {
        TEST_NO_REFILL.store(false, Ordering::Relaxed);
    }
}

#[cfg(any(test, feature = "test-support"))]
fn refill_stopped() -> bool {
    TEST_NO_REFILL.load(Ordering::Relaxed)
}

#[cfg(not(any(test, feature = "test-support")))]
fn refill_stopped() -> bool {
    false
}

/// A connection's inbound byte allowance, shared between its stream and the
/// handler that upgraded it. It counts nothing until armed, so plain HTTP is
/// never limited.
///
/// The WebSocket layer hands a handler complete messages only, so the frames of
/// an unfinished fragmented message are bounded here, in bytes.
#[derive(Debug, Clone, Default)]
pub struct ByteMeter(Arc<Mutex<Meter>>);

#[derive(Debug, Default)]
enum Meter {
    #[default]
    Off,
    On(Allowance),
    Tripped,
}

#[derive(Debug)]
struct Allowance {
    left: f64,
    capacity: f64,
    per_second: f64,
    since: Instant,
}

impl ByteMeter {
    /// Allows `total` further bytes, with no refill.
    pub(crate) fn arm_total(&self, total: usize) {
        self.arm(total, 0.0);
    }

    /// Allows a burst of `capacity` bytes, refilled over `window`.
    pub(crate) fn arm_bucket(&self, capacity: usize, window: Duration) {
        self.arm(capacity, capacity as f64 / window.as_secs_f64());
    }

    /// Whether the allowance ran out. Reads fail from then on.
    pub(crate) fn tripped(&self) -> bool {
        matches!(*self.lock(), Meter::Tripped)
    }

    fn arm(&self, capacity: usize, per_second: f64) {
        let mut meter = self.lock();
        if !matches!(*meter, Meter::Tripped) {
            *meter = Meter::On(Allowance {
                left: capacity as f64,
                capacity: capacity as f64,
                per_second,
                since: Instant::now(),
            });
        }
    }

    /// Takes `bytes` from the allowance. `false` means it ran out.
    fn charge(&self, bytes: usize) -> bool {
        self.charge_at(bytes, Instant::now())
    }

    fn charge_at(&self, bytes: usize, now: Instant) -> bool {
        let mut meter = self.lock();
        let Meter::On(allowance) = &mut *meter else {
            return matches!(*meter, Meter::Off);
        };
        let per_second = if refill_stopped() {
            0.0
        } else {
            allowance.per_second
        };
        let refill = now.duration_since(allowance.since).as_secs_f64() * per_second;
        allowance.since = now;
        allowance.left = (allowance.left + refill).min(allowance.capacity) - bytes as f64;
        if allowance.left < 0.0 {
            *meter = Meter::Tripped;
            return false;
        }
        true
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Meter> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The write-stall bound of a connection's current response, shared between its
/// stream and [`bound_writes`]. Unarmed, a write may wait for ever, as SSE,
/// WebSockets, exports and backups need.
#[derive(Debug, Clone, Default)]
pub(crate) struct WriteBound(Arc<Mutex<Option<Duration>>>);

impl WriteBound {
    fn set(&self, limit: Option<Duration>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = limit;
    }

    fn limit(&self) -> Option<Duration> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Middleware: closes the connection when a write of this response stalls for
/// `limit`. A body cannot bound this itself, because hyper does not poll it
/// while the socket write is blocked. [`serve`] disarms at the next request.
pub(crate) async fn bound_writes(
    State(limit): State<Duration>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    if let Some(bound) = request.extensions().get::<WriteBound>() {
        bound.set(Some(limit));
    }
    next.run(request).await
}

/// A stream whose reads are charged to a [`ByteMeter`] and whose writes are
/// held to a [`WriteBound`].
struct Metered<T> {
    io: T,
    meter: ByteMeter,
    bound: WriteBound,
    /// Runs while a bounded write is blocked.
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<T> Metered<T> {
    /// Passes `written` on, unless writes have now been blocked for the bound.
    fn bounded<R>(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<R>>,
    ) -> Poll<io::Result<R>> {
        let limit = match self.bound.limit() {
            Some(limit) if written.is_pending() => limit,
            _ => {
                self.stalled = None;
                return written;
            }
        };
        let timer = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        ready!(timer.as_mut().poll(cx));
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "client stopped reading",
        )))
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Metered<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.meter.tripped() {
            return Poll::Ready(Err(io::Error::other("inbound byte allowance exceeded")));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        if !self.meter.charge(buf.filled().len() - before) {
            buf.set_filled(before);
            return Poll::Ready(Err(io::Error::other("inbound byte allowance exceeded")));
        }
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Metered<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.bounded(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.bounded(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Serves `router` on `listener` over HTTP/1.1, passing each peer address as
/// `ConnectInfo<SocketAddr>` and each connection's [`ByteMeter`] as an
/// extension.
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
        let meter = ByteMeter::default();
        let bound = WriteBound::default();
        let io = Metered {
            io,
            meter: meter.clone(),
            bound: bound.clone(),
            stalled: None,
        };
        let service = router
            .clone()
            .map_request(move |mut request: Request<Incoming>| {
                request.extensions_mut().insert(ConnectInfo(peer));
                request.extensions_mut().insert(meter.clone());
                // A bound belongs to the response that armed it, not to the
                // connection.
                bound.set(None);
                request.extensions_mut().insert(bound.clone());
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

#[cfg(test)]
mod tests {
    use super::*;

    const WINDOW: Duration = Duration::from_secs(10);

    /// A write half that answers each poll with the next scripted outcome:
    /// `true` accepts the bytes, `false` is pending.
    struct Scripted(std::collections::VecDeque<bool>);

    impl AsyncWrite for Scripted {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            match self.0.pop_front() {
                Some(true) => Poll::Ready(Ok(buf.len())),
                _ => Poll::Pending,
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn scripted(outcomes: &[bool], limit: Option<Duration>) -> Metered<Scripted> {
        let bound = WriteBound::default();
        bound.set(limit);
        Metered {
            io: Scripted(outcomes.iter().copied().collect()),
            meter: ByteMeter::default(),
            bound,
            stalled: None,
        }
    }

    fn write_once(io: &mut Metered<Scripted>) -> Poll<io::Result<usize>> {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        Pin::new(io).poll_write(&mut cx, b"x")
    }

    #[tokio::test]
    async fn the_stall_timer_runs_only_while_a_bounded_write_is_pending() {
        let long = Duration::from_secs(3600);
        let mut io = scripted(&[false, false, true, false], Some(long));

        assert!(write_once(&mut io).is_pending());
        let started = io.stalled.as_ref().expect("a timer").deadline();
        assert!(write_once(&mut io).is_pending());
        let kept = io.stalled.as_ref().expect("a timer").deadline();
        assert_eq!(kept, started, "a repeated poll must not restart the timer");

        assert!(write_once(&mut io).is_ready());
        assert!(io.stalled.is_none());

        assert!(write_once(&mut io).is_pending());
        assert!(io.stalled.is_some());
    }

    #[tokio::test]
    async fn an_unbounded_pending_write_starts_no_timer() {
        let mut io = scripted(&[false], None);
        assert!(write_once(&mut io).is_pending());
        assert!(io.stalled.is_none());
    }

    #[test]
    fn a_spent_bucket_trips_and_stays_tripped() {
        let meter = ByteMeter::default();
        meter.arm_bucket(100, WINDOW);
        let now = Instant::now();
        assert!(meter.charge_at(100, now));
        assert!(!meter.charge_at(1, now));
        assert!(meter.tripped());
        assert!(!meter.charge_at(0, now + WINDOW));
    }

    #[test]
    fn a_bucket_refills_over_its_window_up_to_its_capacity() {
        let meter = ByteMeter::default();
        meter.arm_bucket(100, WINDOW);
        let start = Instant::now();
        assert!(meter.charge_at(100, start));
        assert!(meter.charge_at(100, start + WINDOW));
        // A longer pause buys no more than the capacity.
        assert!(!meter.charge_at(101, start + WINDOW * 5));
    }

    #[test]
    fn a_total_does_not_refill() {
        let meter = ByteMeter::default();
        meter.arm_total(100);
        let start = Instant::now();
        assert!(meter.charge_at(100, start));
        assert!(!meter.charge_at(1, start + WINDOW));
    }

    #[test]
    fn an_unarmed_meter_never_trips() {
        let meter = ByteMeter::default();
        assert!(meter.charge_at(usize::MAX, Instant::now()));
        assert!(!meter.tripped());
    }
}
