//! Reactive `/sync` WebSocket handler.
//!
//! NOTE: `permessage-deflate` (RFC 7692) WS compression is NOT available here.
//! axum 0.8's WebSocket is built on `tungstenite`, which does not implement
//! permessage-deflate (no feature flag). Cutting WS bandwidth therefore
//! requires a fronting proxy (e.g. nginx with WS compression) or swapping the
//! WS library (yawc/fastwebsockets). Tracked on the kanban board as card
//! 019fa9d44c867040a0a76e1c4a928343 (WebSocket permessage-deflate compression).

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::value::RawValue;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::{Instant, interval};

use crate::AppState;
use crate::auth::session::lookup_session;
use crate::auth::{
    Principal, PrincipalCtx, authed_user, authorize, is_admin, resolve_bearer, session_still_valid,
};
use crate::db::now_ms;
use crate::error::{ErrorCode, RtDbError};
use crate::http_api::schedule::{authorize_job_scope, list_schedules_scoped};
use crate::http_api::workflow::{authorize_run_scope, list_workflows_scoped};
use crate::protocol::{ClientMessage, ScheduleWhen, ServerMessage, WorkflowSpec, WorkflowStatus};
use crate::rate_limit::{RateDecision, evaluate, evaluate_mutate};
use crate::scheduler;
use crate::serve::ByteMeter;
use crate::subs::{ConnId, next_conn_id};
use crate::workflows;
use crate::ws_feed::{self, Feeds};

const AUTH_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FRAME_BYTES: usize = 64 * 1024;
/// Inbound limit enforced by the WebSocket protocol layer, set above
/// [`MAX_FRAME_BYTES`] so an oversized frame reaches [`handle_socket`] whole
/// and is refused with the documented error frame and close code. tungstenite
/// rejects a larger frame at its header and leaves the payload unread, so a
/// frame past this limit gets the same answer only as best effort — hence a
/// small multiple of the cap, not something larger: at most one oversized
/// frame is ever buffered per connection, including before authentication.
const MAX_PROTOCOL_FRAME_BYTES: usize = MAX_FRAME_BYTES * 2;
/// How long a socket is held after refusing a frame the protocol layer
/// rejected. That frame's payload is still unread, so dropping the socket at
/// once makes the kernel reset the connection, and a peer that has not read
/// yet loses the error and close frames it was just sent.
const OVERSIZE_CLOSE_GRACE: Duration = Duration::from_millis(250);
const RATE_LIMIT_WINDOW: Duration = Duration::from_secs(10);
const RATE_LIMIT_MAX: u32 = 200;
/// Inbound bytes allowed before authentication succeeds: room for the one
/// frame the handshake takes and the read-ahead behind it.
const PRE_AUTH_BYTE_ALLOWANCE: usize = MAX_PROTOCOL_FRAME_BYTES * 2;
const PING_INTERVAL: Duration = Duration::from_secs(30);
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(75);
/// Outbound-queue high-water mark (frames): once a connection's unsent
/// `ServerMessage` backlog (subscription pushes, etc.) exceeds this many, the
/// reader on the other end is hopelessly behind and the connection is
/// dropped rather than letting the backlog grow without bound.
const MAX_OUT_QUEUE: usize = 1024;
/// Outbound-queue high-water mark (bytes): the frame cap alone does not
/// bound memory — 1024 unsent multi-megabyte query snapshots are still
/// gigabytes. `Outbound::send` enforces both caps at enqueue time, before
/// anything is buffered, and a connection that trips either one is dropped.
pub(crate) const MAX_OUT_BYTES: usize = 16 * 1024 * 1024;
/// Process-wide budget for the serialized size of every live query result
/// held for subscriptions, summed over all connections (r4-transport-01).
/// `MAX_OUT_BYTES` bounds what one connection may hold, which leaves what
/// all of them hold together bounded only by the connection count. A
/// subscribe whose result would cross this is refused with `OVERLOADED`
/// (see [`Outbound::try_live_share`]); results that grow after subscribe
/// are not checked, as for the connection's own total. Per process, so per
/// replica under `RTDB_MULTI_INSTANCE`, and a constant: it is not
/// configurable.
pub(crate) const MAX_SERVER_LIVE_BYTES: usize = 128 * 1024 * 1024;

/// What is taken of [`MAX_SERVER_LIVE_BYTES`]: the sum of every
/// [`LiveShare`]'s bytes.
static SERVER_LIVE_BYTES: AtomicU64 = AtomicU64::new(0);

/// The bytes currently held against the server's live-result budget.
#[cfg(test)]
pub(crate) fn server_live_bytes() -> u64 {
    SERVER_LIVE_BYTES.load(Ordering::Acquire)
}

/// Takes `bytes` of the server's live-result budget for a share that
/// replaces `replaced`, or returns the total that would have crossed it.
fn take_server_live(bytes: u64, replaced: u64) -> Result<(), u64> {
    SERVER_LIVE_BYTES
        .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
            let total = held.saturating_sub(replaced) + bytes;
            (total <= MAX_SERVER_LIVE_BYTES as u64).then_some(held + bytes)
        })
        .map(|_| ())
        .map_err(|held| held.saturating_sub(replaced) + bytes)
}

/// Timeout for writing one outbound frame to the socket. On timeout the
/// connection is dropped, same as any other send failure. (The enqueue-time
/// caps above bound the backlog; this bounds a single stalled write.)
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the last error frame and close of a dropped connection may take
/// to reach the socket. The reader may be exactly why the connection is being
/// dropped, so this is much shorter than `SEND_TIMEOUT`.
const FINAL_FRAME_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a socket is held after the server sent its close frame: what
/// the peer wrote behind the frame that ended the connection is still
/// arriving, and a socket dropped with unread data is reset by the kernel,
/// which throws away the frames just sent (see [`drain_after_close`]).
const CLOSE_DRAIN: Duration = Duration::from_secs(1);

/// One queued outbound frame, already serialized: the queue holds wire text
/// and nothing else, so what the byte ceiling accounts at enqueue time is
/// exactly the memory the backlog occupies. (Queueing the typed message cost
/// several times its serialized size in `serde_json::Value` nodes, and
/// serialized every frame a second time on the way out.)
#[derive(Debug)]
pub enum OutboundFrame {
    /// Text that cannot change while queued: a reply, an error, a presence or
    /// feed push, a subscription's initial result.
    Ready(String),
    /// A subscription push waiting in its [`OutboundSlot`].
    Slot(Arc<OutboundSlot>),
    /// The last frame of a connection the server is dropping: it goes out
    /// after everything queued ahead of it, then the socket closes with `code`.
    Terminal { text: String, code: u16 },
}

impl OutboundFrame {
    /// Takes the frame's wire text for sending.
    pub fn into_text(self) -> String {
        match self {
            OutboundFrame::Ready(text) => text,
            OutboundFrame::Slot(slot) => slot.take(),
            OutboundFrame::Terminal { text, .. } => text,
        }
    }

    /// The close code carried by a terminal frame.
    pub fn close_code(&self) -> Option<u16> {
        match self {
            OutboundFrame::Terminal { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// The typed message behind the frame, for code that inspects a queue.
    pub fn into_msg(self) -> Result<ServerMessage, serde_json::Error> {
        serde_json::from_str(&self.into_text())
    }
}

/// Where one subscription's pending push waits. A connection's queue holds at
/// most one [`OutboundFrame::Slot`] per subscription: while that frame is
/// still queued, a newer result for the same subscription replaces the
/// waiting one in place. A reader that has fallen behind therefore owes one
/// frame per subscription, not one per change — with a frame queued for
/// every change, 150 subscribers trailing a write stream grew the server's
/// memory ~3 MB/s toward the container limit (adversarial round 1 RT-022).
/// Coalescing loses nothing: every `queryUpdate` carries the whole result,
/// so only the latest one matters.
#[derive(Debug, Default)]
pub struct OutboundSlot(Mutex<String>);

impl OutboundSlot {
    fn lock(&self) -> std::sync::MutexGuard<'_, String> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Empties the slot and returns what waited there.
    fn take(&self) -> String {
        std::mem::take(&mut *self.lock())
    }
}

/// Per-connection outbound queue handle. Shared clones live in the
/// subscription/presence/feed registries, so `send` runs on tasks that
/// outlive any single frame; the frame-count cap (`MAX_OUT_QUEUE`, the
/// channel capacity) and the byte ceiling (`MAX_OUT_BYTES`) are both
/// enforced here at enqueue time — a connection that trips either is marked
/// for teardown (the writer loop breaks promptly, `remove_conn` runs) instead
/// of buffering without bound.
pub struct Outbound {
    tx: mpsc::Sender<OutboundFrame>,
    close: Arc<AtomicBool>,
    /// The error frame (wire text) and close code the writer loop sends when
    /// `close` is set: the first reason recorded wins. Written straight to the
    /// socket because the queue is what is over its cap.
    terminal: OnceLock<(String, u16)>,
    queued_bytes: Arc<AtomicU64>,
    /// Sum of the serialized size of every live subscription's latest result
    /// on this connection (see [`LiveShare`]). A subscribe whose result would
    /// take it past `MAX_OUT_BYTES` is refused, because a reader that holds
    /// that many live results is closed by the first fan-out that pushes them
    /// all, however promptly it reads. The same shares are summed again over
    /// every connection against `MAX_SERVER_LIVE_BYTES`.
    live_bytes: Arc<AtomicU64>,
}

/// One subscription's share of its connection's live-result budget and of
/// the server's: the serialized size of the result last sent for it. The
/// share is part of both totals while it exists and leaves both when
/// dropped, so every way a subscription ends (unsubscribe, revocation,
/// liveness eviction, teardown) returns its bytes without a call site to
/// forget.
#[derive(Debug)]
pub struct LiveShare {
    total: Arc<AtomicU64>,
    bytes: AtomicU64,
}

impl LiveShare {
    /// Records the size of a newer result for this subscription.
    pub fn set(&self, size: usize) {
        let old = self.bytes.swap(size as u64, Ordering::AcqRel);
        for total in self.totals() {
            if size as u64 >= old {
                total.fetch_add(size as u64 - old, Ordering::AcqRel);
            } else {
                sub_saturating(total, old - size as u64);
            }
        }
    }

    /// The size currently recorded for this subscription.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Acquire)
    }

    fn totals(&self) -> [&AtomicU64; 2] {
        [self.total.as_ref(), &SERVER_LIVE_BYTES]
    }
}

impl Drop for LiveShare {
    fn drop(&mut self) {
        let bytes = self.bytes.load(Ordering::Acquire);
        for total in self.totals() {
            sub_saturating(total, bytes);
        }
    }
}

/// The budget a share was refused against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveBudget {
    /// The connection's own `MAX_OUT_BYTES`.
    Connection,
    /// The server's `MAX_SERVER_LIVE_BYTES`, carrying the total in bytes the
    /// server's live results would have reached.
    Server(u64),
}

fn sub_saturating(counter: &AtomicU64, amount: u64) {
    let _ = counter.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
        Some(current.saturating_sub(amount))
    });
}

const BYTE_CEILING_LOG: &str = "outbound byte ceiling exceeded; dropping slow connection";
const FRAME_CAP_LOG: &str = "outbound frame cap exceeded; dropping slow connection";
const BYTE_CEILING_MESSAGE: &str =
    "outbound backlog exceeded 16 MB of queued payload; subscribe to less data or read faster";
const FRAME_CAP_MESSAGE: &str =
    "outbound backlog exceeded 1024 unsent frames; read faster or subscribe to less data";

impl Outbound {
    /// Enqueue one outbound frame. Returns false when the connection must be
    /// torn down: the receiver is gone, the frame-count cap or the byte
    /// ceiling is exceeded (slow/hopelessly-behind reader).
    pub fn send(&self, msg: ServerMessage) -> bool {
        let Some(text) = serialize(&msg) else {
            return true;
        };
        self.send_text(text)
    }

    /// [`send`](Self::send) for a frame that is already wire text.
    pub fn send_text(&self, text: String) -> bool {
        let size = text.len();
        self.push(OutboundFrame::Ready(text), size)
    }

    /// Adds a subscription's result of `size` bytes to this connection's live
    /// total and to the server's, or says which budget that would pass: the
    /// connection's `MAX_OUT_BYTES` is checked first, then
    /// `MAX_SERVER_LIVE_BYTES`, and a share refused by the second leaves the
    /// first as it was.
    /// `replaced` is the size of the share this one will replace (a
    /// resubscribe under the same query id), which stays counted until that
    /// share is dropped but does not count against either check.
    pub fn try_live_share(&self, size: usize, replaced: u64) -> Result<LiveShare, LiveBudget> {
        let bytes = size as u64;
        self.live_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                let total = live.saturating_sub(replaced) + bytes;
                (total <= MAX_OUT_BYTES as u64).then_some(live + bytes)
            })
            .map_err(|_| LiveBudget::Connection)?;
        if let Err(total) = take_server_live(bytes, replaced) {
            sub_saturating(&self.live_bytes, bytes);
            return Err(LiveBudget::Server(total));
        }
        Ok(self.share(bytes))
    }

    /// Adds a share without checking either budget.
    pub fn live_share(&self, size: usize) -> LiveShare {
        self.live_bytes.fetch_add(size as u64, Ordering::AcqRel);
        SERVER_LIVE_BYTES.fetch_add(size as u64, Ordering::AcqRel);
        self.share(size as u64)
    }

    fn share(&self, bytes: u64) -> LiveShare {
        LiveShare {
            total: self.live_bytes.clone(),
            bytes: AtomicU64::new(bytes),
        }
    }

    /// The connection's current live-result total, in bytes.
    pub fn live_bytes(&self) -> u64 {
        self.live_bytes.load(Ordering::Acquire)
    }

    /// Enqueue `msg` as `slot`'s pending push. When an earlier push for the
    /// same subscription is still waiting in the queue, the new result takes
    /// its place instead of queuing behind it (see [`OutboundSlot`]). Returns
    /// false under the same conditions as [`send`](Self::send).
    pub fn send_coalesced(&self, slot: &Arc<OutboundSlot>, msg: ServerMessage) -> bool {
        let Some(text) = serialize(&msg) else {
            return true;
        };
        self.send_coalesced_text(slot, text)
    }

    /// [`send_coalesced`](Self::send_coalesced) for a frame that is already
    /// wire text.
    pub fn send_coalesced_text(&self, slot: &Arc<OutboundSlot>, text: String) -> bool {
        let size = text.len();
        // Held across the enqueue: a concurrent push for the same
        // subscription must not "replace" a result whose frame never made it
        // into the queue.
        let mut pending = slot.lock();
        if !pending.is_empty() {
            if !self.reserve(pending.len(), size) {
                return self.over_limit(BYTE_CEILING_LOG, BYTE_CEILING_MESSAGE);
            }
            *pending = text;
            return true;
        }
        if !self.reserve(0, size) {
            return self.over_limit(BYTE_CEILING_LOG, BYTE_CEILING_MESSAGE);
        }
        *pending = text;
        match self.tx.try_send(OutboundFrame::Slot(slot.clone())) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                *pending = String::new();
                self.unreserve(size);
                self.over_limit(FRAME_CAP_LOG, FRAME_CAP_MESSAGE)
            }
            Err(TrySendError::Closed(_)) => {
                *pending = String::new();
                self.unreserve(size);
                false
            }
        }
    }

    /// Queue `msg` as the connection's last frame: whatever is already
    /// queued — replies to frames the client sent before the one that ended
    /// the connection — is sent first, then `msg`, then the socket closes
    /// with `code`. Writing the error straight to the socket skipped that
    /// queue, so a client that sent valid frames and then a bad one lost the
    /// replies to the valid ones and could not tell whether they had applied
    /// (adversarial round 1 IMP-005). Returns false like [`send`](Self::send)
    /// when the terminal frame could not be queued and the connection is torn
    /// down without it.
    pub fn terminate(&self, msg: ServerMessage, code: u16) -> bool {
        match serialize(&msg) {
            Some(text) => {
                let size = text.len();
                self.push(OutboundFrame::Terminal { text, code }, size)
            }
            None => true,
        }
    }

    fn push(&self, frame: OutboundFrame, size: usize) -> bool {
        if !self.reserve(0, size) {
            return self.over_limit(BYTE_CEILING_LOG, BYTE_CEILING_MESSAGE);
        }
        match self.tx.try_send(frame) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                self.unreserve(size);
                self.over_limit(FRAME_CAP_LOG, FRAME_CAP_MESSAGE)
            }
            Err(TrySendError::Closed(_)) => {
                self.unreserve(size);
                false
            }
        }
    }

    /// Applies a change to the queued-byte count, refusing one that would
    /// cross `MAX_OUT_BYTES`. The check and the update are one atomic step,
    /// so concurrent senders cannot each pass a check the other invalidates.
    fn reserve(&self, freed: usize, added: usize) -> bool {
        self.queued_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                let kept = queued.saturating_sub(freed as u64);
                let total = kept + added as u64;
                (total <= MAX_OUT_BYTES as u64).then_some(total)
            })
            .is_ok()
    }

    fn unreserve(&self, size: usize) {
        self.queued_bytes.fetch_sub(size as u64, Ordering::Relaxed);
    }

    /// Marks the connection for teardown.
    fn over_limit(&self, reason: &str, message: &str) -> bool {
        tracing::warn!("{reason}");
        self.close_with_reason(RtDbError::payload_too_large(message));
        false
    }

    /// Marks the connection for teardown and records the error frame and
    /// close code its writer loop sends first. The writer is woken so it
    /// gets there even when the queue is empty (RT-074).
    fn close_with_reason(&self, error: RtDbError) {
        let (frame, code) = session_failure(error);
        if let Some(text) = serialize(&frame) {
            let _ = self.terminal.set((text, code));
        }
        self.close.store(true, Ordering::Relaxed);
        self.wake_writer();
    }

    /// Enqueues a frame the writer never sends: it only ends the writer's
    /// wait, and the writer checks `close` before it sends anything. The
    /// frame spends no byte budget, because the ceiling may be what caused
    /// the close. A full queue needs no wake: it holds frames the writer
    /// will drain.
    fn wake_writer(&self) {
        if let Some(pong) = serialize(&ServerMessage::Pong) {
            let _ = self.tx.try_send(OutboundFrame::Ready(pong));
        }
    }

    /// Test aid (unit and integration tests): bounded at a small capacity
    /// with the receiver held open by a task that drains and discards, so
    /// registry tests get a handle whose sends succeed until the caps.
    pub fn for_test() -> Arc<Self> {
        let (this, rx) = Self::channel(64);
        drop(rx);
        this
    }

    /// Test aid: a real bounded pair the test holds the receiver of.
    pub fn channel(cap: usize) -> (Arc<Self>, mpsc::Receiver<OutboundFrame>) {
        let (tx, rx) = mpsc::channel::<OutboundFrame>(cap);
        (
            Arc::new(Self {
                tx,
                close: Arc::new(AtomicBool::new(false)),
                terminal: OnceLock::new(),
                queued_bytes: Arc::new(AtomicU64::new(0)),
                live_bytes: Arc::new(AtomicU64::new(0)),
            }),
            rx,
        )
    }
}

/// Wire text of the `queryUpdate` that carries `result` for `query_id`, or
/// `None` (already logged) when the result cannot be serialized.
pub(crate) fn query_update_text(
    query_id: &str,
    result: &crate::query::QueryResult,
) -> Option<String> {
    match serde_json::to_value(result) {
        Ok(result) => serialize(&ServerMessage::QueryUpdate {
            query_id: query_id.to_string(),
            result,
        }),
        Err(err) => {
            tracing::warn!(error = %err, "failed to serialize query result");
            None
        }
    }
}

/// Wire text for `msg`, or `None` (already logged) when it cannot be
/// serialized. `ServerMessage` has only serializable leaves, so the failure
/// branch is theoretical.
pub(crate) fn serialize(msg: &ServerMessage) -> Option<String> {
    match serde_json::to_string(msg) {
        Ok(text) => Some(text),
        Err(err) => {
            tracing::error!(error = %err, "failed to serialize server message; skipping send");
            None
        }
    }
}

/// Test-side convenience over `Receiver<OutboundFrame>`: reads the typed
/// message the way the old unbounded-channel tests did. Production code has
/// no receiver access — only the connection loop owns it.
pub trait FrameRecvExt {
    fn try_recv_msg(&mut self) -> Result<ServerMessage, mpsc::error::TryRecvError>;
}

impl FrameRecvExt for mpsc::Receiver<OutboundFrame> {
    fn try_recv_msg(&mut self) -> Result<ServerMessage, mpsc::error::TryRecvError> {
        self.try_recv().and_then(|frame| match frame.into_msg() {
            Ok(msg) => Ok(msg),
            // Unreachable for a frame this module enqueued (it was serialized
            // from a `ServerMessage`); a test then fails at its expectation
            // instead of waiting on a message that will never come.
            Err(_) => Err(mpsc::error::TryRecvError::Disconnected),
        })
    }
}
/// WS close code for an auth failure (bad/missing token, forbidden for this
/// database): distinct from `CLOSE_PROTOCOL_VIOLATION` so clients know not
/// to blind-retry with the same credentials. Both are in the 4000-4999
/// private-use range.
const CLOSE_AUTH_FAILED: u16 = 4401;
/// WS close code for any other protocol violation (oversized/malformed
/// frame, rate limit exceeded, out-of-order message).
pub(crate) const CLOSE_PROTOCOL_VIOLATION: u16 = 4400;

/// WS close code for a graceful server shutdown (RT-038): the standard
/// `1001 Going Away`, so clients distinguish a deliberate restart from an
/// abnormal drop and reconnect through their normal backoff.
pub(crate) const CLOSE_SHUTDOWN: u16 = 1001;

/// The realtime sync endpoint, speaking `protocol.rs` messages as JSON text
/// frames (see module-level docs in `protocol.rs` for the wire vocabulary).
pub fn ws_routes() -> Router<Arc<AppState>> {
    Router::new().route("/sync", get(ws_upgrade))
}

/// Arms the byte allowance of an authenticated stream. No client inside the
/// frame-size and frame-rate limits can use it up.
pub(crate) fn arm_stream_meter(meter: &ByteMeter) {
    meter.arm_bucket(
        RATE_LIMIT_MAX as usize * MAX_PROTOCOL_FRAME_BYTES,
        RATE_LIMIT_WINDOW,
    );
}

async fn ws_upgrade(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    // Absent when the router is not served by `serve::serve`.
    meter: Option<Extension<ByteMeter>>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    // A plain GET (no upgrade headers) answers the JSON envelope like every
    // other rejection, not axum's plain-text 400. Same message as
    // `/admin/stream`, which rejects the same handshake after its auth gate.
    let Ok(ws) = ws else {
        return RtDbError::bad_request("expected websocket upgrade request").into_response();
    };
    // SEC-105: CORS does not apply to a WS handshake, so a cookie-authenticated
    // upgrade from a disallowed (e.g. cross-origin-XSS) sibling host would
    // otherwise be admitted. Browsers always send `Origin`; a present value
    // must match the live allowlist or `public_url`. Absent `Origin` is a
    // non-browser client and the post-upgrade Auth frame still authenticates.
    if !crate::origin_allowed(&headers, &state.runtime.hot, &state.config.public_url) {
        return RtDbError::forbidden("websocket origin not allowed").into_response();
    }
    // Enforced at the protocol layer (not just the app-level length checks
    // below) so an unauthenticated `/sync` connection can't run axum's
    // default 64 MiB max message size as a memory-DoS vector. The limit sits
    // at `MAX_PROTOCOL_FRAME_BYTES`, above the application's 64 KB cap, so an
    // oversized frame reaches the handler whole and is refused with the
    // documented error frame and close code instead of a bare disconnect.
    ws.max_message_size(MAX_PROTOCOL_FRAME_BYTES)
        .max_frame_size(MAX_PROTOCOL_FRAME_BYTES)
        // `headers` are forwarded so SEC-001 phase 2 can authenticate a
        // tokenless Auth message from the `rtdb_session` cookie.
        .on_upgrade(move |socket| {
            let meter = meter.map(|Extension(meter)| meter).unwrap_or_default();
            handle_socket(socket, state, headers, meter)
        })
}

/// Tracks a sliding 10s count of inbound frames per connection: more than 200
/// within ANY 10s span closes the connection. On `/sync` it counts text
/// messages (`handle_text_frame`) and PING and PONG frames, before
/// authentication too; `/admin/stream` counts what it reads. Sliding, not tumbling: a fixed window that resets on
/// a boundary admitted ~400 messages in under a second when a client burst
/// on both sides of it (RT-042), twice the rate the README promises.
pub(crate) struct ConnRateLimiter {
    /// Arrival time of each counted message still inside the window, oldest
    /// first. Bounded by `RATE_LIMIT_MAX`: a message that finds the window
    /// full is refused without being recorded.
    arrivals: VecDeque<Instant>,
}

impl ConnRateLimiter {
    pub(crate) fn new() -> Self {
        Self {
            arrivals: VecDeque::new(),
        }
    }

    /// Records one message received at `now` and returns whether it pushed
    /// the connection over the limit.
    pub(crate) fn hit(&mut self, now: Instant) -> bool {
        while self
            .arrivals
            .front()
            .is_some_and(|seen| now.duration_since(*seen) >= RATE_LIMIT_WINDOW)
        {
            self.arrivals.pop_front();
        }
        if self.arrivals.len() >= RATE_LIMIT_MAX as usize {
            return true;
        }
        self.arrivals.push_back(now);
        false
    }
}

/// The answer to a connection that passed [`ConnRateLimiter`]'s window.
fn rate_limit_exceeded() -> RtDbError {
    RtDbError::bad_request("rate limit exceeded")
}

/// The principal a session-backed connection must now run as, when its session
/// row was re-pointed to another user since the principal was read (an
/// anonymous-to-real merge). `None` keeps the current one: revocation, expiry
/// and lookup failures are left to [`authorize_op`].
async fn follow_session(pool: &sqlx::PgPool, principal: &Principal) -> Option<Principal> {
    let Principal::User {
        user_id,
        session_hash: Some(hash),
        ..
    } = principal
    else {
        return None;
    };
    match lookup_session(pool, hash).await {
        Ok(Some(fresh)) if matches!(&fresh, Principal::User { user_id: now, .. } if now != user_id) => {
            Some(fresh)
        }
        Ok(_) => None,
        Err(error) => {
            tracing::warn!(%error, "session re-read failed; keeping the connection's principal");
            None
        }
    }
}

/// Moves what the connection registered under its old identity, live
/// subscriptions and presence sessions, to `principal`.
async fn rebind_connection(state: &AppState, db: &str, conn_id: ConnId, principal: &Principal) {
    // A principal the database does not admit keeps its row-gated context; the
    // fan-out re-authorization then ends its subscriptions.
    let ctx = match authorize_op(&state.pool, principal, db).await {
        Ok((ctx, _)) => ctx,
        Err(_) => principal.row_ctx(),
    };
    state
        .realtime
        .subs
        .rebind_principal(&state.pool, db, conn_id, principal, ctx)
        .await;
    state
        .realtime
        .presence
        .rebind_user(db, conn_id, authed_user(principal))
        .await;
}

/// Drives one WebSocket connection end to end: auth handshake, then a single
/// `tokio::select!` loop serializing inbound frames, outbound channel
/// messages, and liveness pings through one socket handle (no read/write
/// split). The resolved `principal` is kept in scope for the whole loop (not
/// just the handshake) so every `Subscribe`/`Mutate` can re-check
/// authorization — see `handle_text_frame`. Whatever the exit path,
/// `subs.remove_conn` runs once auth has registered the connection (see the
/// `let ... else { return }` above the loop: before that point nothing has
/// been registered yet).
async fn handle_socket(
    mut socket: WebSocket,
    state: Arc<AppState>,
    headers: HeaderMap,
    meter: ByteMeter,
) {
    meter.arm_total(PRE_AUTH_BYTE_ALLOWANCE);
    let conn_id = next_conn_id();
    let (out_tx, mut out_rx) = mpsc::channel::<OutboundFrame>(MAX_OUT_QUEUE);
    let outbound = Arc::new(Outbound {
        tx: out_tx,
        close: Arc::new(AtomicBool::new(false)),
        terminal: OnceLock::new(),
        queued_bytes: Arc::new(AtomicU64::new(0)),
        live_bytes: Arc::new(AtomicU64::new(0)),
    });

    let mut rate_limiter = ConnRateLimiter::new();
    let Some((mut principal, db, protocol_version)) =
        authenticate(&mut socket, &state, &headers, &mut rate_limiter, &meter).await
    else {
        return;
    };
    arm_stream_meter(&meter);
    state.runtime.metrics.ws_connect();

    // RT-008: register the connection with the liveness registry so the
    // periodic sweep (`ws_liveness::run_sweep_task`) can tear down a connection whose
    // credentials were revoked since the handshake (the Session deliberately
    // carries no credential, so the manager cannot re-validate on its own).
    {
        let pool = state.pool.clone();
        let principal = principal.clone();
        let db = db.clone();
        let outbound = outbound.clone();
        crate::ws_liveness::register(
            conn_id,
            db.clone(),
            Arc::new(move || {
                let pool = pool.clone();
                let principal = principal.clone();
                let db = db.clone();
                // Closing wakes the writer loop even if it is parked on an
                // empty queue — it checks the close flag before sending, so
                // frames already queued never reach the revoked client.
                let kick = outbound.clone();
                Box::pin(async move {
                    let followed = follow_session(&pool, &principal).await;
                    let current = followed.as_ref().unwrap_or(&principal);
                    match authorize_op(&pool, current, &db).await {
                        Ok(_) => true,
                        Err(error) => {
                            tracing::debug!(conn = conn_id, error = %error, "liveness check failed; closing");
                            kick.close_with_reason(error);
                            false
                        }
                    }
                })
            }),
        );
    }

    let feeds = ws_feed::new_registry();
    let mut last_activity = Instant::now();
    // Set while a liveness ping of ours is unanswered. Only that pong counts as
    // activity among control frames, so unsolicited ones cannot keep a
    // connection alive.
    let mut awaiting_pong = false;
    let mut ping_timer = interval(PING_INTERVAL);
    ping_timer.tick().await; // interval's first tick fires immediately; skip it
    // Set once a terminal frame is queued: the loop then only drains the
    // queue, because a reply to any further inbound frame could only land
    // behind the terminal frame, where it would never be sent.
    let mut closing = false;

    loop {
        tokio::select! {
                 incoming = socket.recv(), if !closing => {
                     let msg = match incoming {
                         Some(Ok(msg)) => msg,
                         Some(Err(_)) if meter.tripped() => {
                             refuse_unread(&mut socket, true, rate_limit_exceeded()).await;
                             break;
                         }
                         // Larger than the protocol layer will hand over (RT-030).
                         Some(Err(err)) if is_oversize(&err) => {
                             refuse_unread(&mut socket, true, frame_too_large()).await;
                             break;
                         }
                         // The payload was read whole, so the queue can still
                         // deliver the replies already owed before the error.
                         Some(Err(err)) if is_invalid_utf8(&err) => {
                             terminate(
                                 &outbound,
                                 RtDbError::bad_request("invalid UTF-8 in text frame"),
                             );
                             closing = true;
                             continue;
                         }
                         _ => break,
                     };
                     match &msg {
                         Message::Ping(_) => {}
                         Message::Pong(_) if !std::mem::take(&mut awaiting_pong) => {}
                         _ => last_activity = Instant::now(),
                     }
                     match msg {
                         Message::Close(_) => {
                             flush_close_reply(&mut socket).await;
                             break;
                         }
                         Message::Ping(_) | Message::Pong(_) => {
                             if rate_limiter.hit(Instant::now()) {
                                 terminate(&outbound, rate_limit_exceeded());
                                 closing = true;
                             }
                         }
                         Message::Binary(_) => {
                             terminate(
                                 &outbound,
                                 RtDbError::bad_request("binary frames are not supported"),
                             );
                             closing = true;
                         }
                         Message::Text(text) => {
                             let fctx = FrameCtx {
                                 state: &state,
                                 principal: &principal,
                                 db: &db,
                                 conn_id,
                                 protocol_version,
                                 out_tx: &outbound,
                                 feeds: &feeds,
                             };
                             let mut promoted = None;
                             if handle_text_frame(&fctx, &mut rate_limiter, &text, &mut promoted)
                                 .await
                             {
                                 closing = true;
                             }
                             if let Some(fresh) = promoted {
                                 principal = fresh;
                             }
                         }
                     }
                 }
                 Some(frame) = out_rx.recv() => {
                     // Enqueue-time caps tripped while this frame sat queued (or a
                     // direct enqueue failed): tear down without sending more.
                     if outbound.close.load(Ordering::Relaxed) {
                         if let Some((text, code)) = outbound.terminal.get() {
                             send_final(&mut socket, text.clone(), *code).await;
                             drain_after_close(&mut socket).await;
                         }
                         break;
                     }
                     let close_code = frame.close_code();
                     let text = frame.into_text();
                     outbound.queued_bytes.fetch_sub(text.len() as u64, Ordering::Relaxed);
                     let sent = tokio::time::timeout(
                         SEND_TIMEOUT,
                         socket.send(Message::Text(text.into())),
                     )
                     .await;
                     if !matches!(sent, Ok(Ok(()))) {
                         break;
                     }
                     // The terminal frame is the last thing the client is owed.
                     if let Some(code) = close_code {
                         let _ = socket
                             .send(Message::Close(Some(CloseFrame {
                                 code,
                                 reason: Utf8Bytes::from_static(""),
                             })))
                             .await;
                        drain_after_close(&mut socket).await;
                         break;
                     }
                 }
                 _ = ping_timer.tick(), if !closing => {
                     if last_activity.elapsed() > LIVENESS_TIMEOUT {
                         break;
                     }
                     // RT-008: credential liveness sweep. A token revoked (or a
                     // session expired) after the handshake must not keep
                     // receiving subscription/presence fan-out on this open
                     // connection until it happens to send something: re-check
                     // authorization once per ping cycle and close with the auth
        // close code — `remove_conn` below evicts the connection's
                     // subscriptions and presence sessions, so watchers stop
                     // seeing it and it stops seeing them.
                     if let Some(fresh) = follow_session(&state.pool, &principal).await {
                         rebind_connection(&state, &db, conn_id, &fresh).await;
                         principal = fresh;
                     }
                     match authorize_op(&state.pool, &principal, &db).await {
                         Err(error) => {
                             terminate(&outbound, error);
                             closing = true;
                         }
                         Ok(_) if socket.send(Message::Ping(Bytes::new())).await.is_err() => break,
                         Ok(_) => awaiting_pong = true,
                     }
                 }
                 // RT-038: graceful shutdown. The socket answers `1001 Going
                 // Away` and the loop falls through to the same teardown as any
                 // other exit (feed shutdown, liveness unregister, subscription
                 // and presence eviction), so clients see a deliberate close
                 // and reconnect through their normal backoff instead of an
                 // abnormal `1006` when the drain bound aborts the socket.
                 () = state.ws_shutdown.cancelled() => {
                     let _ = socket
                         .send(Message::Close(Some(CloseFrame {
                             code: CLOSE_SHUTDOWN,
                             reason: Utf8Bytes::from_static("server shutting down"),
                         })))
                         .await;
                     drain_after_close(&mut socket).await;
                     break;
                 }
             }
    }

    ws_feed::shutdown(&feeds).await;
    crate::ws_liveness::unregister(conn_id);
    state.realtime.subs.remove_conn(&db, conn_id).await;
    state.realtime.presence.remove_conn(&db, conn_id).await;
    state.runtime.metrics.ws_disconnect();
}

/// Waits up to `AUTH_TIMEOUT` (in total, across any leading `Ping`/`Pong`
/// frames — a client that opens with a keepalive isn't penalized, though each
/// one counts against `rate_limiter`) for the
/// first data frame and requires it to be a valid `Auth` message; any other
/// outcome (timeout, wrong message, bad frame) sends `AuthErr` and closes.
/// Returns the resolved principal, the authorized database name, and the
/// client's negotiated `protocolVersion` (`None` when the `Auth` frame
/// omitted it — v1 semantics). Whether the
/// principal is a server-wide dashboard admin is computed here ONLY to decide
/// whether the initial per-db `authorize` runs at the handshake; it is NOT
/// returned — `handle_text_frame` re-runs `is_admin` on each Subscribe/Mutate
/// so an admin removed from `rtdb_auth.admins` mid-connection loses the bypass
/// on the next op (SEC-004).
async fn authenticate(
    socket: &mut WebSocket,
    state: &Arc<AppState>,
    headers: &HeaderMap,
    rate_limiter: &mut ConnRateLimiter,
    meter: &ByteMeter,
) -> Option<(Principal, String, Option<u32>)> {
    let deadline = Instant::now() + AUTH_TIMEOUT;
    let text = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        tokio::select! {
            res = tokio::time::timeout(remaining, socket.recv()) => match res {
                Ok(Some(Ok(Message::Text(text)))) => break text,
                Ok(Some(Ok(Message::Close(_)))) => {
                    flush_close_reply(socket).await;
                    return None;
                }
                Ok(None) => return None,
                Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {
                    if rate_limiter.hit(Instant::now()) {
                        reject_handshake(socket, rate_limit_exceeded()).await;
                        return None;
                    }
                    continue;
                }
                Ok(Some(Ok(Message::Binary(_)))) => {
                    reject_handshake(
                        socket,
                        RtDbError::bad_request("binary frames are not supported"),
                    )
                    .await;
                    return None;
                }
                Ok(Some(Err(_))) if meter.tripped() => {
                    refuse_unread(socket, false, rate_limit_exceeded()).await;
                    return None;
                }
                Ok(Some(Err(err))) if is_oversize(&err) => {
                    refuse_unread(socket, false, frame_too_large()).await;
                    return None;
                }
                // The client may hold a valid token that arrived late, so this
                // must not read as a rejected credential (RT-664).
                Err(_) => {
                    reject_handshake(socket, RtDbError::bad_request("authentication timed out"))
                        .await;
                    return None;
                }
                _ => {
                    // The socket errored before a first data frame was received.
                    reject_handshake(socket, RtDbError::unauthorized("authentication required"))
                        .await;
                    return None;
                }
            },
            // RT-038: a socket parked in the auth handshake also answers the
            // shutdown with `1001 Going Away` instead of holding the drain
            // until the handshake timeout or the drain-bound abort.
            () = state.ws_shutdown.cancelled() => {
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: CLOSE_SHUTDOWN,
                        reason: Utf8Bytes::from_static("server shutting down"),
                    })))
                    .await;
                drain_after_close(socket).await;
                return None;
            }
        }
    };

    if text.len() > MAX_FRAME_BYTES {
        reject_handshake(socket, RtDbError::bad_request("frame too large")).await;
        return None;
    }

    let (token, db, protocol_version) = match serde_json::from_str::<ClientMessage>(&text) {
        Ok(ClientMessage::Auth {
            token,
            db,
            protocol_version,
        }) => (token, db, protocol_version),
        _ => {
            reject_handshake(
                socket,
                RtDbError::unauthorized("first message must be auth"),
            )
            .await;
            return None;
        }
    };

    // ARC-013: reject a client that requests a protocol version newer than
    // this build speaks. Absent ⇒ version 1 (backward compatible).
    if let Some(requested) = protocol_version
        && requested > crate::protocol::PROTOCOL_VERSION
    {
        reject_handshake(
            socket,
            RtDbError::unsupported_protocol(format!(
                "requested protocol version {requested} is newer than this server's {}",
                crate::protocol::PROTOCOL_VERSION
            )),
        )
        .await;
        return None;
    }

    // SEC-001 phase 2: a tokenless Auth authenticates from the HttpOnly
    // `rtdb_session` cookie the browser sent on the WS upgrade; an explicit
    // token (CLI/SDK/machine) resolves as before. Either credential runs
    // through the same `resolve_bearer` path.
    let credential: &str = match token.as_deref() {
        Some(t) => t,
        None => match crate::auth::cookie::session_cookie(headers) {
            Some(c) => c,
            None => {
                reject_handshake(socket, RtDbError::unauthorized("authentication required")).await;
                return None;
            }
        },
    };
    let principal = match resolve_bearer(&state.pool, credential).await {
        Ok(principal) => principal,
        Err(err) => {
            reject_handshake(socket, err).await;
            return None;
        }
    };
    // Admin OAuth sessions are authorized for every database (dashboard live
    // tables). `is_admin` is consulted here ONLY to gate the handshake's
    // per-db `authorize`; it is re-computed on each later Subscribe/Mutate
    // (SEC-004) so revoking admin takes effect on open connections. Machine
    // principals are never admin.
    let admin = is_admin(&state.pool, &principal).await;
    if !admin && let Err(err) = authorize(&state.pool, &principal, &db).await {
        reject_handshake(socket, err).await;
        return None;
    }

    let user = authed_user(&principal);
    // Echo the server's version back only when the client signaled it
    // understands the field (sent one, even `1`) — see `ServerMessage::AuthOk`.
    let reported_version = protocol_version.map(|_| crate::protocol::PROTOCOL_VERSION);
    if send_message(
        socket,
        &ServerMessage::AuthOk {
            user,
            protocol_version: reported_version,
        },
    )
    .await
    .is_err()
    {
        return None;
    }

    Some((principal, db, protocol_version))
}

/// Shared, borrow-only context for the per-frame `handle_*` handlers that
/// [`handle_text_frame`] dispatches to (QA-107). Bundles the per-connection
/// reads every interactive frame shares — the app state, the authenticated
/// principal, the database name, the connection id, and the outbound channel
/// — so each handler signature stays flat. The socket never reaches a
/// handler: they reply over the outbound channel and end the connection by
/// queueing a terminal frame on it, so nothing they send can overtake the
/// replies already queued. The conn-level rate limiter is a flood valve
/// checked once per frame in `handle_text_frame`'s preamble. Mirrors
/// the `StepCtx`/`SearchCtx` pattern (QA-105) and the `CommitterCtx`
/// precedent (ARC-002); handlers take `&FrameCtx` and copy out the shared
/// reference fields at the top of the body.
struct FrameCtx<'a> {
    state: &'a Arc<AppState>,
    principal: &'a Principal,
    db: &'a str,
    conn_id: ConnId,
    /// The `protocolVersion` the client declared on its `Auth` frame
    /// (`None` = omitted, v1 semantics). Currently consumed only by the
    /// presence layer, which emits `PresenceDelta` to connections that
    /// negotiated at least `PRESENCE_DELTA_MIN_VERSION` and full snapshots
    /// to everything else (ARC-013 gate, protocol.rs).
    protocol_version: Option<u32>,
    out_tx: &'a Arc<Outbound>,
    feeds: &'a Feeds,
}

/// Validates and dispatches one post-auth text frame. Returns whether the
/// connection has been terminated — a terminal frame is queued and no
/// further frame from this client is handled (frame too large,
/// connection-level rate limit exceeded, a frame that did not decode and names
/// no operation it can be refused on (see [`attributable_frame`]), or an
/// out-of-order `Auth`); every other message is handled and the connection
/// stays open.
///
/// The frame-size and per-connection rate-limit checks live here in the
/// preamble (no handler needs them); the per-arm work is delegated to one
/// `handle_*` per frame variant (the pattern `committer.rs` uses for its
/// committer-request arms), keeping the dispatcher a thin match. The
/// SEC-004 "re-run `authorize` (and `is_admin`) on every Subscribe and
/// Mutate" invariant is made structural: those arms — and `Presence`, which
/// carries the same admin-bypass re-justification — all funnel through
/// [`authorize_op`] (the single authorization seam) rather than each
/// copy-pasting the `is_admin → session_still_valid | authorize` block. The
/// schedule and workflow families never carried the admin bypass and keep
/// their `authorize`-only gate, followed by the RPM limiter
/// ([`authorize_rated`], ARC-303). `is_admin` fails safe (false on DB
/// error), so a transient Postgres outage withholds the bypass, never widens
/// it.
async fn handle_text_frame(
    fctx: &FrameCtx<'_>,
    rate_limiter: &mut ConnRateLimiter,
    text: &str,
    promoted: &mut Option<Principal>,
) -> bool {
    if text.len() > MAX_FRAME_BYTES {
        terminate(fctx.out_tx, RtDbError::bad_request("frame too large"));
        return true;
    }

    if rate_limiter.hit(Instant::now()) {
        terminate(fctx.out_tx, rate_limit_exceeded());
        return true;
    }

    let client_msg: ClientMessage =
        match serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_str(text)) {
            Ok(msg) => msg,
            Err(err) => {
                // A frame that still names what it was for is refused on that
                // id alone, so every other subscription survives.
                let host_bound = fctx.principal.row_ctx().host_capability.is_some();
                let target = attributable_frame(text)
                    .filter(|(kind, _)| !host_bound || matches!(*kind, "mutate" | "subscribe"));
                let kind = target.as_ref().map(|(kind, _)| *kind);
                let error = RtDbError::bad_request(decode_failure(text, kind, err));
                let Some((kind, id)) = target else {
                    terminate(fctx.out_tx, error);
                    return true;
                };
                refuse_attributable(fctx, kind, id, error).await;
                return false;
            }
        };

    // Every other frame authorizes, so it must run as whoever the session
    // belongs to now.
    if !matches!(
        client_msg,
        ClientMessage::Auth { .. }
            | ClientMessage::Ping
            | ClientMessage::Unsubscribe { .. }
            | ClientMessage::FeedAck { .. }
            | ClientMessage::FeedUnsubscribe { .. }
    ) {
        *promoted = follow_session(&fctx.state.pool, fctx.principal).await;
        if let Some(fresh) = promoted {
            rebind_connection(fctx.state, fctx.db, fctx.conn_id, fresh).await;
        }
    }
    let fctx = &FrameCtx {
        principal: promoted.as_ref().unwrap_or(fctx.principal),
        ..*fctx
    };

    if let Some(capability) = &fctx.principal.row_ctx().host_capability
        && !matches!(
            &client_msg,
            ClientMessage::Subscribe { .. }
                | ClientMessage::Mutate { .. }
                | ClientMessage::Unsubscribe { .. }
                | ClientMessage::Ping
        )
    {
        terminate(
            fctx.out_tx,
            crate::auth::host_policy::denied(
                capability,
                "this connection may only send subscribe, mutate, unsubscribe and ping frames",
            ),
        );
        return true;
    }
    match client_msg {
        ClientMessage::Auth { .. } => {
            terminate(
                fctx.out_tx,
                RtDbError::bad_request("unexpected message type"),
            );
            true
        }
        ClientMessage::Subscribe { query_id, query } => {
            handle_subscribe(fctx, query_id, query).await
        }
        ClientMessage::Unsubscribe { query_id } => {
            fctx.state
                .realtime
                .subs
                .remove(fctx.db, fctx.conn_id, &query_id)
                .await;
            false
        }
        ClientMessage::Mutate {
            mut_id,
            idempotency_key,
            txn,
        } => handle_mutate(fctx, mut_id, idempotency_key, txn).await,
        ClientMessage::Ping => {
            let _ = fctx.out_tx.send(ServerMessage::Pong);
            false
        }
        ClientMessage::FeedSubscribe {
            feed_id,
            since,
            feed_epoch,
            tables,
        } => handle_feed_subscribe(fctx, feed_id, since, feed_epoch, tables).await,
        ClientMessage::FeedAck { feed_id, seq } => {
            ws_feed::ack(fctx.feeds, &feed_id, seq).await;
            false
        }
        ClientMessage::FeedUnsubscribe { feed_id } => {
            ws_feed::unsubscribe(fctx.feeds, &feed_id).await;
            false
        }
        ClientMessage::Schedule {
            schedule_id,
            when,
            txn,
            external,
        } => handle_schedule(fctx, schedule_id, when, txn, external).await,
        ClientMessage::CancelSchedule { schedule_id, id } => {
            handle_manage_schedule(fctx, schedule_id, &id, scheduler::ManageOp::Cancel).await
        }
        ClientMessage::PauseSchedule { schedule_id, id } => {
            handle_manage_schedule(fctx, schedule_id, &id, scheduler::ManageOp::Pause).await
        }
        ClientMessage::ResumeSchedule { schedule_id, id } => {
            handle_manage_schedule(fctx, schedule_id, &id, scheduler::ManageOp::Resume).await
        }
        ClientMessage::ListSchedules { schedule_id } => {
            handle_list_schedules(fctx, schedule_id).await
        }
        ClientMessage::StartWorkflow { workflow_id, spec } => {
            handle_start_workflow(fctx, workflow_id, spec).await
        }
        ClientMessage::CancelWorkflow { workflow_id, id } => {
            handle_cancel_workflow(fctx, workflow_id, id).await
        }
        ClientMessage::SignalWorkflow {
            workflow_id,
            id,
            name,
            payload,
        } => handle_signal_workflow(fctx, workflow_id, id, name, payload).await,
        ClientMessage::ListWorkflows {
            workflow_id,
            status,
        } => handle_list_workflows(fctx, workflow_id, status).await,
        ClientMessage::Presence {
            room,
            state: presence_state,
        } => handle_presence(fctx, room, presence_state).await,
        ClientMessage::PresenceState {
            room,
            state: presence_state,
            ttl_ms,
        } => handle_presence_state(fctx, room, presence_state, ttl_ms).await,
        ClientMessage::LeavePresence { room } => {
            // RT-008: gate the leave like every other presence op (it mutates
            // room membership — an unauthorized leave could evict or probe
            // another connection's session); the ping-cycle liveness sweep
            // closes revoked connections regardless.
            if let Err(error) = authorize_op(&fctx.state.pool, fctx.principal, fctx.db).await {
                let room = fctx.state.realtime.presence.clip_room(&room);
                let _ = fctx.out_tx.send(ServerMessage::PresenceErr { room, error });
                return false;
            }
            if room_name_has_control_chars(&room) {
                let room = fctx.state.realtime.presence.clip_room(&room);
                let _ = fctx.out_tx.send(ServerMessage::PresenceErr {
                    room,
                    error: RtDbError::bad_request("invalid room name"),
                });
                return false;
            }
            fctx.state
                .realtime
                .presence
                .leave(fctx.db, fctx.conn_id, &room)
                .await;
            false
        }
    }
}

/// SEC-004 per-op authorization guard — the single authorization seam for
/// interactive WS frames. Re-justifies the admin bypass against the live
/// `rtdb_auth.admins` allowlist (`is_admin`, fails safe to "not admin" on DB
/// error) and, depending on the branch, either checks the admin session is
/// still live and unexpired (`session_still_valid` + the cached `expires_at`
/// comparison, SEC-201) or runs the per-db `authorize`.
/// Returns the per-row principal context to use for the op plus whether the
/// principal is currently a server-wide admin (the admin flag governs the
/// `max_affected_docs` guardrail in [`handle_mutate`]). Subscribe, Mutate,
/// and Presence all funnel through here so the "re-run `authorize` on every
/// Subscribe and Mutate" invariant is structural — there is one function to
/// audit, not three copy-pasted blocks. A principal removed from
/// `rtdb_auth.admins` mid-connection loses the bypass on the next op;
/// `is_admin` returns false on DB error so a transient Postgres outage
/// withholds the bypass rather than widening it.
async fn authorize_op(
    pool: &sqlx::PgPool,
    principal: &Principal,
    db: &str,
) -> Result<(PrincipalCtx, bool), RtDbError> {
    let admin = is_admin(pool, principal).await;
    if admin {
        session_still_valid(pool, principal).await?;
        // SEC-201: `session_still_valid` covers revocation only — expiry is the
        // one control that must not rely on the handshake, or a connection
        // opened while the session was live keeps `admin_bypass()` after the
        // session TTL passes. The HTTP admin path denies on expiry; this cached
        // `expires_at` comparison mirrors it per op.
        if let Principal::User { expires_at, .. } = principal
            && *expires_at < now_ms()
        {
            return Err(RtDbError::unauthorized("session expired"));
        }
        Ok((PrincipalCtx::admin_bypass(), true))
    } else {
        authorize(pool, principal, db).await?;
        // Token PATCH: the allowlist is live per op like revocation, so an
        // in-place scope update reaches open connections on their next op.
        Ok((
            crate::auth::principal_ctx_live(pool, principal).await?,
            false,
        ))
    }
}

/// RT-008: per-op authorize with the revoked-credential closure policy. An
/// UNAUTHORIZED verdict (revoked/expired token or session) means the client's
/// credentials died since the handshake — the connection is closed with the
/// auth close code (a terminal `authErr` frame) and the arm reports `Closed`
/// so the loop stops handling frames; a live fan-out session must not survive a
/// revocation for longer than the offending op. Other denials (`Forbidden`
/// for a db the token never had, etc.) answer in place without closing.
enum AuthzOutcome {
    Ok(Box<PrincipalCtx>, bool),
    Reply(RtDbError),
    Closed,
}

async fn authorize_or_close(fctx: &FrameCtx<'_>) -> AuthzOutcome {
    match authorize_op(&fctx.state.pool, fctx.principal, fctx.db).await {
        Ok((ctx, admin)) => AuthzOutcome::Ok(Box::new(ctx), admin),
        Err(error) if error.code == ErrorCode::Unauthorized => {
            terminate(fctx.out_tx, error);
            AuthzOutcome::Closed
        }
        Err(error) => AuthzOutcome::Reply(error),
    }
}

/// Per-op token/db RPM check (SEC-003). Returns `Ok(())` or the
/// `retry_after_secs` on denial. [`handle_subscribe`] gates on this after
/// [`authorize_op`], and the schedule and workflow families gate on it through
/// [`authorize_rated`] (ARC-303), the same per-op limiter the HTTP routes run.
/// Presence is the one interactive family that stays exempt.
async fn check_rate_limit(state: &AppState, principal: &Principal, db: &str) -> Result<(), u32> {
    if let RateDecision::Denied { retry_after_secs } = evaluate(state, principal, db, 1).await {
        Err(retry_after_secs)
    } else {
        Ok(())
    }
}

/// The [`handle_mutate`] gate: [`evaluate_mutate`] exempts a replayed
/// idempotency key from the per-token bucket (the committer dedups it to a
/// no-op, so re-charging it only punishes a recovering client for retrying);
/// the per-db aggregate still charges it. Same denial reply as
/// [`check_rate_limit`].
async fn check_rate_limit_mutate(
    state: &AppState,
    principal: &Principal,
    db: &str,
    idem_key: Option<&str>,
) -> Result<(), u32> {
    if let RateDecision::Denied { retry_after_secs } =
        evaluate_mutate(state, principal, db, idem_key, 1).await
    {
        Err(retry_after_secs)
    } else {
        Ok(())
    }
}

/// Answers a refused `Subscribe`. `subscribeErr` ends a queryId, so the
/// subscription it was meant to replace goes first.
async fn refuse_subscribe(fctx: &FrameCtx<'_>, query_id: String, error: RtDbError) {
    fctx.state
        .realtime
        .subs
        .remove(fctx.db, fctx.conn_id, &query_id)
        .await;
    let _ = fctx
        .out_tx
        .send(ServerMessage::SubscribeErr { query_id, error });
}

/// `Subscribe` arm: re-run [`authorize_op`] (SEC-004), check the RPM limiter,
/// then register the subscription via the committer. The initial-query
/// duration is timed end to end (channel enqueue → committer queue →
/// `execute_query` → send initial result → register); subsequent
/// push-on-change re-runs are `fan_out` work and not included.
async fn handle_subscribe(
    fctx: &FrameCtx<'_>,
    query_id: String,
    query: Box<crate::query::Query>,
) -> bool {
    let state = fctx.state;
    let principal = fctx.principal;
    let conn_id = fctx.conn_id;
    let out_tx = fctx.out_tx;

    // RT-008: UNAUTHORIZED here is a revoked/expired credential — close the
    // connection instead of leaving a fan-out session alive on it.
    let db = fctx.db;
    let (principal_ctx, _admin) = match authorize_or_close(fctx).await {
        AuthzOutcome::Ok(ctx, admin) => (*ctx, admin),
        AuthzOutcome::Reply(error) => {
            refuse_subscribe(fctx, query_id, error).await;
            return false;
        }
        AuthzOutcome::Closed => return true,
    };
    {
        state
            .realtime
            .subs
            .bind_principal(fctx.conn_id, principal)
            .await;
        if let Err(retry_after_secs) = check_rate_limit(state, principal, db).await {
            refuse_subscribe(fctx, query_id, RtDbError::rate_limited(retry_after_secs)).await;
            return false;
        }
        let t = Instant::now();
        let sub_result = state
            .realtime
            .committers
            .subscribe(
                db,
                conn_id,
                query_id.clone(),
                *query,
                out_tx.clone(),
                principal_ctx,
            )
            .await;
        let elapsed_us = t.elapsed().as_micros() as u64;
        match sub_result {
            Ok(()) => {
                state.runtime.metrics.record_subscribe_duration(elapsed_us);
                state.runtime.metrics.record_query();
            }
            Err(error) => refuse_subscribe(fctx, query_id, error).await,
        }
    }
    false
}

/// `FeedSubscribe` arm: authorize and rate-limit like `Subscribe`, then hand
/// the stream to [`ws_feed`].
async fn handle_feed_subscribe(
    fctx: &FrameCtx<'_>,
    feed_id: String,
    since: Option<i64>,
    feed_epoch: Option<String>,
    tables: Vec<String>,
) -> bool {
    let (state, principal, db) = (fctx.state, fctx.principal, fctx.db);
    let gate = match authorize_op(&state.pool, principal, db).await {
        Ok(_) => check_rate_limit(state, principal, db)
            .await
            .map_err(RtDbError::rate_limited),
        Err(error) => Err(error),
    };
    if let Err(error) = gate {
        ws_feed::unsubscribe(fctx.feeds, &feed_id).await;
        let _ = fctx.out_tx.send(ServerMessage::FeedErr { feed_id, error });
        return false;
    }
    let req = ws_feed::Subscribe {
        feed_id,
        since,
        feed_epoch,
        tables,
    };
    ws_feed::subscribe(fctx.feeds, state, principal, db, fctx.out_tx, req).await;
    false
}

/// `Mutate` arm: re-run [`authorize_op`] (SEC-004), reject read-only tokens,
/// check the RPM limiter, then enforce the admin `max_affected_docs`
/// guardrail before dispatching to the committer. The guardrail rejects an
/// over-budget mutation before it reaches the serialized committer turn —
/// the bound is worst-case affected documents, not raw step count (a
/// by-query step can touch many rows; SEC-104).
async fn handle_mutate(
    fctx: &FrameCtx<'_>,
    mut_id: String,
    idempotency_key: Option<String>,
    txn: crate::txn::Transaction,
) -> bool {
    let state = fctx.state;
    let principal = fctx.principal;
    let db = fctx.db;
    let out_tx = fctx.out_tx;
    let admission_epoch = match crate::db::admission_epoch(&state.pool).await {
        Ok(epoch) => Some(epoch),
        Err(error) => {
            let _ = out_tx.send(ServerMessage::MutateErr { mut_id, error });
            return false;
        }
    };

    // RT-008: UNAUTHORIZED here is a revoked/expired credential — close the
    // connection instead of leaving a fan-out session alive on it.
    let (principal_ctx, admin) = match authorize_or_close(fctx).await {
        AuthzOutcome::Ok(ctx, admin) => (*ctx, admin),
        AuthzOutcome::Reply(error) => {
            let _ = out_tx.send(ServerMessage::MutateErr { mut_id, error });
            return false;
        }
        AuthzOutcome::Closed => return true,
    };
    if true {
        {
            if principal.is_read_only() {
                let _ = out_tx.send(ServerMessage::MutateErr {
                    mut_id,
                    error: RtDbError::forbidden("read-only token cannot mutate"),
                });
                return false;
            }
            if let Some(key) = idempotency_key.as_deref()
                && let Err(error) = crate::txn::validate_idempotency_key(key)
            {
                let _ = out_tx.send(ServerMessage::MutateErr { mut_id, error });
                return false;
            }
            if let Err(retry_after_secs) =
                check_rate_limit_mutate(state, principal, db, idempotency_key.as_deref()).await
            {
                let _ = out_tx.send(ServerMessage::MutateErr {
                    mut_id,
                    error: RtDbError::rate_limited(retry_after_secs),
                });
                return false;
            }
            let cap = state.config.max_affected_docs;
            let worst = crate::txn::worst_case_affected(&txn);
            if admin && worst > cap {
                let _ = out_tx.send(ServerMessage::MutateErr {
                    mut_id,
                    error: RtDbError::bad_request(format!(
                        "mutation could affect up to {worst} document(s), exceeding the limit of {cap}"
                    )),
                });
                return false;
            }
            match state
                .realtime
                .committers
                .mutate_with_admission(db, idempotency_key, txn, principal_ctx, admission_epoch)
                .await
            {
                Ok(outcome) => {
                    state.runtime.metrics.record_mutation();
                    let _ = out_tx.send(ServerMessage::MutateOk {
                        mut_id,
                        results: outcome.results,
                    });
                }
                Err(error) => {
                    let _ = out_tx.send(ServerMessage::MutateErr { mut_id, error });
                }
            }
        }
    }
    false
}

/// Gate shared by the schedule and workflow families (ARC-303): the same
/// `authorize` the HTTP `authed` helper runs (the family never carried the
/// admin bypass), then the per-token/db RPM limiter every other interactive
/// arm and every HTTP route already apply. The guard chain that follows lives
/// in `scheduler`/`workflows`, shared with the HTTP handlers; this seam is
/// the only transport-specific part, so the two transports cannot drift.
async fn authorize_rated(
    state: &AppState,
    principal: &Principal,
    db: &str,
) -> Result<(), RtDbError> {
    authorize(&state.pool, principal, db).await?;
    check_rate_limit(state, principal, db)
        .await
        .map_err(RtDbError::rate_limited)
}

/// `Schedule` arm: [`authorize_rated`], then ARC-006's single enqueue path —
/// read-only rejection, the freeze gate, the FM-28 table-scope check,
/// scheduler warm-up, `resolve_when`, and the SEC-001 enqueuer capture all
/// live in `scheduler::enqueue`. The transport-specific reply shape
/// (`ScheduleOk`/`ScheduleErr`) stays here.
async fn handle_schedule(
    fctx: &FrameCtx<'_>,
    schedule_id: String,
    when: ScheduleWhen,
    txn: crate::txn::Transaction,
    external: Option<bool>,
) -> bool {
    let state = fctx.state;
    let principal = fctx.principal;
    let db = fctx.db;

    let reply = match authorize_rated(state, principal, db).await {
        Ok(()) => {
            match scheduler::enqueue(
                state,
                Some(principal),
                db,
                when,
                &txn,
                external.is_some_and(|e| e),
                scheduler::FreezePolicy::Enforce,
            )
            .await
            {
                Ok(id) => ServerMessage::ScheduleOk { schedule_id, id },
                Err(error) => ServerMessage::ScheduleErr { schedule_id, error },
            }
        }
        Err(error) => ServerMessage::ScheduleErr { schedule_id, error },
    };
    let _ = fctx.out_tx.send(reply);
    false
}

/// `ListSchedules` arm: [`authorize_rated`], then `list_schedules_scoped` (RT-061:
/// a table-scoped token sees only jobs targeting its tables).
async fn handle_list_schedules(fctx: &FrameCtx<'_>, schedule_id: String) -> bool {
    let state = fctx.state;

    let reply = match authorize_rated(state, fctx.principal, fctx.db).await {
        Ok(()) => match list_schedules_scoped(state, fctx.principal, fctx.db).await {
            Ok(schedules) => ServerMessage::ListSchedulesOk {
                schedule_id,
                schedules,
            },
            Err(error) => ServerMessage::ScheduleErr { schedule_id, error },
        },
        Err(error) => ServerMessage::ScheduleErr { schedule_id, error },
    };
    let _ = fctx.out_tx.send(reply);
    false
}

/// The three structurally-identical WS schedule arms (`CancelSchedule` /
/// `PauseSchedule` / `ResumeSchedule`): [`authorize_rated`], then
/// `scheduler::manage` (read-only rejection, SEC-002 creator check, cold-db
/// ensure, transition), then a `ScheduleAck`.
async fn handle_manage_schedule(
    fctx: &FrameCtx<'_>,
    schedule_id: String,
    id: &str,
    op: scheduler::ManageOp,
) -> bool {
    let state = fctx.state;

    let result = match authorize_rated(state, fctx.principal, fctx.db).await {
        Ok(()) => match authorize_job_scope(state, fctx.principal, fctx.db, id).await {
            Ok(()) => scheduler::manage(state, fctx.principal, fctx.db, id, op).await,
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    };
    let (ok, error) = match result {
        Ok(ok) => (ok, None),
        Err(error) => (false, Some(error)),
    };
    let _ = fctx.out_tx.send(ServerMessage::ScheduleAck {
        schedule_id,
        ok,
        error,
    });
    false
}

/// `StartWorkflow` arm: [`authorize_rated`], then ARC-006's single start path
/// (`workflows::start`): validation, the FM-29 table-scope check, the freeze
/// gate, scheduler warm-up, and the SEC-001 enqueuer capture. The
/// transport-specific reply shape and the post-insert re-read for the
/// `WorkflowInfo` reply stay here.
async fn handle_start_workflow(
    fctx: &FrameCtx<'_>,
    workflow_id: String,
    spec: WorkflowSpec,
) -> bool {
    let state = fctx.state;
    let principal = fctx.principal;
    let db = fctx.db;

    let reply = match authorize_rated(state, principal, db).await {
        Ok(()) => match workflows::start(
            state,
            Some(principal),
            db,
            &spec,
            workflows::FreezePolicy::Enforce,
        )
        .await
        {
            Ok(id) => match workflows::get(&state.pool, db, &id).await {
                Ok(Some(full)) => ServerMessage::StartWorkflowOk {
                    workflow_id,
                    info: full.info,
                },
                _ => ServerMessage::StartWorkflowErr {
                    workflow_id,
                    error: RtDbError::internal("workflow started but unreadable"),
                },
            },
            Err(error) => ServerMessage::StartWorkflowErr { workflow_id, error },
        },
        Err(error) => ServerMessage::StartWorkflowErr { workflow_id, error },
    };
    let _ = fctx.out_tx.send(reply);
    false
}

/// `CancelWorkflow` arm: [`authorize_rated`], then `workflows::cancel_guarded`
/// (read-only rejection, SEC-002 creator check, cold-db ensure, cancel),
/// acked as a `WorkflowAck`.
async fn handle_cancel_workflow(fctx: &FrameCtx<'_>, workflow_id: String, id: String) -> bool {
    let state = fctx.state;

    let result = match authorize_rated(state, fctx.principal, fctx.db).await {
        Ok(()) => match authorize_run_scope(state, fctx.principal, fctx.db, &id).await {
            Ok(()) => workflows::cancel_guarded(state, fctx.principal, fctx.db, &id).await,
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    };
    let (ok, error) = match result {
        Ok(ok) => (ok, None),
        Err(error) => (false, Some(error)),
    };
    let _ = fctx.out_tx.send(ServerMessage::WorkflowAck {
        workflow_id,
        ok,
        error,
    });
    false
}

/// `SignalWorkflow` arm: [`authorize_rated`], then
/// `workflows::signal_guarded` (read-only rejection, SEC-002 creator check,
/// freeze gate, cold-db ensure, delivery). Typed errors ride the ack's
/// `error` envelope — spec §WS.
async fn handle_signal_workflow(
    fctx: &FrameCtx<'_>,
    workflow_id: String,
    id: String,
    name: String,
    payload: Option<serde_json::Value>,
) -> bool {
    let state = fctx.state;

    let result = match authorize_rated(state, fctx.principal, fctx.db).await {
        Ok(()) => {
            workflows::signal_guarded(state, fctx.principal, fctx.db, &id, &name, payload).await
        }
        Err(error) => Err(error),
    };
    let (ok, error) = match result {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error)),
    };
    let _ = fctx.out_tx.send(ServerMessage::WorkflowAck {
        workflow_id,
        ok,
        error,
    });
    false
}

/// `ListWorkflows` arm: [`authorize_rated`], then `list_workflows_scoped`
/// (RT-061 table scope, optional status filter, capped at 100). Errors reuse the
/// `StartWorkflowErr` frame (ARC-312 tracks a dedicated one).
async fn handle_list_workflows(
    fctx: &FrameCtx<'_>,
    workflow_id: String,
    status: Option<WorkflowStatus>,
) -> bool {
    let state = fctx.state;

    let reply = match authorize_rated(state, fctx.principal, fctx.db).await {
        Ok(()) => {
            match list_workflows_scoped(state, fctx.principal, fctx.db, status.as_ref()).await {
                Ok(workflows) => ServerMessage::ListWorkflowsOk {
                    workflow_id,
                    workflows,
                },
                Err(error) => ServerMessage::StartWorkflowErr { workflow_id, error },
            }
        }
        Err(error) => ServerMessage::StartWorkflowErr { workflow_id, error },
    };
    let _ = fctx.out_tx.send(reply);
    false
}

/// RT-182: presence room names are identifiers echoed to every room member
/// and rendered by `GET /admin/presence`, so they carry the same
/// character-class rule machine-token names got in IMP-015: no control
/// characters (the Unicode Cc class: C0, DEL, C1). The size cap itself
/// stays in `presence::validate_room`; both answer the same
/// `BAD_REQUEST "invalid room name"` envelope.
fn room_name_has_control_chars(room: &str) -> bool {
    room.chars().any(char::is_control)
}

/// `Presence` JOIN arm: re-runs [`authorize_op`] (SEC-004 parity — revocation
/// takes effect on open connections) and captures `authed_user(principal)`
/// — the load-bearing identity-capture point (the full `Principal` lives
/// only at the WS layer; downstream code sees `PrincipalCtx` with no display
/// identity). Presence is not routed through the committer and is not gated
/// by the token/db RPM limiter; the admin branch still live-checks the
/// session (admins must hold a live session — revocation applies to every
/// interactive principal).
async fn handle_presence(
    fctx: &FrameCtx<'_>,
    room: String,
    presence_state: Option<serde_json::Value>,
) -> bool {
    let state = fctx.state;
    let conn_id = fctx.conn_id;
    let out_tx = fctx.out_tx;

    if let AuthzOutcome::Closed = authorize_or_close(fctx).await {
        return true;
    }
    if room_name_has_control_chars(&room) {
        let room = state.realtime.presence.clip_room(&room);
        let _ = out_tx.send(ServerMessage::PresenceErr {
            room,
            error: RtDbError::bad_request("invalid room name"),
        });
        return false;
    }
    let principal = fctx.principal;
    let db = fctx.db;
    let user = authed_user(principal);
    match state
        .realtime
        .presence
        .join(
            db,
            conn_id,
            &room,
            presence_state,
            user,
            out_tx.clone(),
            fctx.protocol_version,
        )
        .await
    {
        Ok(()) => state.runtime.metrics.record_presence_update(),
        Err(error) => {
            let room = state.realtime.presence.clip_room(&room);
            let _ = out_tx.send(ServerMessage::PresenceErr { room, error });
        }
    }
    false
}

/// `PresenceState` arm: update cursor/state in an already-joined room. Does
/// NOT re-run `authorize` — membership implies prior auth, and keeping
/// cursor updates off Postgres is a stated design rule (ENH-015).
async fn handle_presence_state(
    fctx: &FrameCtx<'_>,
    room: String,
    presence_state: serde_json::Value,
    ttl_ms: Option<u64>,
) -> bool {
    let state = fctx.state;
    let db = fctx.db;
    let conn_id = fctx.conn_id;
    let out_tx = fctx.out_tx;

    // RT-008: `presenceState` must re-check authorization like every other
    // per-op family (SEC-004) — and on UNAUTHORIZED (revoked/expired
    // credentials) the connection closes right here: a revoked client must
    // not keep a live fan-out session on an open socket. Other denials
    // answer with `PresenceErr` in place.
    if let AuthzOutcome::Closed = authorize_or_close(fctx).await {
        return true;
    }
    if room_name_has_control_chars(&room) {
        let room = state.realtime.presence.clip_room(&room);
        let _ = out_tx.send(ServerMessage::PresenceErr {
            room,
            error: RtDbError::bad_request("invalid room name"),
        });
        return false;
    }

    match state
        .realtime
        .presence
        .update_state(db, conn_id, &room, presence_state, ttl_ms)
        .await
    {
        Ok(()) => state.runtime.metrics.record_presence_update(),
        Err(error) => {
            let room = state.realtime.presence.clip_room(&room);
            let _ = out_tx.send(ServerMessage::PresenceErr { room, error });
        }
    }
    false
}

/// The parts of a frame that say what it was for. Every value stays unparsed:
/// a `RawValue` accepts a lone surrogate, which decoding the frame refuses.
#[derive(serde::Deserialize)]
struct FrameProbe<'a> {
    #[serde(rename = "type", borrow)]
    kind: &'a RawValue,
    #[serde(rename = "mutId", borrow)]
    mut_id: Option<&'a RawValue>,
    #[serde(rename = "queryId", borrow)]
    query_id: Option<&'a RawValue>,
    #[serde(rename = "feedId", borrow)]
    feed_id: Option<&'a RawValue>,
    #[serde(borrow)]
    room: Option<&'a RawValue>,
    #[serde(borrow)]
    query: Option<&'a RawValue>,
    #[serde(borrow)]
    txn: Option<&'a RawValue>,
}

/// IMP-049: the frame type and correlation id of a frame that failed to
/// decode, when it can be refused on that id: a `mutate` with a string `mutId`
/// and an object `txn`, a `subscribe` with a string `queryId` and an object
/// `query`, a `presence`/`presenceState` with a string `room`, or a
/// `feedSubscribe` with a string `feedId`. Clients resend the last three kinds
/// of registration on every session, so closing the socket would close every
/// later one too. Anything else is a `protocolErr` + `4400` violation.
fn attributable_frame(text: &str) -> Option<(&'static str, String)> {
    // A derived struct also decodes from an array.
    if !text.trim_start().starts_with('{') {
        return None;
    }
    let frame = serde_json::from_str::<FrameProbe>(text).ok()?;
    let string = |raw: Option<&RawValue>| serde_json::from_str::<String>(raw?.get()).ok();
    let object = |raw: Option<&RawValue>| raw.is_some_and(|raw| raw.get().starts_with('{'));
    let (kind, id) = match string(Some(frame.kind))?.as_str() {
        "mutate" if object(frame.txn) => ("mutate", frame.mut_id),
        "subscribe" if object(frame.query) => ("subscribe", frame.query_id),
        "presence" => ("presence", frame.room),
        "presenceState" => ("presenceState", frame.room),
        "feedSubscribe" => ("feedSubscribe", frame.feed_id),
        _ => return None,
    };
    Some((kind, string(id)?))
}

/// Answers a frame [`attributable_frame`] named with that operation's own
/// error, ending the registration it would have replaced.
async fn refuse_attributable(fctx: &FrameCtx<'_>, kind: &str, id: String, error: RtDbError) {
    let reply = match kind {
        "subscribe" => return refuse_subscribe(fctx, id, error).await,
        "mutate" => ServerMessage::MutateErr { mut_id: id, error },
        "feedSubscribe" => {
            ws_feed::unsubscribe(fctx.feeds, &id).await;
            ServerMessage::FeedErr { feed_id: id, error }
        }
        _ => ServerMessage::PresenceErr {
            room: fctx.state.realtime.presence.clip_room(&id),
            error,
        },
    };
    let _ = fctx.out_tx.send(reply);
}

/// Client-facing text for a frame that failed to decode: serde's own
/// message, which names the offending field or variant. It quotes only the
/// client's frame back to that client — the same detail the HTTP surface
/// gives for a bad body.
///
/// `serde_path_to_error` supplies the path to the field, except inside an
/// internally tagged frame: serde buffers such a frame's content before
/// visiting its fields, which hides them from the path tracker. The two
/// payloads that carry nested DSL (`subscribe`'s `query`, `mutate`'s `txn`)
/// are therefore decoded once more on their own to recover it.
///
/// `kind` names the frame when the text does not parse as a JSON value.
fn decode_failure(
    text: &str,
    kind: Option<&str>,
    err: serde_path_to_error::Error<serde_json::Error>,
) -> String {
    let mut detail = err.to_string();
    let frame = serde_json::from_str::<serde_json::Value>(text).ok();
    if unlocated(&err)
        && let Some(frame) = &frame
        && let Some((label, inner)) = payload_failure(frame)
    {
        detail = if unlocated(&inner) {
            format!("{label}: {}", inner.inner())
        } else {
            format!("{label}.{inner}")
        };
    }
    match kind.or_else(|| frame.as_ref().and_then(|frame| frame["type"].as_str())) {
        Some(kind) => format!("malformed {kind} frame: {detail}"),
        None => format!("malformed message: {detail}"),
    }
}

/// The tracked decode failure of a frame's DSL payload, when it has one and
/// it fails to decode.
fn payload_failure(
    frame: &serde_json::Value,
) -> Option<(&'static str, serde_path_to_error::Error<serde_json::Error>)> {
    match frame["type"].as_str()? {
        "subscribe" => tracked::<crate::query::Query>(&frame["query"])
            .err()
            .map(|err| ("query", err)),
        "mutate" => tracked::<crate::txn::Transaction>(&frame["txn"])
            .err()
            .map(|err| ("txn", err)),
        _ => None,
    }
}

/// Whether a tracked failure names no element: the error is not inside a
/// particular field or index.
fn unlocated(err: &serde_path_to_error::Error<serde_json::Error>) -> bool {
    use serde_path_to_error::Segment;
    err.path()
        .iter()
        .all(|segment| matches!(segment, Segment::Unknown))
}

/// Decodes `payload` as `T`, keeping the path of any failure.
fn tracked<'de, T: serde::Deserialize<'de>>(
    payload: &'de serde_json::Value,
) -> Result<T, serde_path_to_error::Error<serde_json::Error>> {
    serde_path_to_error::deserialize(payload)
}

/// The close code for a rejected handshake or a dropped connection:
/// `Unauthorized`/`Forbidden` (bad credentials, revoked authz) close with
/// `CLOSE_AUTH_FAILED` so the client knows not to blind-retry the same
/// token; anything else closes with `CLOSE_PROTOCOL_VIOLATION`.
fn close_code_for(error: &RtDbError) -> u16 {
    match error.code {
        ErrorCode::Unauthorized | ErrorCode::Forbidden => CLOSE_AUTH_FAILED,
        _ => CLOSE_PROTOCOL_VIOLATION,
    }
}

/// Sends `frame` (best-effort) then a close frame carrying `code`.
async fn close_with(socket: &mut WebSocket, frame: ServerMessage, code: u16) {
    let _ = send_message(socket, &frame).await;
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: Utf8Bytes::from_static(""),
        })))
        .await;
}

/// Ends a handshake that failed. `AuthErr` is the only error frame a client
/// has been told to expect before `authOk`, so every pre-auth rejection — a
/// bad credential, a non-`auth` first frame, an unsupported protocol version
/// — uses it, whatever its error code.
async fn reject_handshake(socket: &mut WebSocket, error: RtDbError) {
    let code = close_code_for(&error);
    close_with(socket, ServerMessage::AuthErr { error }, code).await;
    drain_after_close(socket).await;
}

/// Ends an authenticated connection with `error`. A credential failure
/// (`Unauthorized`/`Forbidden`: a token or session revoked since the
/// handshake) is `AuthErr` with the `4401` close, so a client treats it as
/// terminal for its credentials. Any other failure is a protocol violation
/// and is reported as `ProtocolErr` with `4400`: reporting it as `authErr`
/// read as a rejected token to clients that treat that frame as terminal
/// (adversarial round 1 IMP-010). The error frame is queued behind the
/// replies already owed to the client (see [`Outbound::terminate`]).
fn session_failure(error: RtDbError) -> (ServerMessage, u16) {
    let code = close_code_for(&error);
    let frame = match error.code {
        ErrorCode::Unauthorized | ErrorCode::Forbidden => ServerMessage::AuthErr { error },
        _ => ServerMessage::ProtocolErr { error },
    };
    (frame, code)
}

fn terminate(outbound: &Outbound, error: RtDbError) {
    let (frame, code) = session_failure(error);
    outbound.terminate(frame, code);
}

/// Whether a receive error is the protocol layer refusing an inbound frame
/// over `MAX_PROTOCOL_FRAME_BYTES`.
fn is_oversize(err: &axum::Error) -> bool {
    use std::error::Error as _;
    matches!(
        err.source()
            .and_then(|source| source.downcast_ref::<tungstenite::Error>()),
        Some(tungstenite::Error::Capacity(_))
    )
}

/// Whether a receive error is the protocol layer refusing a text frame whose
/// payload is not valid UTF-8.
fn is_invalid_utf8(err: &axum::Error) -> bool {
    use std::error::Error as _;
    matches!(
        err.source()
            .and_then(|source| source.downcast_ref::<tungstenite::Error>()),
        Some(tungstenite::Error::Utf8(_))
    )
}

/// Finishes a close the client started. The protocol layer has queued the
/// reply and writes it on the next read, which then ends the stream; dropping
/// the socket instead leaves the client with a bare EOF.
pub(crate) async fn flush_close_reply(socket: &mut WebSocket) {
    let _ = tokio::time::timeout(FINAL_FRAME_TIMEOUT, socket.recv()).await;
}

/// Holds a socket the server has just closed until the peer closes it too,
/// reading and discarding what arrives: frames the client wrote behind the
/// one that ended the connection (r4-transport-05). Dropped with those
/// unread, the kernel resets the connection and the peer loses the error
/// and close frames it was just sent. Nothing read here is handled or
/// counted by the rate limiter. Bounded by `CLOSE_DRAIN`.
pub(crate) async fn drain_after_close(socket: &mut WebSocket) {
    let _ = tokio::time::timeout(CLOSE_DRAIN, async {
        while let Some(Ok(msg)) = socket.recv().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
}

/// Sends a dropped connection's last error frame and its close frame,
/// best effort within `FINAL_FRAME_TIMEOUT`.
async fn send_final(socket: &mut WebSocket, text: String, code: u16) {
    let _ = tokio::time::timeout(FINAL_FRAME_TIMEOUT, async {
        let _ = socket.send(Message::Text(text.into())).await;
        let _ = socket
            .send(Message::Close(Some(CloseFrame {
                code,
                reason: Utf8Bytes::from_static(""),
            })))
            .await;
    })
    .await;
}

fn frame_too_large() -> RtDbError {
    RtDbError::bad_request("frame too large")
}

/// Refuses input the receive side gave up on: a frame the protocol layer
/// rejected for size (RT-030), or a spent byte allowance. It never reached the
/// handler, so nothing is queued to drain: the error frame
/// and the close go straight to the socket, then the socket is held for
/// `OVERSIZE_CLOSE_GRACE` before it is dropped.
async fn refuse_unread(socket: &mut WebSocket, authenticated: bool, error: RtDbError) {
    if authenticated {
        let (frame, code) = session_failure(error);
        close_with(socket, frame, code).await;
    } else {
        reject_handshake(socket, error).await;
    }
    tokio::time::sleep(OVERSIZE_CLOSE_GRACE).await;
}

/// Serializes `msg` and sends it as a text frame. `ServerMessage` cannot
/// fail to serialize in practice (no non-string map keys, no NaN/Infinity
/// floats), so on the theoretical failure this logs and skips the send
/// (returning `Ok`, since the socket itself is fine) rather than emitting an
/// invalid `"{}"` frame with no `type` tag.
async fn send_message(socket: &mut WebSocket, msg: &ServerMessage) -> Result<(), axum::Error> {
    let text = match serde_json::to_string(msg) {
        Ok(text) => text,
        Err(err) => {
            tracing::error!(error = %err, "failed to serialize server message; skipping send");
            return Ok(());
        }
    };
    socket.send(Message::Text(text.into())).await
}

#[cfg(test)]
mod conn_rate_limiter_tests {
    use super::*;

    /// An instant `offset_ms` from now; `hit` only ever compares instants, so
    /// synthetic times make the window arithmetic exact.
    fn at(offset_ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(offset_ms)
    }

    /// Delivers `count` messages at `offset_ms` and returns how many were
    /// admitted.
    fn burst(limiter: &mut ConnRateLimiter, offset_ms: u64, count: u32) -> u32 {
        (0..count).filter(|_| !limiter.hit(at(offset_ms))).count() as u32
    }

    #[test]
    fn admits_the_limit_in_one_window_and_refuses_the_next() {
        let mut limiter = ConnRateLimiter::new();
        assert_eq!(burst(&mut limiter, 0, RATE_LIMIT_MAX), RATE_LIMIT_MAX);
        assert!(limiter.hit(at(1)));
    }

    // RT-042: the limiter used to reset on a fixed 10 s boundary, so 199
    // messages just before it and 200 just after it — 399 inside 600 ms —
    // were all admitted.
    #[test]
    fn burst_across_the_old_window_boundary_is_capped_at_the_limit() {
        let mut limiter = ConnRateLimiter::new();
        assert_eq!(burst(&mut limiter, 9_700, 199), 199);
        // 600 ms later the first 199 are still inside the sliding window:
        // exactly one slot is free, not 200.
        assert_eq!(burst(&mut limiter, 10_300, 200), 1);
    }

    #[test]
    fn slots_return_as_each_arrival_ages_out() {
        let mut limiter = ConnRateLimiter::new();
        for i in 0..RATE_LIMIT_MAX {
            assert!(!limiter.hit(at(u64::from(i))));
        }
        // 1 ms short of the first arrival's window nothing has expired.
        assert!(limiter.hit(at(9_999)));
        // Exactly one window after the first arrival, exactly one slot has
        // opened — and no more until the second arrival ages out.
        assert!(!limiter.hit(at(10_000)));
        assert!(limiter.hit(at(10_000)));
        assert!(!limiter.hit(at(10_001)));
    }
}

/// Tests that hold or read the server's live-result budget take turns: unit
/// tests share one counter for the whole process, and none may compare it
/// with zero.
#[cfg(test)]
pub(crate) fn server_budget_turn() -> std::sync::MutexGuard<'static, ()> {
    static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    TURN.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod outbound_tests {
    use super::*;

    fn update(result: &str) -> ServerMessage {
        ServerMessage::QueryUpdate {
            query_id: "q".into(),
            result: serde_json::from_str(result).expect("test result"),
        }
    }

    fn text_len(msg: &ServerMessage) -> usize {
        serialize(msg).expect("test message serializes").len()
    }

    // RT-022: while a subscription's push is still queued, a newer result
    // replaces it — the queue holds one frame for the subscription, and the
    // byte count tracks the replacement exactly.
    #[test]
    fn coalesced_pushes_keep_one_frame_and_its_exact_byte_count() {
        let (outbound, mut rx) = Outbound::channel(2);
        let slot = Arc::new(OutboundSlot::default());
        let queued = || outbound.queued_bytes.load(Ordering::Relaxed);

        assert!(outbound.send_coalesced(&slot, update("[1]")));
        assert_eq!(queued(), text_len(&update("[1]")) as u64);
        // After two pushes the channel still holds ONE frame — with a frame
        // per change it would already be one push from its capacity of two.
        assert!(outbound.send_coalesced(&slot, update("[1,2]")));
        let latest_text = serialize(&update("[1,2,3]")).expect("test message serializes");
        assert!(outbound.send_coalesced(&slot, update("[1,2,3]")));
        assert_eq!(queued(), latest_text.len() as u64);
        assert_eq!(rx.len(), 1);

        let text = rx.try_recv().expect("one queued frame").into_text();
        assert_eq!(text, latest_text);
        assert!(rx.try_recv().is_err());

        // The slot is free again: the next push queues a fresh frame.
        assert!(outbound.send_coalesced(&slot, update("[4]")));
        assert_eq!(rx.len(), 1);
    }

    #[test]
    fn ordinary_frames_queue_in_order_as_wire_text() {
        let (outbound, mut rx) = Outbound::channel(8);
        assert!(outbound.send(ServerMessage::Pong));
        let err = RtDbError::bad_request("nope");
        assert!(outbound.send(ServerMessage::AuthErr { error: err.clone() }));
        let pong = rx.try_recv().expect("pong").into_text();
        let auth_err = rx.try_recv().expect("authErr").into_text();
        assert_eq!(pong, serialize(&ServerMessage::Pong).expect("serializes"));
        let auth_err_text = serialize(&ServerMessage::AuthErr { error: err }).expect("serializes");
        assert_eq!(auth_err, auth_err_text);
        // Reading a frame's text does not release its bytes; the writer loop
        // does that itself once the send completes.
        let queued = outbound.queued_bytes.load(Ordering::Relaxed);
        assert_eq!(queued, (pong.len() + auth_err_text.len()) as u64);
    }

    // RT-074: a frame over the byte ceiling enqueues nothing, so with the
    // queue empty nothing wakes the writer to send the terminal frame.
    #[test]
    fn over_limit_on_an_empty_queue_wakes_the_writer() {
        let (outbound, mut rx) = Outbound::channel(8);
        let size = MAX_OUT_BYTES + 1;
        let too_big = "x".repeat(size);

        assert!(!outbound.push(OutboundFrame::Ready(too_big), size));
        assert!(outbound.close.load(Ordering::Relaxed));
        assert!(outbound.terminal.get().is_some());
        assert_eq!(outbound.queued_bytes.load(Ordering::Relaxed), 0);
        assert!(
            rx.try_recv().is_ok(),
            "the writer must be woken to deliver the terminal frame"
        );
    }

    // r4-transport-01: a share is taken from the server's budget together
    // with the connection's, follows `set`, and is returned to both.
    #[test]
    fn a_live_share_is_taken_from_and_returned_to_the_server_budget() {
        let _turn = server_budget_turn();
        let before = server_live_bytes();
        let (outbound, _rx) = Outbound::channel(8);
        let share = outbound
            .try_live_share(1_000, 0)
            .expect("under both budgets");
        assert_eq!(server_live_bytes(), before + 1_000);
        assert_eq!(outbound.live_bytes(), 1_000);

        share.set(1_500);
        assert_eq!(server_live_bytes(), before + 1_500);
        share.set(200);
        assert_eq!(server_live_bytes(), before + 200);
        assert_eq!(outbound.live_bytes(), 200);

        drop(share);
        assert_eq!(server_live_bytes(), before);
        assert_eq!(outbound.live_bytes(), 0);
    }

    // r4-transport-01: a share that would cross the server's budget is
    // refused as the server's and leaves the connection's total as it was.
    #[test]
    fn a_share_over_the_server_budget_is_refused_and_takes_nothing() {
        let _turn = server_budget_turn();
        let (full, _rx) = Outbound::channel(8);
        // Past the budget, as a result may grow past it after subscribe.
        let before = server_live_bytes();
        let held = full.live_share(MAX_SERVER_LIVE_BYTES);

        let (outbound, _rx) = Outbound::channel(8);
        let refused = outbound
            .try_live_share(1, 0)
            .expect_err("the server's budget is full");
        assert_eq!(
            refused,
            LiveBudget::Server(before + MAX_SERVER_LIVE_BYTES as u64 + 1)
        );
        assert_eq!(outbound.live_bytes(), 0, "a refused share takes nothing");

        drop(held);
        assert_eq!(server_live_bytes(), before);
        let share = outbound
            .try_live_share(1, 0)
            .expect("the budget was returned");
        assert_eq!(share.bytes(), 1);
    }

    // r4-transport-01: the connection's ceiling is checked first, so a share
    // too big for the connection is refused as that whichever bytes the
    // server has left: its refusal is the one the client can act on itself.
    #[test]
    fn a_share_over_the_connection_ceiling_is_never_the_servers_refusal() {
        let _turn = server_budget_turn();
        let (full, _rx) = Outbound::channel(8);
        let held = full.live_share(MAX_SERVER_LIVE_BYTES);

        let (outbound, _rx) = Outbound::channel(8);
        assert_eq!(
            outbound.try_live_share(MAX_OUT_BYTES + 1, 0).err(),
            Some(LiveBudget::Connection)
        );

        drop(held);
        assert_eq!(
            outbound.try_live_share(MAX_OUT_BYTES + 1, 0).err(),
            Some(LiveBudget::Connection)
        );
    }

    // r4-transport-01: a resubscribe replaces its own share, so the bytes it
    // replaces count against the server's check as little as against the
    // connection's.
    #[test]
    fn a_resubscribe_replaces_its_bytes_in_the_server_budget() {
        let _turn = server_budget_turn();
        let size = MAX_OUT_BYTES - 1024;
        let (outbound, _rx) = Outbound::channel(8);
        let (other, _rx) = Outbound::channel(8);
        let old = outbound.live_share(size);
        // Everything but five bytes of the server's budget is taken.
        let taken = usize::try_from(server_live_bytes()).expect("fits");
        let filler = other.live_share(MAX_SERVER_LIVE_BYTES - 5 - taken);

        assert!(
            matches!(outbound.try_live_share(6, 0), Err(LiveBudget::Server(_))),
            "six new bytes do not fit"
        );
        let share = outbound
            .try_live_share(size, old.bytes())
            .expect("a replacement fits what its old share held");
        assert_eq!(share.bytes(), size as u64);

        drop((share, old, filler));
    }
}
