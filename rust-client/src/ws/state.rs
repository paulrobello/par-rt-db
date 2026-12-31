// Doc-link scope only: the prose below references these names; code does not.
#[allow(unused_imports)]
use super::client::{Presence, RtDbClient, Subscription};
use super::driver::backoff_delay;
use crate::error::RtDbError;
use crate::feed::FeedMaps;
use crate::mutation::Transaction;
#[allow(unused_imports)]
use crate::optimistic::project_optimistic_update;
use crate::query::Query;
use crate::wire::{
    AuthedUser, ClientMessage, PresenceMember, ScheduleInfo, ScheduleWhen, WorkflowInfo,
    WorkflowSpec, WorkflowStatus,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

/// Async token provider called on every (re)open. Factored out so the field type
/// stays readable (clippy would otherwise flag it as overly complex).
pub(super) type GetToken =
    Box<dyn Fn() -> Pin<Box<dyn Future<Output = Option<String>> + Send>> + Send + Sync>;

// ── Public types ─────────────────────────────────────────────────────────────

/// Coarse connection state surfaced to the caller via [`RtDbClient::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionState {
    /// Not dialing; either never connected or auth failed (terminal) — an explicit
    /// [`RtDbClient::connect`] (e.g. after re-login) revives it.
    #[default]
    Idle,
    /// A socket is being opened and authenticated.
    Connecting,
    /// Authenticated and usable; subscriptions and mutations flow.
    Connected,
    /// Disconnected mid-session; a reconnect is scheduled.
    Reconnecting,
    /// [`RtDbClient::close`] was called; the driver is winding down.
    Closed,
}

/// Snapshot of the client's connection + auth state.
#[derive(Debug, Clone, Default)]
pub struct ClientStatus {
    /// Current connection state.
    pub state: ConnectionState,
    /// The authed user once `authOk` has arrived; `None` otherwise.
    pub user: Option<AuthedUser>,
}

/// One observable value for a live query, delivered through a `watch` channel.
#[derive(Debug, Clone)]
pub enum Snapshot {
    /// No `queryUpdate` has arrived yet (the receiver starts here).
    Pending,
    /// The latest authoritative result.
    Value(Box<serde_json::Value>),
    /// The subscription failed (e.g. malformed query); it will not recover.
    Error(RtDbError),
}

/// One observable member-list for a presence room, delivered through a `watch`
/// channel. Mirrors [`Snapshot`] for subscriptions: [`Pending`](Self::Pending)
/// until the first `presenceSnapshot`, then the latest member list on each
/// fan-out, or [`Error`](Self::Error) if the server rejects the join.
#[derive(Debug, Clone)]
pub enum PresenceSnapshot {
    /// No `presenceSnapshot` has arrived yet (the receiver starts here).
    Pending,
    /// The latest member list from a `presenceSnapshot`.
    Members(Vec<PresenceMember>),
    /// The server rejected the join (e.g. presence not enabled).
    Error(RtDbError),
}

/// Tunables for [`RtDbClient::with_config`]. Defaults mirror `ts-client`.
#[derive(Debug, Clone)]
pub struct Config {
    /// Exponential-backoff base for reconnect delay.
    pub backoff_base: Duration,
    /// Ceiling for the exponential reconnect delay.
    pub backoff_max: Duration,
    /// How often to send a `{type:"ping"}` keepalive. Reconnect if no pong arrives
    /// within `2 × heartbeat`. Zero disables the heartbeat.
    pub heartbeat: Duration,
    /// When true, a `mutate` overlays [`project_optimistic_update`]'s projected
    /// effect on each matching subscription immediately (before the server
    /// round-trip); the overlay is reconciled to the authoritative `queryUpdate`
    /// and rolled back at `mutateOk` if none preceded it, and on
    /// `mutateErr`/reject/close. Off ⇒ byte-for-byte the
    /// pre-optimistic behavior.
    pub optimistic_updates: bool,
}

impl Config {
    /// How long to wait before reconnect attempt `attempt` (0-based): the
    /// jittered exponential schedule `/sync` itself backs off with, exposed so
    /// a caller driving its own socket — the `/admin/stream` tail — retries on
    /// the same curve instead of inventing a second one.
    pub fn backoff_for(&self, attempt: u32) -> Duration {
        backoff_delay(self.backoff_base, self.backoff_max, attempt)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            backoff_base: Duration::from_millis(500),
            backoff_max: Duration::from_secs(15),
            heartbeat: Duration::from_secs(20),
            optimistic_updates: false,
        }
    }
}

/// The server closes a connection with 4400 on its 201st frame within 10 s, so
/// a session stays under that, with a second spare for frames delayed in flight.
/// Only heartbeats and pongs go out past it.
pub(super) const PACE_MAX_FRAMES: usize = 150;
pub(super) const PACE_WINDOW: Duration = Duration::from_secs(11);

/// Timings that are not part of [`Config`]; tests shrink them.
#[derive(Debug, Clone, Copy)]
pub(super) struct Tuning {
    /// A session must stay up this long to reset the reconnect backoff, so a
    /// server that accepts and then drops is not redialed at full speed.
    pub(super) stable_uptime: Duration,
    /// Replay and live frames wait once this many were sent in `pace_window`.
    pub(super) pace_max: usize,
    pub(super) pace_window: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            stable_uptime: Duration::from_secs(5),
            pace_max: PACE_MAX_FRAMES,
            pace_window: PACE_WINDOW,
        }
    }
}

// ── Internal subscription / mutation state ───────────────────────────────────

/// Per-subscription optimistic-overlay state. `server_last` is the projection
/// base: the most recent authoritative result, updated on each `queryUpdate`.
/// `active` is true while an overlay is currently covering the receiver (set on
/// apply, cleared on reconcile/rollback). Guarded by its own mutex so it can be
/// mutated through the shared `Arc<SubState>`; lock order is `subs` → `optimistic`.
#[derive(Default)]
pub(super) struct OptimisticState {
    pub(super) active: bool,
    pub(super) server_last: Option<serde_json::Value>,
    /// The overlaid result while `active`: the next overlay projects onto it.
    pub(super) overlaid: Option<serde_json::Value>,
}

/// One server subscription, shared by every caller subscribed to the same query
/// shape. The `watch::Sender` delivers [`Snapshot`]s; the `refcount` counts live
/// [`Subscription`] handles so the last drop can send `{type:"unsubscribe"}`.
pub(super) struct SubState {
    pub(super) query_id: String,
    pub(super) query: Query,
    pub(super) tx: watch::Sender<Snapshot>,
    /// Live [`Subscription`] handles for this shape. Atomic so it can be bumped
    /// through the shared `Arc` without taking the maps lock.
    pub(super) refcount: AtomicU64,
    /// Optimistic-overlay bookkeeping; interior-mutable so the apply/reconcile/
    /// rollback hooks can mutate it through the `Arc<SubState>`.
    pub(super) optimistic: Mutex<OptimisticState>,
    /// Transient `subscribeErr`s in a row; a `queryUpdate` resets it.
    pub(super) retries: AtomicU32,
}

/// Shared (caller ↔ driver) subscription tables, guarded by one mutex. `by_key`
/// is authoritative (keyed by the canonical query shape); `by_id` routes incoming
/// `queryUpdate`s back to the shape. `overlays` is the reverse index
/// (`mut_id → query_id`s) for rollback: when a `mutateErr`/reject drops a
/// mutation, every subscription it overlaid is reverted.
#[derive(Default)]
pub(super) struct SubMaps {
    pub(super) by_key: HashMap<String, Arc<SubState>>,
    pub(super) by_id: HashMap<String, String>,
    pub(super) overlays: HashMap<String, HashSet<String>>,
}

/// One presence room, shared by every caller that joined it. `state` is the
/// latest join/update state (so a reconnect replays with the freshest value);
/// `tx` delivers [`PresenceSnapshot`]s to every live [`Presence`] handle.
/// Guarded by its own mutex for interior mutability through the shared `Arc`.
pub(super) struct PresenceRoomState {
    pub(super) room: String,
    pub(super) state: Mutex<Option<serde_json::Value>>,
    /// When `state` runs out, if it was set with a ttl. Taken after `state`.
    pub(super) expires_at: Mutex<Option<Instant>>,
    /// Last applied `presenceDelta` `seq` for this room: `None` until the
    /// first delta after the latest `PresenceSnapshot` (snapshots carry no
    /// `seq`, so any delta value may follow one). Drives the gap detector in
    /// `on_presence`: `seq <= last` is a stale duplicate, `seq > last + 1` is
    /// a missed delta (discard the baseline and re-join for a fresh
    /// snapshot). Reset to `None` on every snapshot and on each (re)connect's
    /// join replay.
    pub(super) last_seq: Mutex<Option<u64>>,
    pub(super) tx: watch::Sender<PresenceSnapshot>,
    /// A snapshot has arrived for this session's join, so a `presenceErr` can
    /// only refuse a later frame and the membership stands.
    pub(super) confirmed: AtomicBool,
    /// A `presenceErr` arrived before any snapshot: not replayed, and the next
    /// join sends the frame again.
    pub(super) refused: AtomicBool,
    /// Updates made so far; a waiting one that is not the latest is skipped.
    pub(super) updates: AtomicU64,
    /// The latest such refusal, shared with the room's [`Presence`] handles.
    pub(super) update_error: UpdateError,
}

// A join frame carries no ttl, so a cached state that has one is joined as
// null and set again: losing the second frame leaves null, not a stuck state.
impl PresenceRoomState {
    /// The join of this room, from its cached state.
    pub(super) fn join_frame(&self) -> ClientMessage {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let mut expires_at = self.expires_at.lock().unwrap_or_else(|p| p.into_inner());
        let joined = match *expires_at {
            None => state.clone(),
            Some(at) => {
                if at <= Instant::now() {
                    *state = None;
                    *expires_at = None;
                }
                None
            }
        };
        ClientMessage::Presence {
            room: self.room.clone(),
            state: joined,
        }
    }

    /// What follows a join: the cached state with the time it has left.
    pub(super) fn ttl_frame(&self) -> Option<ClientMessage> {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let expires_at = self.expires_at.lock().unwrap_or_else(|p| p.into_inner());
        let left = (*expires_at)?.checked_duration_since(Instant::now())?;
        Some(ClientMessage::PresenceState {
            room: self.room.clone(),
            state: state.clone()?,
            ttl_ms: Some((left.as_millis() as u64).max(1)),
        })
    }
}

/// See [`PresenceRoomState::update_error`]. Separate from the room state so a
/// handle does not keep the room's sender alive.
pub(super) type UpdateError = Arc<Mutex<Option<RtDbError>>>;

/// Per-client presence registry. One entry per joined room, keyed by room name
/// (rooms are unique per client — one connection joins a room once). Mirrors how
/// [`SubMaps`] holds one entry per query shape.
#[derive(Default)]
pub(super) struct PresenceMaps {
    pub(super) by_room: HashMap<String, Arc<PresenceRoomState>>,
}

/// Reply channel for a mutation the caller is awaiting.
pub(super) type MutReply = oneshot::Sender<Result<Vec<serde_json::Value>, RtDbError>>;

/// A mutation awaiting its turn to be sent (queued while disconnected, or
/// re-queued when an in-flight send failed mid-session). Carries its reply so a
/// queued mutation survives a reconnect without dropping the caller's future.
pub(super) struct QueuedMutate {
    pub(super) mut_id: String,
    pub(super) idempotency_key: Option<String>,
    pub(super) txn: Transaction,
    pub(super) reply: MutReply,
}

/// Reply channel for a schedule/list/manage call the caller is awaiting.
pub(super) type SchedReply = oneshot::Sender<Result<ScheduleOutcome, RtDbError>>;

/// The typed success payload of a schedule-family reply. Each public method
/// extracts the arm it expects and treats any other arm as an internal error
/// (the server sends the reply matching the request kind).
#[derive(Debug)]
pub(super) enum ScheduleOutcome {
    /// `scheduleOk { id }` — the newly created schedule's id.
    Id(String),
    /// `scheduleAck { ok }` — cancel/pause/resume outcome. `false` means the
    /// server found no such pending job (unknown or already-terminal id): a
    /// no-op, not a failure.
    Ack(bool),
    /// `listSchedulesOk { schedules }`.
    List(Vec<ScheduleInfo>),
}

/// The request kind a schedule call will send once authenticated, carried while
/// queued so the driver can build the right `ClientMessage` frame on flush.
/// Mirrors `ts-client`'s `ScheduleMsg`.
pub(super) enum ScheduleMsg {
    Schedule {
        when: ScheduleWhen,
        txn: Transaction,
        external: bool,
    },
    Cancel {
        id: String,
    },
    Pause {
        id: String,
    },
    Resume {
        id: String,
    },
    List,
}

/// A schedule/list/manage call awaiting its turn to be sent. Like
/// [`QueuedMutate`], it survives a reconnect: in-flight on a failed send it is
/// re-queued and fired on the next `authOk`.
pub(super) struct QueuedSchedule {
    pub(super) schedule_id: String,
    pub(super) msg: ScheduleMsg,
    pub(super) reply: SchedReply,
}

/// Reply channel for a workflow call the caller is awaiting.
pub(super) type WfReply = oneshot::Sender<Result<WorkflowOutcome, RtDbError>>;

/// The typed success payload of a workflow-family reply. Each public method
/// extracts the arm it expects and treats any other arm as an internal error
/// (the server sends the reply matching the request kind).
#[derive(Debug)]
pub(super) enum WorkflowOutcome {
    /// `startWorkflowOk { info }` — the newly created run's projection.
    Info(WorkflowInfo),
    /// `workflowAck { ok }` — cancel resolved. `false` means the server
    /// found no active run (unknown or already terminal): a no-op, not a
    /// failure.
    Ack(bool),
    /// `listWorkflowsOk { workflows }`.
    List(Vec<WorkflowInfo>),
}

/// The request kind a workflow call will send once authenticated, carried
/// while queued so the driver can build the right `ClientMessage` frame on
/// flush. Mirrors `ts-client`'s `WorkflowMsg`.
pub(super) enum WorkflowMsg {
    Start {
        spec: WorkflowSpec,
    },
    Cancel {
        id: String,
    },
    Signal {
        id: String,
        name: String,
        payload: Option<serde_json::Value>,
    },
    List {
        status: Option<WorkflowStatus>,
    },
}

/// A workflow call awaiting its turn to be sent. Same reconnect contract as
/// [`QueuedSchedule`]: in-flight on a failed send it is re-queued and fired on
/// the next `authOk`.
pub(super) struct QueuedWorkflow {
    pub(super) workflow_id: String,
    pub(super) msg: WorkflowMsg,
    pub(super) reply: WfReply,
}

/// Call tracking threaded through `drive`/`run_session`. `unsent` holds the
/// [`Cmd::Mutate`], [`Cmd::Schedule`] and [`Cmd::Workflow`] calls made while no
/// session was open: one queue, so the replay on the next successful auth keeps
/// call order across all three. The maps hold sent, unacknowledged calls by
/// correlation id, which a disconnect rejects (see `reject_inflight`) while
/// `unsent` survives.
#[derive(Default)]
pub(super) struct PendingQueues {
    /// Refused subscribes waiting out their backoff on the current session.
    pub(super) retries: Vec<(tokio::time::Instant, String)>,
    pub(super) mutate: HashMap<String, MutReply>,
    pub(super) schedule: HashMap<String, SchedReply>,
    pub(super) workflow: HashMap<String, WfReply>,
    pub(super) unsent: VecDeque<Cmd>,
}

/// Commands callers send to the driver task.
pub(super) enum Cmd {
    /// Nudge the driver to (re)connect / re-auth — `connect()` and token refresh.
    Wake,
    /// Register a subscribe intent for an existing shape (caller already did the
    /// bookkeeping); the driver dedups per session.
    Subscribe { query_id: String, query: Box<Query> },
    /// Last handle for a shape dropped; driver decrements and may unsubscribe.
    Unsubscribe { query_id: String },
    /// A caller-initiated mutation with its reply channel. Boxed so the small
    /// command variants don't inherit [`QueuedMutate`]'s size.
    Mutate(Box<QueuedMutate>),
    /// A caller-initiated schedule/list/manage call with its reply channel.
    /// Boxed for the same reason as [`Cmd::Mutate`].
    Schedule(Box<QueuedSchedule>),
    /// A caller-initiated workflow call with its reply channel. Boxed for the
    /// same reason as [`Cmd::Mutate`].
    Workflow(Box<QueuedWorkflow>),
    /// Join a presence room (bookkeeping already done; driver sends the wire
    /// frame only after auth, mirroring `Cmd::Subscribe`). Idempotent within a
    /// session — deduped via the `sent_rooms` set in the session loop, except
    /// after a refusal.
    PresenceJoin {
        room: String,
        /// The frames as of the call: a later update sends its own.
        join: Box<ClientMessage>,
        ttl: Option<Box<ClientMessage>>,
        /// Send even if the session already sent this room: it was refused.
        again: bool,
    },
    /// Update this connection's state in a joined room. Sent only while
    /// authenticated; on a dropped session the cached state in
    /// [`PresenceRoomState`] replays with the freshest value on the next join.
    /// `ttl_ms` (ENH-015 presence-ttl) tells the server to clear this
    /// connection's `state` to null `ttl_ms` after the last refresh (the member
    /// stays); `None` means no expiry. The join frame (`PresenceJoin`) never
    /// carries ttl — ttl is a refresh concept.
    PresenceUpdate {
        room: String,
        state: serde_json::Value,
        ttl_ms: Option<u64>,
        /// The room's update count when this one was made.
        update: u64,
    },
    /// Leave a presence room (bookkeeping already cleared by the caller).
    PresenceLeave { room: String },
    /// Seq-gap resync: re-send a joined room's `presence` frame (with its
    /// cached state) even though the session already sent it — the delta
    /// stream's `seq` skipped, so the receiver's baseline is stale and a
    /// re-join is the only way to force a full `presenceSnapshot` (the
    /// server resets the room's caught-up flag on every join). Distinct from
    /// [`Cmd::PresenceJoin`] precisely so the session's `sent_rooms` dedup
    /// cannot swallow it.
    PresenceResync { room: String },
    /// Open a change feed (bookkeeping already done; the driver sends
    /// `feedSubscribe` with the feed's current cursor).
    FeedOpen { feed_id: String },
    /// Close a change feed (handle dropped).
    FeedClose { feed_id: String },
    /// Acknowledge processed ops of a feed.
    FeedAck { feed_id: String, seq: i64 },
    /// Tear the driver down.
    Shutdown,
}

/// Send times of a session's frames, to hold them under `max` per rolling
/// `window`.
pub(super) struct Pacer {
    max: usize,
    window: Duration,
    sent: VecDeque<Instant>,
}

impl Pacer {
    pub(super) fn new(tuning: Tuning) -> Self {
        Self {
            max: tuning.pace_max,
            window: tuning.pace_window,
            sent: VecDeque::new(),
        }
    }

    pub(super) fn record(&mut self, now: Instant) {
        self.sent.push_back(now);
    }

    /// The earliest time at which one more frame fits; `now` when one does.
    pub(super) fn next_slot(&mut self, now: Instant) -> Instant {
        while self.sent.front().is_some_and(|at| *at + self.window <= now) {
            self.sent.pop_front();
        }
        match self.sent.len().checked_sub(self.max) {
            Some(oldest) => self.sent[oldest] + self.window,
            None => now,
        }
    }
}

/// Heartbeat bookkeeping: every `heartbeat` send a ping; if no pong has arrived in
/// `2 × heartbeat`, the connection is presumed dead.
pub(super) struct Liveness {
    pub(super) heartbeat: Duration,
    pub(super) last_pong: Instant,
}

impl Liveness {
    pub(super) fn new(heartbeat: Duration) -> Self {
        Self {
            heartbeat,
            last_pong: Instant::now(),
        }
    }

    pub(super) fn note_pong(&mut self) {
        self.last_pong = Instant::now();
    }

    /// True when the peer has not acknowledged a ping within the liveness window.
    pub(super) fn timed_out(&self) -> bool {
        !self.heartbeat.is_zero() && self.last_pong.elapsed() >= self.heartbeat * 2
    }
}

/// Shared client state referenced by the handle and the driver task.
pub(super) struct ClientInner {
    pub(super) url: String,
    pub(super) db: String,
    pub(super) config: Config,
    pub(super) tuning: Tuning,
    pub(super) get_token: GetToken,
    pub(super) cmd_tx: mpsc::UnboundedSender<Cmd>,
    pub(super) status_tx: watch::Sender<ClientStatus>,
    pub(super) subs: Mutex<SubMaps>,
    /// Joined presence rooms. The driver replays these on each (re)connect,
    /// mirroring how it re-establishes subscriptions from `subs`.
    pub(super) presence: Mutex<PresenceMaps>,
    /// Open change feeds; replayed on each (re)connect from their cursors.
    pub(super) feeds: Mutex<FeedMaps>,
    /// Bumped on every (re)open and on `close()`; async wakeups capture the value
    /// they were scheduled under and abort if it has advanced — the guard that
    /// keeps a stale token resolution from opening a duplicate socket.
    pub(super) generation: Arc<AtomicU64>,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) sub_counter: AtomicU64,
    pub(super) feed_counter: AtomicU64,
    pub(super) mut_counter: AtomicU64,
    pub(super) sched_counter: AtomicU64,
    pub(super) wf_counter: AtomicU64,
}
