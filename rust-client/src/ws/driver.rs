use super::server_msg::{
    apply_server_message, apply_undecodable, maybe_unsubscribe, reject_all, reject_inflight,
    retry_frame,
};
use super::state::{
    ClientInner, Cmd, Config, ConnectionState, Liveness, MutReply, Pacer, PendingQueues,
    PresenceRoomState,
    QueuedMutate, QueuedSchedule, QueuedWorkflow, SchedReply, ScheduleMsg, WfReply, WorkflowMsg,
};
use crate::error::{ErrorCode, RtDbError};
use crate::query::Query;
use crate::wire::{AuthedUser, ClientMessage, ServerMessage};
use futures_util::{Sink, SinkExt, StreamExt};
use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, Interval, interval_at, sleep, sleep_until, timeout};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

/// Server closes the socket if the auth frame does not arrive within this window.
const AUTH_DEADLINE: Duration = Duration::from_secs(15);

/// WS close code the server emits on an auth failure (bad/missing token, revoked
/// authz). Terminal from the client's perspective: do not reconnect with the same
/// credential.
const CLOSE_AUTH_FAILED: u16 = 4401;

/// How long a goodbye frame may take before the socket is just dropped.
const CLOSE_DEADLINE: Duration = Duration::from_secs(1);

/// The server's inbound frame cap. It drops the socket on a larger frame, so a
/// call that exceeds it could never be delivered.
const MAX_FRAME_BYTES: usize = 64 * 1024;

/// Refuse a call whose frame the server would not accept.
pub(super) fn check_frame_size(frame: &ClientMessage) -> Result<(), RtDbError> {
    let len = serde_json::to_string(frame).map_or(0, |text| text.len());
    if len > MAX_FRAME_BYTES {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("frame too large: {len} bytes exceeds the limit of {MAX_FRAME_BYTES}"),
        ));
    }
    Ok(())
}

// ── Driver task ──────────────────────────────────────────────────────────────

pub(super) struct Driver {
    pub(super) inner: Arc<ClientInner>,
    pub(super) cmd_rx: mpsc::UnboundedReceiver<Cmd>,
}

/// Why a session ended, and what the reconnect loop should do next.
enum SessionOutcome {
    /// Server rejected the credential (close `4401`, or `authErr` with
    /// `UNAUTHORIZED`/`FORBIDDEN`): no auto-reconnect. Carries the code the
    /// refused calls report.
    AuthFailed(ErrorCode),
    /// Transient disconnect: reconnect after backoff.
    Reconnect,
    /// `close()` was called or the handle dropped.
    Shutdown,
}

pub(super) async fn drive(mut driver: Driver) {
    let mut attempt: u32 = 0;
    let mut queues = PendingQueues::default();

    loop {
        if driver.inner.closed.load(Ordering::SeqCst) {
            break;
        }
        let epoch = driver.inner.generation.fetch_add(1, Ordering::SeqCst) + 1;

        let token = match resolve_token(&driver.inner, epoch).await {
            TokenResult::Some(t) => t,
            TokenResult::None => {
                // No credential: don't spin a dial loop. Wait for a poke.
                driver.set_state(ConnectionState::Idle);
                if !wait_for_poke(&mut driver, &mut queues).await {
                    break;
                }
                continue;
            }
            TokenResult::Shutdown => break,
        };

        driver.set_state(ConnectionState::Connecting);
        let mut authed_at = None;
        let outcome = run_session(&mut driver, epoch, token, &mut queues, &mut authed_at).await;
        let stable_uptime = driver.inner.tuning.stable_uptime;
        // A session that dies soon after `authOk` must keep backing off.
        if authed_at.is_some_and(|at: Instant| at.elapsed() >= stable_uptime) {
            attempt = 0;
        }
        match outcome {
            SessionOutcome::AuthFailed(code) => {
                // Calls made during the handshake are still in the channel.
                // They share the rejection; only an explicit `connect()` among
                // them redials. Drain before publishing `Idle`, so a call made
                // by someone who has seen that state is never counted here.
                let drained = drain_offline(&mut driver, &mut queues);
                reject_all(&driver.inner, &mut queues, code, "authentication failed");
                if drained.shutdown {
                    break;
                }
                driver.set_state(ConnectionState::Idle);
                if !drained.woken && !wait_while_rejected(&mut driver, &mut queues).await {
                    break;
                }
            }
            SessionOutcome::Reconnect => {
                // Calls made during the dial queue without cutting the backoff
                // short. Drained before publishing `Reconnecting` for the same
                // reason as above.
                let drained = drain_offline(&mut driver, &mut queues);
                if drained.shutdown {
                    break;
                }
                driver.set_state(ConnectionState::Reconnecting);
                reject_inflight(
                    &driver.inner,
                    &mut queues,
                    ErrorCode::Internal,
                    "connection closed before acknowledgment",
                );
                if drained.woken {
                    attempt += 1;
                    continue;
                }
                match backoff_wait(&mut driver, &mut queues, attempt).await {
                    WaitResult::Shutdown => break,
                    WaitResult::Retry => {
                        attempt += 1;
                        continue;
                    }
                }
            }
            SessionOutcome::Shutdown => break,
        }
    }

    // Calls still on the channel hold overlays too.
    driver.cmd_rx.close();
    drain_offline(&mut driver, &mut queues);
    reject_all(&driver.inner, &mut queues, ErrorCode::Internal, "client is closed");
    end_streams(&driver.inner);
    driver.set_state(ConnectionState::Closed);
}

/// Drop every sender, so `changed()`, streams and feeds end.
fn end_streams(inner: &ClientInner) {
    *inner.subs.lock().unwrap_or_else(|p| p.into_inner()) = Default::default();
    *inner.presence.lock().unwrap_or_else(|p| p.into_inner()) = Default::default();
    *inner.feeds.lock().unwrap_or_else(|p| p.into_inner()) = Default::default();
}

enum TokenResult {
    Some(String),
    None,
    Shutdown,
}

/// Resolve the token, aborting if `close()` advanced the generation meanwhile.
async fn resolve_token(inner: &ClientInner, epoch: u64) -> TokenResult {
    let token = tokio::select! {
        token = (inner.get_token)() => token,
        () = closed(inner) => return TokenResult::Shutdown,
    };
    if inner.closed.load(Ordering::SeqCst) || inner.generation.load(Ordering::SeqCst) != epoch {
        return TokenResult::Shutdown;
    }
    match token {
        Some(t) => TokenResult::Some(t),
        None => TokenResult::None,
    }
}

/// Apply a command that arrived with no session open: calls join the unsent
/// queue, and handle drops take effect so the next session does not replay
/// what the caller already released. Returns whether the command should wake
/// the driver: calls and new registrations do; handle drops, presence updates
/// and feed acknowledgments do not.
fn apply_offline(inner: &Arc<ClientInner>, cmd: Cmd, queues: &mut PendingQueues) -> bool {
    match cmd {
        Cmd::Unsubscribe { query_id } => {
            maybe_unsubscribe(inner, &query_id);
            false
        }
        Cmd::FeedClose { feed_id } => {
            inner
                .feeds
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&feed_id);
            false
        }
        call @ (Cmd::Mutate(_) | Cmd::Schedule(_) | Cmd::Workflow(_)) => {
            queues.unsent.push_back(call);
            true
        }
        // The next session replays these from shared state.
        Cmd::Wake | Cmd::Subscribe { .. } | Cmd::PresenceJoin { .. } | Cmd::FeedOpen { .. } => true,
        Cmd::PresenceUpdate { .. }
        | Cmd::PresenceLeave { .. }
        | Cmd::PresenceResync { .. }
        | Cmd::FeedAck { .. }
        | Cmd::Shutdown => false,
    }
}

/// What [`drain_offline`] found besides the calls it queued.
#[derive(Default)]
struct Drained {
    /// `connect()` was among the commands.
    woken: bool,
    /// `close()` was among them, so no later command will say so again.
    shutdown: bool,
}

/// Apply every command already waiting in the channel.
fn drain_offline(driver: &mut Driver, queues: &mut PendingQueues) -> Drained {
    let mut drained = Drained::default();
    while let Ok(cmd) = driver.cmd_rx.try_recv() {
        match cmd {
            Cmd::Shutdown => drained.shutdown = true,
            Cmd::Wake => drained.woken = true,
            cmd => {
                apply_offline(&driver.inner, cmd, queues);
            }
        }
    }
    drained.shutdown |= driver.inner.closed.load(Ordering::SeqCst);
    drained
}

/// Block after a rejected credential, returning `true` to redial or `false` to
/// exit. A call made now triggers the redial but is itself refused; anything
/// behind an explicit `connect()` is left for that attempt.
async fn wait_while_rejected(driver: &mut Driver, queues: &mut PendingQueues) -> bool {
    let mut next = driver.cmd_rx.recv().await;
    let mut poked = false;
    loop {
        match next {
            Some(Cmd::Shutdown) | None => return false,
            Some(Cmd::Wake) => return true,
            Some(cmd) => {
                poked |= apply_offline(&driver.inner, cmd, queues);
                reject_all(&driver.inner, queues, ErrorCode::Internal, "client is closed");
            }
        }
        next = if poked {
            match driver.cmd_rx.try_recv() {
                Ok(cmd) => Some(cmd),
                Err(_) => return true,
            }
        } else {
            driver.cmd_rx.recv().await
        };
    }
}

/// Block while there is no session to retry, returning `true` if a caller poked
/// (re-attempt) or `false` if the driver should exit.
async fn wait_for_poke(driver: &mut Driver, queues: &mut PendingQueues) -> bool {
    loop {
        match driver.cmd_rx.recv().await {
            Some(Cmd::Shutdown) | None => return false,
            Some(cmd) => {
                if apply_offline(&driver.inner, cmd, queues) {
                    return true;
                }
            }
        }
    }
}

enum WaitResult {
    Retry,
    Shutdown,
}

/// Sleep for the jittered backoff, aborting on shutdown or a caller poke.
/// Handle drops are applied without cutting the delay short.
async fn backoff_wait(driver: &mut Driver, queues: &mut PendingQueues, attempt: u32) -> WaitResult {
    let delay = backoff_delay(
        driver.inner.config.backoff_base,
        driver.inner.config.backoff_max,
        attempt,
    );
    let delay = sleep(delay);
    tokio::pin!(delay);
    loop {
        tokio::select! {
            _ = &mut delay => return WaitResult::Retry,
            cmd = driver.cmd_rx.recv() => match cmd {
                Some(Cmd::Shutdown) | None => return WaitResult::Shutdown,
                Some(cmd) => {
                    if apply_offline(&driver.inner, cmd, queues) {
                        return WaitResult::Retry;
                    }
                }
            },
        }
    }
}

/// Open, authenticate, and run one session until it ends. Owns the heartbeat and
/// routes every inbound [`ServerMessage`] through [`apply_server_message`].
async fn run_session(
    driver: &mut Driver,
    epoch: u64,
    token: String,
    queues: &mut PendingQueues,
    authed_at: &mut Option<Instant>,
) -> SessionOutcome {
    if driver.inner.closed.load(Ordering::SeqCst)
        || driver.inner.generation.load(Ordering::SeqCst) != epoch
    {
        return SessionOutcome::Shutdown;
    }

    let auth = ClientMessage::Auth {
        token: Some(token),
        db: driver.inner.db.clone(),
        protocol_version: Some(crate::wire::PROTOCOL_VERSION),
    };
    // No redial can deliver it, so treat it as a rejected credential.
    if check_frame_size(&auth).is_err() {
        return SessionOutcome::AuthFailed(ErrorCode::Unauthorized);
    }

    let url = format!("{}/sync", driver.inner.url);
    let (mut sink, mut stream) = match timeout(Duration::from_secs(15), connect_async(&url)).await {
        Ok(Ok((stream, _response))) => stream.split(),
        _ => return SessionOutcome::Reconnect,
    };

    // Auth must be the first frame.
    let frame = serde_json::to_string(&auth).unwrap_or_default();
    if send_frame(&driver.inner, &mut sink, WsMessage::Text(frame.into()))
        .await
        .is_err()
    {
        return SessionOutcome::Reconnect;
    }

    // Await authOk (server closes within AUTH_DEADLINE on no-show).
    let handshake = timeout(AUTH_DEADLINE, async {
        loop {
            match stream.next().await {
                Some(Ok(WsMessage::Text(t))) => {
                    match serde_json::from_str::<ServerMessage>(t.as_str()) {
                        Ok(ServerMessage::AuthOk { user, .. }) => return Ok(user),
                        // The server sends `authErr` for every pre-auth
                        // rejection; only these two codes condemn the
                        // credential (its `close_code_for` 4401 set).
                        Ok(ServerMessage::AuthErr { error }) => {
                            return Err(match error.code {
                                code @ (ErrorCode::Unauthorized | ErrorCode::Forbidden) => {
                                    AuthFail::Failed(code)
                                }
                                _ => AuthFail::Reconnect,
                            });
                        }
                        Ok(_) => return Err(AuthFail::Reconnect),
                        Err(_) => continue,
                    }
                }
                Some(Ok(WsMessage::Ping(p))) => {
                    if send_frame(&driver.inner, &mut sink, WsMessage::Pong(p))
                        .await
                        .is_err()
                    {
                        return Err(AuthFail::Reconnect);
                    }
                }
                Some(Ok(WsMessage::Close(f))) => {
                    return Err(if f.map(|c| u16::from(c.code)) == Some(CLOSE_AUTH_FAILED) {
                        AuthFail::Failed(ErrorCode::Unauthorized)
                    } else {
                        AuthFail::Reconnect
                    });
                }
                _ => return Err(AuthFail::Reconnect),
            }
        }
    })
    .await;
    let user = match handshake {
        Ok(Ok(user)) => user,
        Ok(Err(AuthFail::Failed(code))) => return SessionOutcome::AuthFailed(code),
        Ok(Err(AuthFail::Reconnect)) | Err(_) => return SessionOutcome::Reconnect,
    };

    // `close()` during the handshake: the queued calls must not be sent.
    if driver.inner.closed.load(Ordering::SeqCst) {
        return SessionOutcome::Shutdown;
    }

    *authed_at = Some(Instant::now());
    driver.set_user(Some(user));
    driver.set_state(ConnectionState::Connected);

    // The replay: subscriptions, presence rooms and change feeds as they stand
    // now, then `queues.unsent`. The loop below reads no commands until it is
    // out, or while the rate window is full, so waiting calls keep their order.
    let mut replay: VecDeque<ClientMessage> = VecDeque::new();
    let mut sent_subs: HashSet<String> = HashSet::new();
    {
        let maps = driver.inner.subs.lock().unwrap_or_else(|p| p.into_inner());
        for sub in maps.by_key.values() {
            sent_subs.insert(sub.query_id.clone());
            replay.push_back(ClientMessage::Subscribe {
                query_id: sub.query_id.clone(),
                query: Box::new(sub.query.clone()),
            });
        }
    }

    // Each (re)connect re-joins with the latest cached state — the server lost
    // this connection's presence on disconnect, so a fresh `presence` frame is
    // required (not `presenceState`).
    let mut sent_rooms: HashSet<String> = HashSet::new();
    {
        let maps = driver
            .inner
            .presence
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        for st in maps.by_room.values() {
            if st.refused.load(Ordering::SeqCst) {
                continue;
            }
            sent_rooms.insert(st.room.clone());
            // A fresh session re-joins every room, so the server will open with
            // a full snapshot; any delta sequence from the previous session is
            // void — reset the gap-detector cursor with it.
            *st.last_seq.lock().unwrap_or_else(|p| p.into_inner()) = None;
            st.confirmed.store(false, Ordering::SeqCst);
            *st.update_error.lock().unwrap_or_else(|p| p.into_inner()) = None;
            replay.push_back(st.join_frame());
            replay.extend(st.ttl_frame());
        }
    }

    // Open change feeds resume from their cursors: the server lost them on
    // disconnect, and the cursor makes the replay resume exactly after the last
    // delivered op.
    let feed_frames = driver
        .inner
        .feeds
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .replay_frames();
    let replayed_feeds: HashSet<String> = feed_frames
        .iter()
        .filter_map(|frame| match frame {
            ClientMessage::FeedSubscribe { feed_id, .. } => Some(feed_id.clone()),
            _ => None,
        })
        .collect();
    replay.extend(feed_frames);

    // The replay above covers whatever the last session was still retrying.
    queues.retries.clear();

    let mut pacer = Pacer::new(driver.inner.tuning);
    let mut sink = Counted { sink, sent: 0 };
    // Set while frames wait, and until what piled up behind them is out.
    let mut held = false;
    pacer.record(Instant::now()); // the auth frame
    let mut accounted = 0;

    let mut liveness = Liveness::new(driver.inner.config.heartbeat);
    let mut ticker = heartbeat_ticker(driver.inner.config.heartbeat);

    // What a bare 4401 means, until an `authErr` says otherwise.
    let mut rejection = ErrorCode::Unauthorized;
    loop {
        let replaying = !replay.is_empty() || !queues.unsent.is_empty();
        let now = Instant::now();
        // Every frame sent counts, whichever arm sent it.
        for _ in accounted..sink.sent {
            pacer.record(now);
        }
        accounted = sink.sent;
        let slot = pacer.next_slot(now);
        held = replaying || slot > now || (held && !driver.cmd_rx.is_empty());
        let read_commands = !replaying && slot <= now;
        let retry_due = queues.retries.iter().map(|(due, _)| *due).min();
        tokio::select! {
            biased;
            () = sleep_until(retry_due.unwrap_or(now)), if retry_due.is_some() => {
                // Sent by the replay arm, so it obeys the pacer.
                let now = Instant::now();
                queues.retries.retain(|(due, query_id)| {
                    if *due <= now {
                        replay.extend(retry_frame(&driver.inner, query_id));
                    }
                    *due > now
                });
            }
            cmd = driver.cmd_rx.recv(), if read_commands => {
                if held && cmd.as_ref().is_some_and(|c| superseded(&driver.inner, c)) {
                    continue;
                }
                match cmd {
                Some(Cmd::Shutdown) | None => {
                    let _ = timeout(CLOSE_DEADLINE, sink.close()).await;
                    return SessionOutcome::Shutdown;
                }
                Some(Cmd::Wake) => {}
                Some(Cmd::Subscribe { query_id, query }) => {
                    if sent_subs.insert(query_id.clone()) {
                        let frame = ClientMessage::Subscribe { query_id, query };
                        if send_text(&driver.inner, &mut sink, &frame).await.is_err() {
                            return SessionOutcome::Reconnect;
                        }
                    }
                }
                Some(Cmd::Unsubscribe { query_id }) => {
                    if maybe_unsubscribe(&driver.inner, &query_id) {
                        sent_subs.remove(&query_id);
                        let frame = ClientMessage::Unsubscribe { query_id };
                        if send_text(&driver.inner, &mut sink, &frame).await.is_err() {
                            return SessionOutcome::Reconnect;
                        }
                    }
                }
                Some(call @ (Cmd::Mutate(_) | Cmd::Schedule(_) | Cmd::Workflow(_))) => {
                    if let Err(call) = deliver_call(&driver.inner, &mut sink, call, queues).await {
                        queues.unsent.push_back(call);
                        return SessionOutcome::Reconnect;
                    }
                }
                Some(Cmd::FeedOpen { feed_id }) => {
                    // A feed opened mid-session; the session-start replay
                    // covers feeds that already existed.
                    let frame = driver
                        .inner
                        .feeds
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .frame_for(&feed_id);
                    if let Some(frame) = frame
                        && !replayed_feeds.contains(&feed_id)
                        && send_text(&driver.inner, &mut sink, &frame).await.is_err()
                    {
                        return SessionOutcome::Reconnect;
                    }
                }
                Some(Cmd::FeedClose { feed_id }) => {
                    driver
                        .inner
                        .feeds
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&feed_id);
                    let frame = ClientMessage::FeedUnsubscribe { feed_id };
                    if send_text(&driver.inner, &mut sink, &frame).await.is_err() {
                        return SessionOutcome::Reconnect;
                    }
                }
                Some(Cmd::FeedAck { feed_id, seq }) => {
                    let frame = ClientMessage::FeedAck { feed_id, seq };
                    if send_text(&driver.inner, &mut sink, &frame).await.is_err() {
                        return SessionOutcome::Reconnect;
                    }
                }
                Some(Cmd::PresenceJoin { room, again }) => {
                    // Dedup within the session: the replay-at-session-start loop
                    // may have already sent this room's join. A room left since
                    // is not joined.
                    if (!sent_rooms.contains(&room) || again)
                        && let Some(st) = presence_room(&driver.inner, &room)
                    {
                        sent_rooms.insert(room);
                        if send_text(&driver.inner, &mut sink, &st.join_frame()).await.is_err() {
                            return SessionOutcome::Reconnect;
                        }
                        // Through the replay arm, so it obeys the pacer.
                        replay.extend(st.ttl_frame());
                    }
                }
                Some(Cmd::PresenceUpdate { room, state, ttl_ms, .. }) => {
                    // Only relay if the room is joined on this session (it may
                    // have been left while this cmd was queued, or the connection
                    // dropped and the room was not re-joined).
                    if sent_rooms.contains(&room) {
                        let frame = ClientMessage::PresenceState { room, state, ttl_ms };
                        if send_text(&driver.inner, &mut sink, &frame).await.is_err() {
                            return SessionOutcome::Reconnect;
                        }
                    }
                }
                Some(Cmd::PresenceLeave { room }) => {
                    // Only send leavePresence if this room was joined on this
                    // session (via replay or a PresenceJoin cmd). A leave queued
                    // while disconnected fires on the next session, but the room
                    // is no longer in the map → no replay joined it →
                    // `sent_rooms` doesn't contain it → skip, matching the TS
                    // client's `if (authenticated) send(...)` gate.
                    if sent_rooms.remove(&room) {
                        let frame = ClientMessage::LeavePresence { room };
                        if send_text(&driver.inner, &mut sink, &frame).await.is_err() {
                            return SessionOutcome::Reconnect;
                        }
                    }
                }
                Some(Cmd::PresenceResync { room }) => {
                    // Delta seq gap: unconditionally re-send the join so the
                    // server flips the room's caught-up flag and the next
                    // flush delivers a full snapshot. Deliberately NOT gated
                    // on `sent_rooms` — the room IS in the set; replacing the
                    // join is the resync.
                    // A room left since the resync was queued must stay left.
                    let Some(st) = presence_room(&driver.inner, &room) else {
                        continue;
                    };
                    if send_text(&driver.inner, &mut sink, &st.join_frame()).await.is_err() {
                        return SessionOutcome::Reconnect;
                    }
                    replay.extend(st.ttl_frame());
                }
                }
            },
            // `close()` cannot arrive as a command while none are read.
            () = closed(&driver.inner), if !read_commands => {
                let _ = timeout(CLOSE_DEADLINE, sink.close()).await;
                return SessionOutcome::Shutdown;
            }
            // Ahead of the incoming arm so a busy socket cannot starve it; the
            // pacer bounds how much it can starve in turn.
            () = sleep_until(slot), if !read_commands => {
                if !replaying {
                    continue;
                }
                if let Some(frame) = replay.pop_front() {
                    if let Some(frame) = retimed(&driver.inner, frame)
                        && send_text(&driver.inner, &mut sink, &frame).await.is_err()
                    {
                        return SessionOutcome::Reconnect;
                    }
                } else if let Some(call) = queues.unsent.pop_front()
                    && let Err(call) = deliver_call(&driver.inner, &mut sink, call, queues).await
                {
                    queues.unsent.push_front(call);
                    return SessionOutcome::Reconnect;
                }
            }
            incoming = stream.next() => match incoming {
                Some(Ok(WsMessage::Text(t))) => {
                    match serde_json::from_str::<ServerMessage>(t.as_str()) {
                        Ok(msg) => match msg {
                            // The heartbeat is an app-level `{type:"ping"}` TEXT
                            // frame answered by `{type:"pong"}`; neither side
                            // sends protocol-level pings, so this is the only
                            // path that refreshes `Liveness` on a healthy link.
                            ServerMessage::Pong => liveness.note_pong(),
                            // The 4401 close that follows rejects the calls.
                            ServerMessage::AuthErr { error }
                                if matches!(
                                    error.code,
                                    ErrorCode::Unauthorized | ErrorCode::Forbidden
                                ) =>
                            {
                                rejection = error.code;
                            }
                            msg => apply_server_message(&driver.inner, msg, queues),
                        },
                        Err(_) => apply_undecodable(&driver.inner, t.as_str(), queues),
                    }
                }
                Some(Ok(WsMessage::Ping(p))) => {
                    if send_frame(&driver.inner, &mut sink, WsMessage::Pong(p))
                        .await
                        .is_err()
                    {
                        return SessionOutcome::Reconnect;
                    }
                }
                Some(Ok(WsMessage::Pong(_))) => liveness.note_pong(),
                Some(Ok(WsMessage::Close(f))) => {
                    return if f.map(|c| u16::from(c.code)) == Some(CLOSE_AUTH_FAILED) {
                        SessionOutcome::AuthFailed(rejection)
                    } else {
                        SessionOutcome::Reconnect
                    };
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return SessionOutcome::Reconnect,
            },
            () = heartbeat_tick(&mut ticker) => {
                if liveness.timed_out() {
                    let _ = timeout(CLOSE_DEADLINE, sink.send(WsMessage::Close(None))).await;
                    return SessionOutcome::Reconnect;
                }
                if send_text(&driver.inner, &mut sink, &ClientMessage::Ping)
                    .await
                    .is_err()
                {
                    return SessionOutcome::Reconnect;
                }
            }
        }
    }
}

/// The sink, counting the frames handed to it.
struct Counted<S> {
    sink: S,
    sent: usize,
}

impl<S: Sink<WsMessage> + Unpin> Sink<WsMessage> for Counted<S> {
    type Error = S::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.sink.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: WsMessage) -> Result<(), S::Error> {
        self.sent += 1;
        self.sink.start_send_unpin(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.sink.poll_flush_unpin(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.sink.poll_close_unpin(cx)
    }
}

fn presence_room(inner: &ClientInner, room: &str) -> Option<Arc<PresenceRoomState>> {
    let maps = inner.presence.lock().unwrap_or_else(|p| p.into_inner());
    maps.by_room.get(room).cloned()
}

/// A queued ttl state waits for the pacer, so its time left is read as it goes
/// out; `None` when the room has no live one by then.
fn retimed(inner: &ClientInner, frame: ClientMessage) -> Option<ClientMessage> {
    let ClientMessage::PresenceState { room, .. } = &frame else {
        return Some(frame);
    };
    presence_room(inner, room)?.ttl_frame()
}

/// A presence update that a later one has already replaced. A held session
/// skips it: sending every one would keep a busy room behind the pace for good.
/// Counted per update, not compared by state: a repeat join changes the cached
/// state without sending a frame.
fn superseded(inner: &ClientInner, cmd: &Cmd) -> bool {
    let Cmd::PresenceUpdate { room, update, .. } = cmd else {
        return false;
    };
    let maps = inner.presence.lock().unwrap_or_else(|p| p.into_inner());
    maps.by_room
        .get(room)
        .is_some_and(|r| r.updates.load(Ordering::SeqCst) != *update)
}

/// `None` when a zero heartbeat disables it.
fn heartbeat_ticker(heartbeat: Duration) -> Option<Interval> {
    (!heartbeat.is_zero()).then(|| interval_at(Instant::now() + heartbeat, heartbeat))
}

/// Resolve at the next heartbeat; never, when the heartbeat is disabled.
async fn heartbeat_tick(ticker: &mut Option<Interval>) {
    match ticker {
        Some(ticker) => {
            ticker.tick().await;
        }
        None => std::future::pending().await,
    }
}

/// How an auth-handshake attempt failed.
enum AuthFail {
    /// Server rejected the credential (close `4401`, or `authErr` with
    /// `UNAUTHORIZED`/`FORBIDDEN`): terminal.
    Failed(ErrorCode),
    /// Transient: any other `authErr` code, timeout, unexpected frame, or
    /// socket error.
    Reconnect,
}

/// Send one queued or fresh call. `Err` hands it back when the send failed, so
/// the caller re-queues it for the next auth.
async fn deliver_call<S>(
    inner: &ClientInner,
    sink: &mut S,
    call: Cmd,
    queues: &mut PendingQueues,
) -> Result<(), Cmd>
where
    S: Sink<WsMessage> + Unpin,
{
    match call {
        Cmd::Mutate(q) => deliver_mutate(inner, sink, *q, &mut queues.mutate)
            .await
            .map_err(|q| Cmd::Mutate(Box::new(q))),
        Cmd::Schedule(q) => deliver_schedule(inner, sink, *q, &mut queues.schedule)
            .await
            .map_err(|q| Cmd::Schedule(Box::new(q))),
        Cmd::Workflow(q) => deliver_workflow(inner, sink, *q, &mut queues.workflow)
            .await
            .map_err(|q| Cmd::Workflow(Box::new(q))),
        _ => Ok(()),
    }
}

/// Serialize + send a mutate frame, registering its reply on success.
async fn deliver_mutate<S>(
    inner: &ClientInner,
    sink: &mut S,
    q: QueuedMutate,
    pending: &mut HashMap<String, MutReply>,
) -> Result<(), QueuedMutate>
where
    S: Sink<WsMessage> + Unpin,
{
    let frame = ClientMessage::Mutate {
        mut_id: q.mut_id.clone(),
        idempotency_key: q.idempotency_key.clone(),
        txn: q.txn.clone(),
    };
    if send_text(inner, sink, &frame).await.is_err() {
        return Err(q);
    }
    pending.insert(q.mut_id, q.reply);
    Ok(())
}

/// The wire frame for a schedule call.
pub(super) fn schedule_frame(schedule_id: &str, msg: &ScheduleMsg) -> ClientMessage {
    match msg {
        ScheduleMsg::Schedule {
            when,
            txn,
            external,
        } => ClientMessage::Schedule {
            schedule_id: schedule_id.to_string(),
            when: when.clone(),
            txn: txn.clone(),
            // `true` opts the job out of internal execution: an application
            // worker claims it via the HTTP claim route. Omitted on the wire
            // when false.
            external: if *external { Some(true) } else { None },
        },
        ScheduleMsg::Cancel { id } => ClientMessage::CancelSchedule {
            schedule_id: schedule_id.to_string(),
            id: id.clone(),
        },
        ScheduleMsg::Pause { id } => ClientMessage::PauseSchedule {
            schedule_id: schedule_id.to_string(),
            id: id.clone(),
        },
        ScheduleMsg::Resume { id } => ClientMessage::ResumeSchedule {
            schedule_id: schedule_id.to_string(),
            id: id.clone(),
        },
        ScheduleMsg::List => ClientMessage::ListSchedules {
            schedule_id: schedule_id.to_string(),
        },
    }
}

/// Serialize + send a schedule/list/manage frame, registering its reply on
/// success. `Err(q)` means the send failed (same contract as
/// [`deliver_mutate`]).
async fn deliver_schedule<S>(
    inner: &ClientInner,
    sink: &mut S,
    q: QueuedSchedule,
    pending: &mut HashMap<String, SchedReply>,
) -> Result<(), QueuedSchedule>
where
    S: Sink<WsMessage> + Unpin,
{
    let frame = schedule_frame(&q.schedule_id, &q.msg);
    if send_text(inner, sink, &frame).await.is_err() {
        return Err(q);
    }
    pending.insert(q.schedule_id, q.reply);
    Ok(())
}

/// The wire frame for a workflow call.
pub(super) fn workflow_frame(workflow_id: &str, msg: &WorkflowMsg) -> ClientMessage {
    match msg {
        WorkflowMsg::Start { spec } => ClientMessage::StartWorkflow {
            workflow_id: workflow_id.to_string(),
            spec: spec.clone(),
        },
        WorkflowMsg::Cancel { id } => ClientMessage::CancelWorkflow {
            workflow_id: workflow_id.to_string(),
            id: id.clone(),
        },
        WorkflowMsg::Signal { id, name, payload } => ClientMessage::SignalWorkflow {
            workflow_id: workflow_id.to_string(),
            id: id.clone(),
            name: name.clone(),
            payload: payload.clone(),
        },
        WorkflowMsg::List { status } => ClientMessage::ListWorkflows {
            workflow_id: workflow_id.to_string(),
            status: *status,
        },
    }
}

/// Serialize + send a workflow frame, registering its reply on success.
/// `Err(q)` means the send failed (same contract as [`deliver_mutate`]).
async fn deliver_workflow<S>(
    inner: &ClientInner,
    sink: &mut S,
    q: QueuedWorkflow,
    pending: &mut HashMap<String, WfReply>,
) -> Result<(), QueuedWorkflow>
where
    S: Sink<WsMessage> + Unpin,
{
    let frame = workflow_frame(&q.workflow_id, &q.msg);
    if send_text(inner, sink, &frame).await.is_err() {
        return Err(q);
    }
    pending.insert(q.workflow_id, q.reply);
    Ok(())
}

/// Resolves once `close()` has been called.
async fn closed(inner: &ClientInner) {
    let mut status = inner.status_tx.subscribe();
    let _ = status
        .wait_for(|s| s.state == ConnectionState::Closed)
        .await;
}

/// Send one frame. A peer that stops reading stalls the send, which would
/// starve the heartbeat and `close()`, so both bound it. The caller must drop
/// the sink on `Err`: the frame may be left half written.
async fn send_frame<S>(inner: &ClientInner, sink: &mut S, frame: WsMessage) -> Result<(), ()>
where
    S: Sink<WsMessage> + Unpin,
{
    // A disabled heartbeat still needs a bound on a stalled send.
    let heartbeat = match inner.config.heartbeat {
        Duration::ZERO => Config::default().heartbeat,
        set => set,
    };
    let deadline = heartbeat.saturating_mul(2);
    tokio::select! {
        sent = timeout(deadline, sink.send(frame)) => match sent {
            Ok(Ok(())) => Ok(()),
            _ => Err(()),
        },
        () = closed(inner) => Err(()),
    }
}

/// Serialize a client message and send it as a text frame. Generic over the sink
/// so the concrete tungstenite type is never named (it would pull
/// `tokio::net::TcpStream`, needing the `net` feature).
async fn send_text<S>(inner: &ClientInner, sink: &mut S, msg: &ClientMessage) -> Result<(), ()>
where
    S: Sink<WsMessage> + Unpin,
{
    let text = serde_json::to_string(msg).map_err(|_| ())?;
    send_frame(inner, sink, WsMessage::Text(text.into())).await
}

// ── helpers ──────────────────────────────────────────────────────────────────

impl Driver {
    /// `Closed` is final: the check runs under the watch lock, so a state
    /// racing `close()` cannot be published after it.
    fn set_state(&self, state: ConnectionState) {
        self.inner.status_tx.send_if_modified(|status| {
            if state != ConnectionState::Closed && self.inner.closed.load(Ordering::SeqCst) {
                return false;
            }
            status.state = state;
            if matches!(state, ConnectionState::Idle | ConnectionState::Closed) {
                status.user = None;
            }
            true
        });
    }

    pub(super) fn set_user(&self, user: Option<AuthedUser>) {
        self.inner.status_tx.send_if_modified(|status| {
            if self.inner.closed.load(Ordering::SeqCst) {
                return false;
            }
            status.user = user;
            true
        });
    }
}

/// Canonical dedup key for a query shape (stable field order via serde_json).
pub(super) fn canonical_key(query: &Query) -> String {
    serde_json::to_string(query).unwrap_or_default()
}

/// `http(s)://` → `ws(s)://`, trimming trailing slashes. Already-`ws(s)` URLs and
/// anything else pass through unchanged.
///
/// `pub(crate)` so the admin `/admin/stream` consumer derives its ws base the
/// same way `/sync` does instead of repeating the mapping.
pub(crate) fn sync_url(url: &str) -> String {
    let trimmed = url.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        trimmed.to_string()
    }
}

/// Jittered exponential backoff: `min(max, base * 2^attempt) * (0.5 + rand*0.5)`,
/// matching `ts-client`.
pub(super) fn backoff_delay(base: Duration, max: Duration, attempt: u32) -> Duration {
    let exp = base.saturating_mul(2u32.saturating_pow(attempt.min(20)));
    let raw = exp.min(max);
    let frac = 0.5 + jitter_fraction() * 0.5;
    raw.mul_f64(frac)
}

/// Per-process pseudo-random fraction in `[0, 1)` sourced from the hasher of a
/// fresh `RandomState` — no external RNG dependency, sufficient for backoff jitter.
pub(super) fn jitter_fraction() -> f64 {
    use std::hash::{BuildHasher, Hasher};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(n);
    (h.finish() >> 11) as f64 / ((1u64 << 53) as f64)
}
