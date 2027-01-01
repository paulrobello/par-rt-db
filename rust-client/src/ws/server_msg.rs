use super::state::{
    ClientInner, Cmd, MutReply, PendingQueues, PresenceMaps, PresenceRoomState, PresenceSnapshot,
    SchedReply, ScheduleOutcome, Snapshot, SubMaps, WfReply, WorkflowOutcome,
};
use crate::error::{ErrorCode, RtDbError};
use crate::feed;
use crate::mutation::Transaction;
use crate::optimistic::{OptimisticProjection, project_optimistic_update};
use crate::wire::{ClientMessage, ServerMessage};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::time::Instant;

// ── pure routing ─────────────────────────────────────────────────────────────

/// Route one inbound server message to its subscription / pending mutation /
/// pending schedule call. Pure with respect to the socket (no I/O) so it is
/// unit-testable without a server. Pong freshness is tracked by the session's
/// select arm, not here.
pub(super) fn apply_server_message(
    inner: &Arc<ClientInner>,
    msg: ServerMessage,
    queues: &mut PendingQueues,
) {
    match msg {
        ServerMessage::QueryUpdate { .. } | ServerMessage::SubscribeErr { .. } => {
            on_query_update(inner, &mut queues.retries, msg);
        }
        ServerMessage::MutateOk { .. } | ServerMessage::MutateErr { .. } => {
            on_mutate_reply(inner, &mut queues.mutate, msg);
        }
        ServerMessage::ScheduleOk { .. }
        | ServerMessage::ScheduleErr { .. }
        | ServerMessage::ScheduleAck { .. }
        | ServerMessage::ListSchedulesOk { .. } => {
            on_schedule_reply(&mut queues.schedule, msg);
        }
        ServerMessage::StartWorkflowOk { .. }
        | ServerMessage::StartWorkflowErr { .. }
        | ServerMessage::WorkflowAck { .. }
        | ServerMessage::ListWorkflowsOk { .. } => {
            on_workflow_reply(&mut queues.workflow, msg);
        }
        ServerMessage::PresenceSnapshot { .. }
        | ServerMessage::PresenceErr { .. }
        | ServerMessage::PresenceDelta { .. } => {
            on_presence(inner, msg);
        }
        ServerMessage::FeedEvents { .. } | ServerMessage::FeedErr { .. } => {
            if let Some((feed_id, seq)) = feed::on_server_message(&inner.feeds, msg) {
                let _ = inner.cmd_tx.send(Cmd::FeedAck { feed_id, seq });
            }
        }
        // Pong is handled by the session loop; AuthOk/AuthErr arrive only at the
        // handshake, never mid-session. ProtocolErr is terminal: the server
        // closes the socket right after it, which ends the session loop.
        ServerMessage::Pong
        | ServerMessage::AuthOk { .. }
        | ServerMessage::AuthErr { .. }
        | ServerMessage::ProtocolErr { .. } => {}
    }
}

/// Route a `queryUpdate`/`subscribeErr` frame to its subscription's watch
/// channel, reconciling or dropping the shape as appropriate.
fn on_query_update(
    inner: &Arc<ClientInner>,
    retries: &mut Vec<(Instant, String)>,
    msg: ServerMessage,
) {
    match msg {
        ServerMessage::QueryUpdate { query_id, result } => {
            let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
            // No mutation may roll this subscription back past this value.
            for qids in maps.overlays.values_mut() {
                qids.remove(&query_id);
            }
            if let Some(sub) = maps
                .by_id
                .get(&query_id)
                .and_then(|key| maps.by_key.get(key))
            {
                sub.retries.store(0, Ordering::SeqCst);
                // Reconcile: the authoritative result supersedes any in-flight
                // overlay; record it as the new projection base.
                {
                    let mut opt = sub.optimistic.lock().unwrap_or_else(|p| p.into_inner());
                    opt.active = false;
                    opt.overlaid = None;
                    opt.server_last = Some(result.clone());
                }
                let _ = sub.tx.send(Snapshot::Value(Box::new(result)));
            }
        }
        ServerMessage::SubscribeErr { query_id, error } => {
            let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
            // A subscribe is a read, so these are worth sending again.
            if matches!(
                error.code,
                ErrorCode::RateLimited | ErrorCode::Internal | ErrorCode::Overloaded
            ) && let Some(sub) = maps.by_id.get(&query_id).and_then(|k| maps.by_key.get(k))
            {
                let attempt = sub.retries.fetch_add(1, Ordering::SeqCst);
                let due = Instant::now() + inner.config.backoff_for(attempt);
                retries.push((due, query_id));
                return;
            }
            end_subscription(&mut maps, &query_id, error);
        }
        _ => unreachable!("on_query_update called with a non-query message"),
    }
}

fn end_subscription(maps: &mut SubMaps, query_id: &str, error: RtDbError) {
    if let Some(key) = maps.by_id.remove(query_id)
        && let Some(sub) = maps.by_key.remove(&key)
    {
        let _ = sub.tx.send(Snapshot::Error(error));
    }
}

/// Fail whatever waits on a reply that strict decoding refused (a newer
/// server's error code or field). Unknown types and ids are ignored.
pub(super) fn apply_undecodable(inner: &Arc<ClientInner>, text: &str, queues: &mut PendingQueues) {
    let Ok(frame) = serde_json::from_str::<serde_json::Value>(text) else {
        return;
    };
    let field = |name: &str| frame.get(name).and_then(|v| v.as_str()).map(str::to_owned);
    let message = match frame.get("error").filter(|e| e.is_object()) {
        Some(error) => format!(
            "{}: {}",
            error["code"].as_str().unwrap_or_default(),
            error["message"].as_str().unwrap_or_default()
        ),
        None => "the reply could not be decoded; the call may have been applied".into(),
    };
    let error = RtDbError::new(ErrorCode::Internal, message);
    let msg = match frame.get("type").and_then(|v| v.as_str()) {
        Some("mutateOk" | "mutateErr") => {
            field("mutId").map(|mut_id| ServerMessage::MutateErr { mut_id, error })
        }
        Some("scheduleOk" | "scheduleErr" | "scheduleAck" | "listSchedulesOk") => {
            field("scheduleId").map(|schedule_id| ServerMessage::ScheduleErr { schedule_id, error })
        }
        Some("startWorkflowOk" | "startWorkflowErr" | "workflowAck" | "listWorkflowsOk") => {
            field("workflowId")
                .map(|workflow_id| ServerMessage::StartWorkflowErr { workflow_id, error })
        }
        Some("feedErr") => field("feedId").map(|feed_id| ServerMessage::FeedErr { feed_id, error }),
        // Routed as a `SubscribeErr` this would be retried.
        Some("subscribeErr") => {
            if let Some(query_id) = field("queryId") {
                let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
                end_subscription(&mut maps, &query_id, error);
            }
            None
        }
        _ => None,
    };
    if let Some(msg) = msg {
        apply_server_message(inner, msg, queues);
    }
}

/// Route a `mutateOk`/`mutateErr` frame to its pending caller, syncing the
/// optimistic-overlay reverse index for both outcomes.
fn on_mutate_reply(
    inner: &Arc<ClientInner>,
    pending: &mut HashMap<String, MutReply>,
    msg: ServerMessage,
) {
    match msg {
        ServerMessage::MutateOk { mut_id, results } => {
            if let Some(reply) = pending.remove(&mut_id) {
                let _ = reply.send(Ok(results));
            }
            // The server pushes before it replies, so an overlay that no
            // `QueryUpdate` cleared (a replayed key, a no-op write) will never
            // be reconciled.
            let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
            revert_overlays_for(&mut maps, &mut_id);
        }
        ServerMessage::MutateErr { mut_id, error } => {
            if let Some(reply) = pending.remove(&mut_id) {
                let _ = reply.send(Err(error));
            }
            let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
            revert_overlays_for(&mut maps, &mut_id);
        }
        _ => unreachable!("on_mutate_reply called with a non-mutate message"),
    }
}

/// Route a `scheduleOk`/`scheduleErr`/`scheduleAck`/`listSchedulesOk` frame to
/// its pending caller.
fn on_schedule_reply(pending: &mut HashMap<String, SchedReply>, msg: ServerMessage) {
    match msg {
        ServerMessage::ScheduleOk { schedule_id, id } => {
            if let Some(reply) = pending.remove(&schedule_id) {
                let _ = reply.send(Ok(ScheduleOutcome::Id(id)));
            }
        }
        ServerMessage::ScheduleErr { schedule_id, error } => {
            if let Some(reply) = pending.remove(&schedule_id) {
                let _ = reply.send(Err(error));
            }
        }
        ServerMessage::ScheduleAck {
            schedule_id,
            ok,
            error,
        } => {
            if let Some(reply) = pending.remove(&schedule_id) {
                if ok {
                    let _ = reply.send(Ok(ScheduleOutcome::Ack(true)));
                } else if let Some(error) = error {
                    let _ = reply.send(Err(error));
                } else {
                    // Bare ok:false = no such pending job (unknown or already
                    // terminal): a no-op, not a failure (workflow-ack parity).
                    let _ = reply.send(Ok(ScheduleOutcome::Ack(false)));
                }
            }
        }
        ServerMessage::ListSchedulesOk {
            schedule_id,
            schedules,
        } => {
            if let Some(reply) = pending.remove(&schedule_id) {
                let _ = reply.send(Ok(ScheduleOutcome::List(schedules)));
            }
        }
        _ => unreachable!("on_schedule_reply called with a non-schedule message"),
    }
}

/// Route a `startWorkflowOk`/`startWorkflowErr`/`workflowAck`/
/// `listWorkflowsOk` frame to its pending caller.
fn on_workflow_reply(pending: &mut HashMap<String, WfReply>, msg: ServerMessage) {
    match msg {
        ServerMessage::StartWorkflowOk { workflow_id, info } => {
            if let Some(reply) = pending.remove(&workflow_id) {
                let _ = reply.send(Ok(WorkflowOutcome::Info(info)));
            }
        }
        ServerMessage::StartWorkflowErr { workflow_id, error } => {
            // Also carries a failed `listWorkflows`' correlation id — the
            // frame vocabulary has no distinct list-error frame, so both the
            // start and list families reject through this arm.
            if let Some(reply) = pending.remove(&workflow_id) {
                let _ = reply.send(Err(error));
            }
        }
        ServerMessage::WorkflowAck {
            workflow_id,
            ok,
            error,
        } => {
            if let Some(reply) = pending.remove(&workflow_id) {
                if ok {
                    let _ = reply.send(Ok(WorkflowOutcome::Ack(true)));
                } else if let Some(error) = error {
                    let _ = reply.send(Err(error));
                } else {
                    // Bare ok:false = unknown/terminal run: a no-op, not a
                    // failure (ts-client and http parity).
                    let _ = reply.send(Ok(WorkflowOutcome::Ack(false)));
                }
            }
        }
        ServerMessage::ListWorkflowsOk {
            workflow_id,
            workflows,
        } => {
            if let Some(reply) = pending.remove(&workflow_id) {
                let _ = reply.send(Ok(WorkflowOutcome::List(workflows)));
            }
        }
        _ => unreachable!("on_workflow_reply called with a non-workflow message"),
    }
}

/// Route a `presenceSnapshot`/`presenceDelta`/`presenceErr` frame to its
/// room's watch channel. Deltas are folded into the room's current member
/// list (the watch channel's own value is the baseline) under per-room
/// `seq`-gap discipline: a stale duplicate is dropped, a gap discards the
/// baseline and queues a `Cmd::PresenceResync` so the session re-joins and
/// the server answers with a fresh full snapshot.
fn on_presence(inner: &Arc<ClientInner>, msg: ServerMessage) {
    match msg {
        ServerMessage::PresenceSnapshot { room, members } => {
            // Per-room fan-out, mirroring how QueryUpdate routes to a per-id
            // handler through the subs map. Anyone holding a Presence handle for
            // this room observes the new member list via its watch receiver.
            let maps = inner.presence.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(state) = maps.by_room.get(&room) {
                // Snapshots carry no `seq`, so the delta cursor restarts
                // blank: the first delta after this may carry any `seq`.
                *state.last_seq.lock().unwrap_or_else(|p| p.into_inner()) = None;
                state.confirmed.store(true, Ordering::SeqCst);
                state.refused.store(false, Ordering::SeqCst);
                *state.update_error.lock().unwrap_or_else(|p| p.into_inner()) = None;
                state.tx.send_replace(PresenceSnapshot::Members(members));
            }
        }
        ServerMessage::PresenceDelta {
            room,
            seq,
            joined,
            left,
            state_changed,
        } => {
            let maps = inner.presence.lock().unwrap_or_else(|p| p.into_inner());
            // A delta for a room this client never joined has no baseline to
            // fold into — ignore it (the same rule as a snapshot's routing).
            let Some(state) = maps.by_room.get(&room) else {
                return;
            };
            let baseline = match state.tx.borrow().clone() {
                PresenceSnapshot::Members(members) => members,
                // Pending (no snapshot yet) or Error (dead join): nothing to
                // diff against; the server's next full snapshot will resync.
                _ => return,
            };
            let mut last = state.last_seq.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(prev) = *last {
                if seq <= prev {
                    // Stale duplicate or already-applied delta: idempotent
                    // no-op, never re-applied onto the baseline.
                    return;
                }
                if seq > prev + 1 {
                    // GAP: a delta was missed, so the baseline can no longer
                    // be trusted. Discard the cursor (and, with the next
                    // snapshot, the stale list) and re-join: the server
                    // resets the room's caught-up flag on every join, so the
                    // next flush delivers a fresh full snapshot. Never apply
                    // a delta onto a stale baseline.
                    *last = None;
                    drop(last);
                    drop(maps);
                    let _ = inner
                        .cmd_tx
                        .send(Cmd::PresenceResync { room: room.clone() });
                    return;
                }
            }
            // Contiguous delta: fold joined/left/stateChanged into the
            // baseline, then publish the folded FULL list — the public
            // `Presence` surface stays "the room's member list" regardless
            // of which frame shape the server used.
            let mut members = baseline;
            for id in &left {
                members.retain(|m| &m.connection_id != id);
            }
            for member in joined.into_iter().chain(state_changed) {
                match members
                    .iter_mut()
                    .find(|m| m.connection_id == member.connection_id)
                {
                    Some(existing) => *existing = member,
                    None => members.push(member),
                }
            }
            *last = Some(seq);
            state.tx.send_replace(PresenceSnapshot::Members(members));
        }
        ServerMessage::PresenceErr { room, error } => {
            // Before the first snapshot the server may have refused the join,
            // or only a frame sent right behind it, so the room is just marked:
            // a snapshot clears the mark, and so does the next join, which is
            // sent again. Afterwards it refused one frame (a rate-limited
            // update, say): report it and keep folding the member list.
            let maps = inner.presence.lock().unwrap_or_else(|p| p.into_inner());
            for state in presence_err_rooms(&maps, &room, &error) {
                if state.confirmed.load(Ordering::SeqCst) {
                    *state.update_error.lock().unwrap_or_else(|p| p.into_inner()) =
                        Some(error.clone());
                    // Wake `changed()` without touching the member list.
                    state.tx.send_modify(|_| {});
                } else {
                    state.refused.store(true, Ordering::SeqCst);
                    state
                        .tx
                        .send_replace(PresenceSnapshot::Error(error.clone()));
                }
            }
        }
        _ => unreachable!("on_presence called with a non-presence message"),
    }
}

/// The rooms a `presenceErr` that echoes `echoed` answers. The server cuts an
/// oversize room name to its cap, so a join refused for its name is echoed
/// under a shorter one. A frame for a room that is not joined, or a name
/// refusal for one that is, answers every joined room without a snapshot on
/// this session whose name is longer and starts with the echo; with none, it
/// answers the room it names. Every other frame answers only that room.
fn presence_err_rooms<'a>(
    maps: &'a PresenceMaps,
    echoed: &str,
    error: &RtDbError,
) -> Vec<&'a Arc<PresenceRoomState>> {
    let named = maps.by_room.get(echoed);
    let name_refusal = error.code == ErrorCode::BadRequest && error.message == "invalid room name";
    if !echoed.is_empty() && (named.is_none() || name_refusal) {
        let longer: Vec<_> = maps
            .by_room
            .values()
            .filter(|state| {
                !state.confirmed.load(Ordering::SeqCst)
                    && state.room.len() > echoed.len()
                    && state.room.starts_with(echoed)
            })
            .collect();
        if !longer.is_empty() {
            return longer;
        }
    }
    named.into_iter().collect()
}

/// Decrement a shape's refcount, removing it from both maps if it hit zero.
/// Returns `true` only when this released the last handle.
pub(super) fn maybe_unsubscribe(inner: &Arc<ClientInner>, query_id: &str) -> bool {
    let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
    let Some(key) = maps.by_id.get(query_id).cloned() else {
        return false;
    };
    let Some(sub) = maps.by_key.get(&key) else {
        return false;
    };
    // fetch_sub returns the PREVIOUS value; reaching 1 → this is the last handle.
    let was_last = sub.refcount.fetch_sub(1, Ordering::SeqCst) == 1;
    if was_last {
        maps.by_key.remove(&key);
        maps.by_id.remove(query_id);
    }
    was_last
}

/// The `subscribe` frame for a retry that came due; `None` once the last handle
/// has dropped.
pub(super) fn retry_frame(inner: &ClientInner, query_id: &str) -> Option<ClientMessage> {
    let maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
    let sub = maps.by_key.get(maps.by_id.get(query_id)?)?;
    Some(ClientMessage::Subscribe {
        query_id: sub.query_id.clone(),
        query: Box::new(sub.query.clone()),
    })
}

/// Mirror ts's `applyOptimistic`: for each live subscription whose `server_last`
/// base value is known, project `txn` onto it; for each non-`Skip` projection,
/// push the overlaid value through the watch channel immediately (before the
/// server round-trip) and record its `query_id` under `mut_id` in `overlays`
/// so a later rollback can find it. Caller-side (in `RtDbClient::mutate`) so
/// subscribers in other tasks see the overlay before the caller awaits.
pub(super) fn apply_optimistic(inner: &ClientInner, mut_id: &str, txn: &Transaction) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
    let mut touched: Vec<String> = Vec::new();
    for sub in maps.by_key.values() {
        let mut opt = sub.optimistic.lock().unwrap_or_else(|p| p.into_inner());
        let base = if opt.active {
            &opt.overlaid
        } else {
            &opt.server_last
        };
        let Some(base) = base.clone() else {
            continue;
        };
        match project_optimistic_update(&sub.query, &base, txn, now) {
            OptimisticProjection::Overlaid(v) => {
                opt.active = true;
                opt.overlaid = Some(v.clone());
                let _ = sub.tx.send(Snapshot::Value(Box::new(v)));
                touched.push(sub.query_id.clone());
            }
            OptimisticProjection::Skip => {}
        }
    }
    if !touched.is_empty() {
        maps.overlays
            .insert(mut_id.to_string(), touched.into_iter().collect());
    }
}

/// Revert one subscription's overlay: if one is active and a `server_last` base
/// exists, push the base back through the watch channel and clear `active`. No
/// op when no overlay is active (e.g. a `QueryUpdate` already reconciled).
fn revert_overlay(maps: &SubMaps, query_id: &str) {
    if let Some(sub) = maps
        .by_id
        .get(query_id)
        .and_then(|key| maps.by_key.get(key))
    {
        let mut opt = sub.optimistic.lock().unwrap_or_else(|p| p.into_inner());
        if opt.active
            && let Some(base) = opt.server_last.clone()
        {
            opt.active = false;
            opt.overlaid = None;
            let _ = sub.tx.send(Snapshot::Value(Box::new(base)));
        }
    }
}

/// Reverse-index revert: drop `mut_id`'s entry from `overlays` and revert every
/// subscription it had overlaid. Called from `MutateOk`, `MutateErr` and the
/// reject paths.
fn revert_overlays_for(maps: &mut SubMaps, mut_id: &str) {
    if let Some(qids) = maps.overlays.remove(mut_id) {
        for qid in qids {
            revert_overlay(maps, &qid);
        }
    }
}

/// Reject every in-flight (sent, unacked) call. Queued (never-sent) calls are
/// left intact so they survive the reconnect — see [`reject_all`]. Each
/// rejected mutation's overlays are reverted (a sent-but-unacked mutate never
/// gets a `MutateOk`/`MutateErr`, so the rollback must happen here).
pub(super) fn reject_inflight(
    inner: &Arc<ClientInner>,
    queues: &mut PendingQueues,
    code: ErrorCode,
    reason: &str,
) {
    let err = RtDbError::new(code, reason);
    let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
    for (mut_id, reply) in queues.mutate.drain() {
        revert_overlays_for(&mut maps, &mut_id);
        let _ = reply.send(Err(err.clone()));
    }
    for (_, reply) in queues.schedule.drain() {
        let _ = reply.send(Err(err.clone()));
    }
    for (_, reply) in queues.workflow.drain() {
        let _ = reply.send(Err(err.clone()));
    }
}

/// Reject every call, in-flight and queued. Used when the queue cannot be sent:
/// a rejected credential or driver teardown.
pub(super) fn reject_all(
    inner: &Arc<ClientInner>,
    queues: &mut PendingQueues,
    code: ErrorCode,
    reason: &str,
) {
    reject_inflight(inner, queues, code, reason);
    let err = RtDbError::new(code, reason);
    // Queued mutates also had overlays applied (the apply hook runs in
    // `RtDbClient::mutate` before the driver even receives the command), so
    // revert them too.
    let mut maps = inner.subs.lock().unwrap_or_else(|p| p.into_inner());
    for cmd in queues.unsent.drain(..) {
        match cmd {
            Cmd::Mutate(q) => {
                revert_overlays_for(&mut maps, &q.mut_id);
                let _ = q.reply.send(Err(err.clone()));
            }
            Cmd::Schedule(q) => {
                let _ = q.reply.send(Err(err.clone()));
            }
            Cmd::Workflow(q) => {
                let _ = q.reply.send(Err(err.clone()));
            }
            _ => {}
        }
    }
}
