//! WebSocket push channel over the durable change feed (`feedSubscribe`).
//!
//! The channel reads straight from the durable `changes` log (the same rows
//! `GET /api/db/{db}/changes` serves), NOT from the in-memory op-feed ring:
//! the ring is per-process, lossy, and resets on restart, so it cannot honor a
//! resume cursor. The op-feed broadcast is used only as a wake-up signal (it
//! also carries peer-replica writes under `RTDB_MULTI_INSTANCE`), with a
//! one-second poll as the backstop. Replay is therefore bounded by the log's
//! retention window (`RTDB_CHANGE_LOG_MAX_ROWS`); a cursor outside it is a
//! typed `CURSOR_EXPIRED`, identical to the HTTP feed.
//!
//! Delivery is at-least-once: batches are sent oldest-first and the cursor is
//! never rolled back, but a reconnecting consumer resumes from its last
//! *processed* seq, so ops it received but never acked replay. Dedupe on
//! `(feedEpoch, seq)`. The channel is read-side only: no write path.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use crate::ws::{MAX_OUT_BYTES, Outbound};
use tokio::sync::{Mutex, broadcast, watch};
use tokio::task::JoinHandle;

use crate::AppState;
use crate::auth::{Principal, authorize, authorize_table};
use crate::change_log::{self, ChangeRow};
use crate::error::{ErrorCode, RtDbError};
use crate::op_feed::OpEvent;
use crate::protocol::ServerMessage;

/// Most ops per `feedEvents` frame.
const BATCH: i64 = 500;
/// Unacked ops allowed in flight before the sender pauses for a `feedAck`.
const WINDOW: i64 = 4 * BATCH;
/// Op bytes per `feedEvents` frame, under the 1 MiB message limit some
/// WebSocket libraries default to. A larger op travels alone.
const FRAME_BYTES: usize = 768 * 1024;
/// Unacked op bytes allowed in flight before the sender pauses. Live queries
/// share the connection's `MAX_OUT_BYTES`, so this stays well under it.
const WINDOW_BYTES: usize = 4 * 1024 * 1024;
/// An op larger than this is sent with `doc: null`, which consumers already
/// resolve by re-fetching the id; its body would close the connection.
const MAX_OP_BYTES: usize = MAX_OUT_BYTES / 2;
/// Backstop poll when no op-feed wake-up arrives.
const POLL: Duration = Duration::from_secs(1);

pub(crate) struct FeedHandle {
    ack: watch::Sender<i64>,
    task: JoinHandle<()>,
}

/// Per-connection registry of live feeds, keyed by `feedId`.
pub(crate) type Feeds = Arc<Mutex<HashMap<String, FeedHandle>>>;

pub(crate) fn new_registry() -> Feeds {
    Arc::new(Mutex::new(HashMap::new()))
}

/// Stops every feed of a closing connection.
pub(crate) async fn shutdown(feeds: &Feeds) {
    for (_, handle) in feeds.lock().await.drain() {
        handle.task.abort();
    }
}

pub(crate) async fn unsubscribe(feeds: &Feeds, feed_id: &str) {
    if let Some(handle) = feeds.lock().await.remove(feed_id) {
        handle.task.abort();
    }
}

pub(crate) async fn ack(feeds: &Feeds, feed_id: &str, seq: i64) {
    if let Some(handle) = feeds.lock().await.get(feed_id) {
        handle.ack.send_if_modified(|cur| {
            if seq > *cur {
                *cur = seq;
                true
            } else {
                false
            }
        });
    }
}

pub(crate) struct Subscribe {
    pub feed_id: String,
    pub since: Option<i64>,
    pub feed_epoch: Option<String>,
    pub tables: Vec<String>,
}

/// Starts (or restarts) one feed. Machine tokens only, like the HTTP feed.
pub(crate) async fn subscribe(
    feeds: &Feeds,
    state: &Arc<AppState>,
    principal: &Principal,
    db: &str,
    out_tx: &Arc<Outbound>,
    req: Subscribe,
) {
    let Principal::Machine { .. } = principal else {
        let _ = out_tx.send(ServerMessage::FeedErr {
            feed_id: req.feed_id,
            error: RtDbError::forbidden("change feed requires a machine token"),
        });
        return;
    };
    let (ack_tx, ack_rx) = watch::channel(i64::MIN);
    let feed_id = req.feed_id.clone();
    let task = tokio::spawn(run_feed(
        state.clone(),
        principal.clone(),
        db.to_string(),
        out_tx.clone(),
        ack_rx,
        req,
    ));
    let old = feeds
        .lock()
        .await
        .insert(feed_id, FeedHandle { ack: ack_tx, task });
    if let Some(old) = old {
        old.task.abort();
    }
}

fn expired(msg: String) -> RtDbError {
    RtDbError::new(ErrorCode::CursorExpired, msg)
}

async fn run_feed(
    state: Arc<AppState>,
    principal: Principal,
    db: String,
    out_tx: Arc<Outbound>,
    ack_rx: watch::Receiver<i64>,
    req: Subscribe,
) {
    let feed_id = req.feed_id.clone();
    if let Err(error) = stream(&state, &principal, &db, &out_tx, ack_rx, req).await {
        let _ = out_tx.send(ServerMessage::FeedErr { feed_id, error });
    }
}

async fn stream(
    state: &Arc<AppState>,
    principal: &Principal,
    db: &str,
    out_tx: &Arc<Outbound>,
    mut ack_rx: watch::Receiver<i64>,
    req: Subscribe,
) -> Result<(), RtDbError> {
    // RT-076: the effective table set is recomputed against the LIVE token
    // allowlist every batch — the loop re-reads it after each page read, the
    // same live allowlist the /sync path reads after `authorize`, so a
    // `PATCH /admin/token` scope change applies to an open feed without a
    // reconnect. This first read only seeds the first page query.
    let requested = req.tables.clone();
    let mut ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
    let mut effective = effective_tables(&ctx, &requested);
    let mut nothing_allowed = !requested.is_empty() && effective.is_empty();
    // Whether the feed's requested tables were ever in scope. A feed opened on
    // tables it cannot see is documented to yield no ops (README, pushed change
    // feed), so only a feed that was delivering may be ended when its scope is
    // later removed entirely.
    let mut ever_allowed = !nothing_allowed;

    change_log::ensure_table_cached(&state.pool, db).await?;
    let mut wake = state.realtime.op_feed.subscribe();
    let head = change_log::head(&state.pool, db).await?;
    if let Some(epoch) = &req.feed_epoch
        && *epoch != head.log_id
    {
        return Err(expired(format!(
            "feedEpoch {epoch} does not match the log ({}) — the database was replaced; resync",
            head.log_id
        )));
    }
    let mut cursor = req.since.unwrap_or(head.seq);
    if cursor > head.seq {
        return Err(expired(format!(
            "cursor {cursor} is ahead of the log (head {}) — resync by snapshot, subscribing without since",
            head.seq
        )));
    }
    let base = cursor;
    // The newest position the consumer was told, which is where it resumes.
    let mut told = cursor;
    let mut confirmed = false;
    // `(last seq, bytes, op count)` of each unacked frame.
    let mut in_flight: VecDeque<(i64, usize, i64)> = VecDeque::new();
    loop {
        // Backpressure: wait for the consumer to ack before sending more.
        let unacked = loop {
            let acked = (*ack_rx.borrow()).max(base);
            while in_flight.front().is_some_and(|(seq, ..)| *seq <= acked) {
                in_flight.pop_front();
            }
            let bytes: usize = in_flight.iter().map(|(_, bytes, _)| bytes).sum();
            let ops: i64 = in_flight.iter().map(|(.., ops)| ops).sum();
            if ops < WINDOW && bytes < WINDOW_BYTES {
                break ops;
            }
            if ack_rx.changed().await.is_err() {
                return Ok(());
            }
        };
        authorize(&state.pool, principal, db).await?;
        // Read BEFORE the page: every op <= head_now is then visible to the
        // page read, so a consumer may treat `head` as a safe resume cursor
        // when a (non-full) frame carries no ops.
        let head_now = change_log::head(&state.pool, db).await?;
        let page = if nothing_allowed {
            change_log::Page {
                ops: Vec::new(),
                min_seq: change_log::min_seq(&state.pool, db).await?,
                more: false,
            }
        } else {
            let limit = BATCH.min(WINDOW - unacked);
            change_log::read_page_tables(&state.pool, db, cursor, &effective, limit, FRAME_BYTES)
                .await?
        };
        if let Some(min) = page.min_seq
            && cursor + 1 < min
        {
            return Err(expired(format!(
                "cursor {cursor} predates the retention window (oldest retained seq {min}) — resync: subscribe without since to read head, snapshot by query, then apply the ops after head"
            )));
        }
        let full = page.more;
        let (page_tables, page_blocked) = (effective.clone(), nothing_allowed);
        let last = page.ops.last().map(|op| op.seq);
        // RT-076: re-read the allowlist AFTER the page read, so any op still in
        // the page was committed before this read and a narrowing that
        // committed before it still filters the page. A feed whose requested
        // tables become fully out of scope mid-stream is ended with feedErr
        // FORBIDDEN (the consumer must not be left guessing why ops stopped);
        // a feed opened on already-forbidden tables stays silent.
        ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
        effective = effective_tables(&ctx, &requested);
        nothing_allowed = !requested.is_empty() && effective.is_empty();
        if !nothing_allowed {
            ever_allowed = true;
        }
        if nothing_allowed && ever_allowed {
            return Err(RtDbError::forbidden(
                "token is no longer scoped for this feed's tables",
            ));
        }
        // PA-008 (RT-294): an owner-scoped token sees the WS durable feed
        // through the same owner lens as /api/query — ownerless tables are
        // refused and foreign owners' rows are invisible. `scope_change_row`
        // decides per op (the HTTP twin is RT-291).
        let scoped_schema = crate::http_api::changes::scope_schema(&state.pool, db, &ctx).await?;
        let mut ops: Vec<ChangeRow> = page
            .ops
            .into_iter()
            .filter(|op| authorize_table(&ctx, &op.table).is_ok())
            .filter_map(|op| {
                crate::http_api::changes::scope_change_row(scoped_schema.as_ref(), &ctx, op)
            })
            .collect();
        let (bytes, truncated) = fit_frame(&mut ops);
        let ops_last = ops.last().map(|op| op.seq);
        // An empty frame lets the consumer resume from `head`, so a full page
        // filtered down to nothing must not stand in as the confirmation.
        if !ops.is_empty() || (!confirmed && !full) {
            let head = last.map_or(head_now.seq, |seq| head_now.seq.max(seq));
            told = told.max(ops_last.unwrap_or(head));
            let frame = ServerMessage::FeedEvents {
                feed_id: req.feed_id.clone(),
                feed_epoch: head_now.log_id.clone(),
                ops,
                head,
            };
            if let ServerMessage::FeedEvents { ops, .. } = &frame
                && let Some(op) = ops_last
            {
                in_flight.push_back((op, bytes, ops.len() as i64));
            }
            if !out_tx.send(frame) {
                return Ok(());
            }
            confirmed = true;
        }
        // A truncated frame resumes after the last op it carried.
        if let Some(seq) = if truncated { ops_last } else { last } {
            cursor = seq;
        }
        if full || truncated {
            continue;
        }
        // The log was read to `head_now` for this table set, so a quiet
        // feed's cursor moves with it and a trim cannot overtake it. Not when
        // the set changed: a newly added table's ops were not looked for.
        if !page_blocked && !nothing_allowed && page_tables == effective {
            cursor = cursor.max(head_now.seq);
            // The consumer's own cursor moves only on what it receives, so
            // tell it this one before a trim can reach the older position.
            // Carries no ops, so nothing to ack.
            if cursor - told >= BATCH {
                let frame = ServerMessage::FeedEvents {
                    feed_id: req.feed_id.clone(),
                    feed_epoch: head_now.log_id.clone(),
                    ops: Vec::new(),
                    head: cursor,
                };
                if !out_tx.send(frame) {
                    return Ok(());
                }
                told = cursor;
            }
        }
        wait_for_wake(&mut wake, db, POLL).await;
    }
}

/// Waits until this feed should read the log again: an event of its database, a
/// lagged receiver, or the end of `poll`. Other databases' events are skipped
/// without restarting the timer, so the backstop poll keeps its period. The
/// receiver is drained before returning, so one page read answers a burst
/// (events are published after commit, so that read sees their ops).
async fn wait_for_wake(wake: &mut broadcast::Receiver<OpEvent>, db: &str, poll: Duration) {
    let sleep = tokio::time::sleep(poll);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            r = wake.recv() => match r {
                Ok(event) if event.db != db => {}
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => break,
                Err(broadcast::error::RecvError::Closed) => {
                    sleep.await;
                    break;
                }
            },
            _ = &mut sleep => break,
        }
    }
    while !matches!(
        wake.try_recv(),
        Err(broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed)
    ) {}
}

/// Cuts `ops` to the leading run that fits one frame, always keeping the
/// first, and returns its size and whether anything was cut (RT-622).
fn fit_frame(ops: &mut Vec<ChangeRow>) -> (usize, bool) {
    let mut total = 0;
    let mut keep = 0;
    for op in ops.iter_mut() {
        let mut size = wire_len(op);
        if size > MAX_OP_BYTES {
            tracing::warn!(
                table = %op.table, doc_id = %op.doc_id, seq = op.seq, bytes = size,
                "change feed op too large for a frame; sending it without its document"
            );
            op.doc = None;
            size = wire_len(op);
        }
        if keep > 0 && total + size > FRAME_BYTES {
            break;
        }
        total += size;
        keep += 1;
    }
    let truncated = keep < ops.len();
    ops.truncate(keep);
    (total, truncated)
}

fn wire_len(op: &ChangeRow) -> usize {
    serde_json::to_vec(op).map_or(0, |json| json.len())
}

/// RT-076: requested filter intersected with the token's allowlist; a request
/// naming only forbidden tables must not widen to "all tables". An empty
/// result means either "no tables requested, unrestricted token" (the feed
/// reads every table) or "requested tables all forbidden" (`nothing_allowed`).
fn effective_tables(ctx: &crate::auth::PrincipalCtx, requested: &[String]) -> Vec<String> {
    match (&ctx.tables, requested.is_empty()) {
        (Some(list), true) if !list.is_empty() => list.clone(),
        (Some(list), false) if !list.is_empty() => requested
            .iter()
            .filter(|t| list.contains(t))
            .cloned()
            .collect(),
        _ => requested.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::op_feed::OpFeed;
    use crate::txn::{DocOp, OpKind};

    const NEVER: Duration = Duration::from_secs(3600);

    async fn publish(feed: &OpFeed, db: &str, count: usize) {
        for i in 0..count {
            let op = DocOp {
                table: "t".to_string(),
                id: i.to_string(),
                kind: OpKind::Delete,
            };
            feed.publish(db, None, std::slice::from_ref(&op)).await;
        }
    }

    #[tokio::test]
    async fn only_this_databases_events_wake_a_feed_and_a_burst_wakes_once() {
        let feed = OpFeed::new(64, 64);
        let mut wake = feed.subscribe();
        {
            let waiting = wait_for_wake(&mut wake, "mine", NEVER);
            tokio::pin!(waiting);
            publish(&feed, "other", 3).await;
            assert!(futures::poll!(&mut waiting).is_pending());
            publish(&feed, "mine", 3).await;
            assert!(futures::poll!(&mut waiting).is_ready());
        }
        assert!(wake.try_recv().is_err(), "the burst is drained");
    }

    #[tokio::test]
    async fn a_lagged_receiver_wakes_and_is_drained() {
        let feed = OpFeed::new(4, 64);
        let mut wake = feed.subscribe();
        publish(&feed, "other", 20).await;
        wait_for_wake(&mut wake, "mine", NEVER).await;
        assert!(wake.try_recv().is_err());
    }
}
