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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::ws::Outbound;
use tokio::sync::{Mutex, broadcast, watch};
use tokio::task::JoinHandle;

use crate::AppState;
use crate::auth::{Principal, authorize, authorize_table};
use crate::change_log::{self, ChangeRow};
use crate::error::{ErrorCode, RtDbError};
use crate::protocol::ServerMessage;

/// Ops per `feedEvents` frame.
const BATCH: i64 = 500;
/// Unacked ops allowed in flight before the sender pauses for a `feedAck`.
const WINDOW: i64 = 4 * BATCH;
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
            "cursor {cursor} is ahead of the log (head {}) — resync from 0",
            head.seq
        )));
    }
    let base = cursor;
    let mut sent_through = cursor;
    let mut confirmed = false;
    loop {
        // Backpressure: wait for the consumer to ack before sending more.
        while sent_through - (*ack_rx.borrow()).max(base) > WINDOW {
            if ack_rx.changed().await.is_err() {
                return Ok(());
            }
        }
        authorize(&state.pool, principal, db).await?;
        // Read BEFORE the page: every op <= head_now is then visible to the
        // page read, so a consumer may treat `head` as a safe resume cursor
        // when a (non-full) frame carries no ops.
        let head_now = change_log::head(&state.pool, db).await?;
        let page = if nothing_allowed {
            change_log::Page {
                ops: Vec::new(),
                min_seq: change_log::min_seq(&state.pool, db).await?,
            }
        } else {
            change_log::read_page_tables(&state.pool, db, cursor, &effective, BATCH).await?
        };
        if let Some(min) = page.min_seq
            && cursor + 1 < min
        {
            return Err(expired(format!(
                "cursor {cursor} predates the retention window (oldest retained seq {min}) — resync from 0"
            )));
        }
        let full = page.ops.len() as i64 == BATCH;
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
        // refused and foreign owners' rows are invisible. Fetch the schema only
        // for a scoped token; the shared helper omits ownerless-table ops and
        // ops whose post-image ownerField != scope (the HTTP twin is RT-291).
        let scoped_schema = if ctx.owner_scope.is_some() {
            Some(state.schemas.get(&state.pool, db).await?)
        } else {
            None
        };
        let ops: Vec<ChangeRow> = page
            .ops
            .into_iter()
            .filter(|op| authorize_table(&ctx, &op.table).is_ok())
            .filter(|op| {
                crate::http_api::changes::op_visible_to_owner_scope(
                    scoped_schema.as_deref(),
                    &ctx,
                    op,
                )
            })
            .collect();
        let ops_last = ops.last().map(|op| op.seq);
        // An empty frame lets the consumer resume from `head`, so a full page
        // filtered down to nothing must not stand in as the confirmation.
        if !ops.is_empty() || (!confirmed && !full) {
            let frame = ServerMessage::FeedEvents {
                feed_id: req.feed_id.clone(),
                feed_epoch: head_now.log_id,
                ops,
                head: head_now.seq,
            };
            if let Some(op) = ops_last {
                sent_through = op;
            }
            if !out_tx.send(frame) {
                return Ok(());
            }
            confirmed = true;
        }
        if let Some(last) = last {
            cursor = last;
        }
        if full {
            continue;
        }
        tokio::select! {
            r = wake.recv() => {
                if matches!(r, Err(broadcast::error::RecvError::Closed)) {
                    tokio::time::sleep(POLL).await;
                }
            }
            _ = tokio::time::sleep(POLL) => {}
        }
    }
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
