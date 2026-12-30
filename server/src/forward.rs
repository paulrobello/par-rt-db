//! Stage 4c — forward non-owner writes to the committer lease owner over
//! pg_notify (ENH-022; docs/superpowers/specs/
//! 2026-08-22-multi-instance-stage4-design.md, Part A "Non-owners").
//!
//! With the Stage 4 ownership lease, a write arriving at a replica that does
//! NOT own the database used to reply CONFLICT ("writes must reach the owning
//! replica"). Stage 4c is that last mile: the non-owner broadcasts the write
//! over NOTIFY, the owner (and only the owner) executes it inside its own
//! committer turn and notifies the reply back, and the non-owner returns the
//! owner's outcome to its client. If no owner responds within
//! `RTDB_FORWARD_TIMEOUT_MS`, the non-owner attempts the lease takeover
//! itself (in `committer.rs`) — the acquire path is the failover path.
//!
//! ## Channel layout
//!
//! - `rtdb_write_fwd`: request broadcast. Every replica LISTENs. Each payload
//!   names its origin instance; the origin skips its own request (it is a
//!   non-owner by construction), and every replica that does not hold `db`'s
//!   ownership lease drops it silently. Only the owner executes + replies, so
//!   a fleet of N replicas produces exactly one execution per forwarded write.
//! - `rtdb_write_replies`: reply broadcast. Payloads name their target
//!   instance; only the target resolves the pending oneshot.
//!
//! ## The spool (ARC-002)
//!
//! A `pg_notify` payload is capped at 8000 bytes and Postgres rejects anything
//! larger, so neither channel carries the body: both carry a 36-byte row id
//! into `rtdb_auth.forward_queue`, and the request/reply JSON lives in that
//! table's `payload json` column. A request row is read by every replica (the
//! lease on `request.db` decides who acts) and deleted by the one that
//! executed; a reply row is claimed with an atomic `DELETE … RETURNING` that
//! doubles as the target filter. `run_forward_sweeper` reclaims anything left
//! behind by a crashed consumer. The request/reply wire structs are unchanged
//! — only the transport moved.
//!
//! ## Trust and authz
//!
//! The principal that authorized the write on the origin replica travels in
//! the payload (`PrincipalCtx`); the owner re-uses it verbatim, exactly as
//! the design specifies. NOTIFY is only writable by sessions with Postgres
//! credentials — the same trust domain as the database itself — so a peer
//! that can forge a forwarded write can already write the tables directly.
//! Rate limits stay checked at the origin (the client-facing edge); the
//! owner's committer enforces quotas inside its turn as always.
//!
//! Host-capability rollout requires ALL replicas (including every possible
//! lease owner) to run host-policy enforcement BEFORE minting or accepting
//! restricted credentials. Older owners ignore unknown PrincipalCtx fields and
//! would execute as legacy bypass. There is deliberately no version negotiation.
//! Updated owners deserialize `host_capability` and enforce it in execute_txn.
//! `owner_scope` and `insert_values` carry the same requirement: an owner that
//! predates either field runs the write without that restriction.
//!
//! ## Gating
//!
//! The listener task is spawned only under `RTDB_MULTI_INSTANCE`, and the
//! origin-side forward path only engages for a write submitted against a
//! SHADOW committer (a non-owner). A single-instance deploy never touches
//! either channel.

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::PgNotification;
use tokio::sync::{Mutex, Semaphore, oneshot};

use crate::auth::PrincipalCtx;
use crate::committer::{CommitterRequest, Committers};
use crate::error::RtDbError;
use crate::migrate::MigrateRequest;
use crate::schema::SchemaDef;
use crate::txn::Transaction;

/// NOTIFY channel for forwarded write requests. Fixed across every instance —
/// all replicas LISTEN; only the lease owner acts.
pub const WRITE_FORWARD_CHANNEL: &str = "rtdb_write_fwd";

/// NOTIFY channel for forwarded-write replies. Fixed across every instance;
/// payloads carry the target instance id and non-targets skip them.
pub const WRITE_REPLY_CHANNEL: &str = "rtdb_write_replies";

/// Hard ceiling on a spooled forward payload (ARC-002). Postgres would happily
/// take far more into a `jsonb` column, but a forwarded write this large is a
/// client bug rather than a workload — reject it at the edge instead of
/// pushing tens of megabytes through the fleet's shared Postgres.
const MAX_FORWARD_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

/// Insert one spool row. `target` is the instance the row is addressed to, or
/// `""` for a broadcast (every request is a broadcast; only the lease owner
/// acts on it).
async fn spool_insert(
    pool: &PgPool,
    id: uuid::Uuid,
    kind: &str,
    target: &str,
    payload_json: &str,
) -> Result<(), RtDbError> {
    sqlx::query(
        "INSERT INTO rtdb_auth.forward_queue (id, kind, target, payload) \
         VALUES ($1::uuid, $2, $3, $4::json)",
    )
    .bind(id.to_string())
    .bind(kind)
    .bind(target)
    .bind(payload_json)
    .execute(pool)
    .await
    .map_err(|e| {
        tracing::warn!(error = %e, kind, "forward: spool insert failed");
        RtDbError::internal("failed to spool forwarded write")
    })?;
    Ok(())
}

/// Delete one spool row by id. Best-effort: the sweeper is the backstop.
async fn spool_delete(pool: &PgPool, id: uuid::Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM rtdb_auth.forward_queue WHERE id = $1::uuid")
        .bind(id.to_string())
        .execute(pool)
        .await
        .map(|_| ())
}

/// Spool a broadcast row (no single addressee) and return its id for the
/// NOTIFY payload. Shared by forwarded requests and ARC-001 write sets: both
/// are read by every replica, so neither can be claimed with a delete.
pub(crate) async fn spool_broadcast(
    pool: &PgPool,
    kind: &str,
    payload_json: &str,
) -> Result<uuid::Uuid, RtDbError> {
    let id = uuid::Uuid::now_v7();
    spool_insert(pool, id, kind, "", payload_json).await?;
    Ok(id)
}

/// Load a spooled broadcast body without consuming it. `None` means the row is
/// already gone: its consumer deleted it, or the sweeper reclaimed it.
pub(crate) async fn spool_load_broadcast(
    pool: &PgPool,
    id: uuid::Uuid,
    kind: &str,
) -> Option<String> {
    sqlx::query_scalar::<_, String>(
        "SELECT payload::text FROM rtdb_auth.forward_queue WHERE id = $1::uuid AND kind = $2",
    )
    .bind(id.to_string())
    .bind(kind)
    .fetch_optional(pool)
    .await
    .unwrap_or_else(|e| {
        tracing::warn!(error = %e, kind, "forward: spool broadcast load failed");
        None
    })
}

/// Load a spooled request body. Every replica reads it (the payload names the
/// database whose lease decides who executes), so this does NOT delete —
/// only the executing owner deletes, after it has replied.
async fn spool_load_request(pool: &PgPool, id: uuid::Uuid) -> Option<ForwardRequest> {
    let row = spool_load_broadcast(pool, id, "request").await?;
    match decode_request(&row) {
        Ok(req) => Some(req),
        Err(e) => {
            tracing::warn!(error = %e, "forward: spooled request failed to decode; skipping");
            None
        }
    }
}

/// Decodes the envelope and its write apart. The envelope puts the write deeper
/// than it was in the client's body, so one pass could hit serde_json's nesting
/// limit on a write the owner accepts; the second parse starts a new count.
fn decode_request(row: &str) -> Result<ForwardRequest, serde_json::Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Envelope {
        request_id: String,
        origin: String,
        db: String,
        write: Box<serde_json::value::RawValue>,
    }
    let envelope: Envelope = serde_json::from_str(row)?;
    Ok(ForwardRequest {
        request_id: envelope.request_id,
        origin: envelope.origin,
        db: envelope.db,
        write: serde_json::from_str(envelope.write.get())?,
    })
}

/// Claim a spooled reply addressed to `target`. The `DELETE … RETURNING` makes
/// the claim atomic, so a non-target replica gets `None` in one round trip and
/// the target can never process the same reply twice.
async fn spool_claim_reply(pool: &PgPool, id: uuid::Uuid, target: &str) -> Option<ForwardReply> {
    let row = sqlx::query_scalar::<_, String>(
        "DELETE FROM rtdb_auth.forward_queue \
         WHERE id = $1::uuid AND kind = 'reply' AND target = $2 RETURNING payload::text",
    )
    .bind(id.to_string())
    .bind(target)
    .fetch_optional(pool)
    .await
    .unwrap_or_else(|e| {
        tracing::warn!(error = %e, "forward: spool reply claim failed");
        None
    })?;
    match serde_json::from_str::<ForwardReply>(&row) {
        Ok(reply) => Some(reply),
        Err(e) => {
            tracing::warn!(error = %e, "forward: spooled reply failed to decode; skipping");
            None
        }
    }
}

/// One forwarded write request. `origin` tags the sending replica (the
/// origin's own listener skips it); `request_id` correlates the reply.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForwardRequest {
    pub request_id: String,
    pub origin: String,
    pub db: String,
    pub write: ForwardWrite,
}

/// The write itself — one variant per reply-carrying committer write arm.
/// Fire-and-forget arms (scheduler/reaper/workflow) only ever originate from
/// an owner's own pollers, so they never need forwarding. Every field type is
/// the same serde type the client wire already uses, so replicas running the
/// same build agree byte-for-byte.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ForwardWrite {
    Mutate {
        idempotency_key: Option<String>,
        txn: Transaction,
        principal: Box<PrincipalCtx>,
        admission_epoch: Option<i64>,
    },
    Migrate {
        request: MigrateRequest,
    },
    PushSchema {
        schema: SchemaDef,
    },
    MergeUsers {
        anon_id: String,
        real_id: String,
    },
    RestoreSchema {
        target_version: i64,
    },
    Purge {
        table: String,
        filter: Option<crate::query::FilterExpr>,
        limit: u32,
        confirm: Option<String>,
        /// The origin's admission epoch, carried verbatim: the owner must
        /// evaluate the purge against the epoch the request was admitted
        /// under, not one re-read at forward time (a fence bump between the
        /// two must reject the write, not silently re-admit it).
        admission_epoch: i64,
    },
    /// The id freeze of a bulk delete. Principal and admission epoch travel
    /// verbatim, as for `Purge`.
    BulkDeleteStart {
        table: String,
        filter: Option<crate::query::FilterExpr>,
        principal: Box<PrincipalCtx>,
        id_cap: usize,
        admission_epoch: i64,
    },
    BulkDeleteChunk {
        table: String,
        ids: Vec<String>,
        principal: Box<PrincipalCtx>,
        admission_epoch: i64,
    },
}

/// The owner's outcome for a forwarded write. Exactly one of `ok` / `error`
/// is set: `ok` carries the arm's concrete result serialized (the origin
/// deserializes it back into the arm's type); `error` carries the owner's
/// `RtDbError` verbatim — a genuine execution failure, since "not the owner"
/// never produces a reply at all (the request is dropped and the origin
/// times out into takeover). Explicit fields rather than a `Result` type:
/// serde externally tags `Result` as `{"Ok": …}` / `{"Err": …}`, and the
/// explicit shape keeps the wire self-describing across replica versions.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForwardReply {
    pub request_id: String,
    pub target: String,
    pub ok: Option<serde_json::Value>,
    pub error: Option<RtDbError>,
}

impl ForwardReply {
    /// Build a successful reply carrying the arm's serialized result.
    fn success(request_id: String, target: String, value: serde_json::Value) -> Self {
        Self {
            request_id,
            target,
            ok: Some(value),
            error: None,
        }
    }

    /// Build a failed reply carrying the owner's error verbatim.
    fn failure(request_id: String, target: String, error: RtDbError) -> Self {
        Self {
            request_id,
            target,
            ok: None,
            error: Some(error),
        }
    }

    /// The reply as the origin's submit path consumes it.
    fn outcome(&self) -> Result<serde_json::Value, RtDbError> {
        match (&self.ok, &self.error) {
            (Some(value), None) => Ok(value.clone()),
            (None, Some(err)) => Err(err.clone()),
            _ => Err(RtDbError::internal(
                "forwarded reply carried both ok and error (wire corruption)",
            )),
        }
    }
}

/// Why a forward attempt produced no reply. Both variants route the origin
/// into the takeover path — either nobody was notified, or nobody answered.
#[derive(Debug)]
pub enum ForwardFail {
    /// The `pg_notify` itself failed (Postgres unreachable) — no owner was
    /// told about the write.
    Notify(RtDbError),
    /// No owner replied before `RTDB_FORWARD_TIMEOUT_MS` elapsed. Either the
    /// owner died between the origin's last observation and now, or it is
    /// alive but too slow to answer; the takeover attempt distinguishes the
    /// two (a live owner's lease makes the acquire fail, and the write
    /// surfaces as CONFLICT to the client instead of hanging).
    Timeout,
}

/// Origin-side half of Stage 4c: registers pending requests, broadcasts them,
/// and resolves replies (delivered by [`run_forward_listener`]) back to the
/// waiting submitter. Shared between `Committers` (the submitter) and the
/// listener task via `Arc`.
pub struct Forwarder {
    pool: PgPool,
    instance_id: String,
    timeout: std::time::Duration,
    pending: Mutex<HashMap<String, oneshot::Sender<ForwardReply>>>,
    /// ENH-029 chaos hook (test-support only): when true, this replica
    /// silently drops forward replies (both incoming replies never resolve
    /// the pending oneshot, and replies it would publish as owner are skipped).
    #[cfg(any(test, feature = "test-support"))]
    drop_replies: std::sync::atomic::AtomicBool,
    /// ENH-029 chaos hook (test-support only): when Some(d), this replica's
    /// forward listener sleeps d before handling each notification.
    #[cfg(any(test, feature = "test-support"))]
    delay_listener: std::sync::Mutex<Option<std::time::Duration>>,
}

impl Forwarder {
    pub fn new(pool: PgPool, instance_id: String, timeout: std::time::Duration) -> Arc<Self> {
        Arc::new(Self {
            pool,
            instance_id,
            timeout,
            pending: Mutex::new(HashMap::new()),
            #[cfg(any(test, feature = "test-support"))]
            drop_replies: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-support"))]
            delay_listener: std::sync::Mutex::new(None),
        })
    }

    /// Broadcast `write` for `db` and wait for the owner's reply. The caller
    /// (the non-owner's submit path) handles [`ForwardFail`] by attempting
    /// the lease takeover.
    pub async fn forward(
        &self,
        db: &str,
        write: ForwardWrite,
    ) -> Result<Result<serde_json::Value, RtDbError>, ForwardFail> {
        let row_id = uuid::Uuid::now_v7();
        let request_id = row_id.simple().to_string();
        let payload = ForwardRequest {
            request_id: request_id.clone(),
            origin: self.instance_id.clone(),
            db: db.to_string(),
            write,
        };
        // Every field is a plain serde type; this cannot fail in practice.
        let payload_json = serde_json::to_string(&payload).map_err(|e| {
            tracing::error!(error = %e, "failed to serialize forwarded write");
            ForwardFail::Notify(RtDbError::internal("failed to serialize forwarded write"))
        })?;
        if payload_json.len() > MAX_FORWARD_PAYLOAD_BYTES {
            return Err(ForwardFail::Notify(RtDbError::bad_request(
                "forwarded write too large",
            )));
        }
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(request_id.clone(), tx);
        // ARC-002: spool the body, notify only the row id. The NOTIFY payload
        // is a 36-byte uuid, comfortably inside Postgres's 8000-byte cap, and
        // the spooled row also survives a listener reconnect that would have
        // dropped an in-flight NOTIFY.
        if let Err(e) = spool_insert(&self.pool, row_id, "request", "", &payload_json).await {
            self.pending.lock().await.remove(&request_id);
            return Err(ForwardFail::Notify(e));
        }
        if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
            .bind(WRITE_FORWARD_CHANNEL)
            .bind(row_id.to_string())
            .execute(&self.pool)
            .await
        {
            self.pending.lock().await.remove(&request_id);
            let _ = spool_delete(&self.pool, row_id).await;
            tracing::error!(error = %e, "forward pg_notify failed");
            return Err(ForwardFail::Notify(RtDbError::internal(
                "forward pg_notify failed",
            )));
        }
        let reply = tokio::time::timeout(self.timeout, rx).await;
        match reply {
            Ok(Ok(reply)) => Ok(reply.outcome()),
            // The sender is only dropped by the reply path, which always
            // sends before dropping — treat a closed channel like a timeout.
            Ok(Err(_)) => Err(ForwardFail::Timeout),
            Err(_) => {
                self.pending.lock().await.remove(&request_id);
                Err(ForwardFail::Timeout)
            }
        }
    }

    /// Resolve a pending request's oneshot with `reply`. A missing entry is a
    /// late reply racing the origin's timeout — the submitter already moved
    /// on to takeover, so drop it (logged) rather than erroring.
    pub async fn handle_reply(&self, reply: ForwardReply) {
        #[cfg(any(test, feature = "test-support"))]
        if self.drop_replies_enabled() {
            tracing::debug!(
                request_id = %reply.request_id,
                "chaos: drop_replies enabled; dropping claimed forward reply"
            );
            return;
        }
        let mut pending = self.pending.lock().await;
        if let Some(tx) = pending.remove(&reply.request_id) {
            let _ = tx.send(reply);
        } else {
            tracing::debug!(
                request_id = %reply.request_id,
                "forward reply arrived after the origin timed out; dropped"
            );
        }
    }
}

/// ENH-029: Gated chaos methods.
#[cfg(any(test, feature = "test-support"))]
impl Forwarder {
    pub fn set_drop_replies(&self, on: bool) {
        self.drop_replies
            .store(on, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn drop_replies_enabled(&self) -> bool {
        self.drop_replies.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn set_delay_listener(&self, delay: Option<std::time::Duration>) {
        *self
            .delay_listener
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = delay;
    }

    pub fn delay_listener_duration(&self) -> Option<std::time::Duration> {
        *self
            .delay_listener
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }
}

/// Await a forwarded arm's committer reply. The outer `Result` is the
/// channel (a dropped sender means the committer task died); the inner is
/// the arm's genuine outcome — both surface as `Err` so the origin learns
/// the write failed rather than hanging.
async fn recv_forwarded<T>(rx: oneshot::Receiver<Result<T, RtDbError>>) -> Result<T, RtDbError> {
    match rx.await {
        Ok(inner) => inner,
        Err(_) => Err(RtDbError::internal(
            "committer task dropped the forwarded reply",
        )),
    }
}

/// ARC-016: true when `err` is the shadow committer's ownership backstop
/// rather than a genuine execution failure. `execute_as_owner`
/// checks `is_owner` and then submits — a window in which this replica can
/// lose the lease (the takeover race), landing the write on a freshly
/// respawned SHADOW committer, which replies the lease-contested
/// OVERLOADED. That is
/// not the forwarded write's real outcome; it is an artifact of the race, and
/// the correct response is the same as never having been the owner at all:
/// stay silent so the origin's timeout → takeover path runs, rather than
/// surfacing a failure the client would see as a genuine rejection.
///
/// Classified by the `SHADOW_CONFLICT_MARKER` phrase, not by error code
/// (RT-041): the backstop changed from CONFLICT to OVERLOADED when the
/// lease-contested answer took the retryable 503 semantics, and the marker
/// is the one stable thing across both.
fn is_shadow_ownership_conflict(err: &RtDbError) -> bool {
    err.message
        .contains(crate::committer::SHADOW_CONFLICT_MARKER)
}

/// Owner-side half of Stage 4c, run inside the shared listener: execute a
/// forwarded write on THIS replica's committer. Returns `None` when this
/// replica does not hold `db`'s ownership lease (checked immediately before
/// submit) — the silent drop that makes the broadcast exactly-once, since
/// every non-owner returns `None` and only the owner replies. Also returns
/// `None` (ARC-016) when the lease was lost in the window between that check
/// and `submit_owned` landing on a respawned shadow — see
/// [`is_shadow_ownership_conflict`].
async fn execute_as_owner(
    committers: &Committers,
    db: &str,
    write: ForwardWrite,
) -> Option<Result<serde_json::Value, RtDbError>> {
    if !committers.is_owner(db).await {
        return None;
    }
    // `submit_owned` bypasses the forwarding interception: this replica IS
    // the owner (verified above), so the write must execute locally —
    // re-forwarding here would loop the broadcast.
    let result = match write {
        ForwardWrite::Mutate {
            idempotency_key,
            txn,
            principal,
            admission_epoch,
        } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(
                    db,
                    CommitterRequest::Mutate {
                        idempotency_key,
                        txn,
                        principal_ctx: *principal,
                        admission_epoch,
                        enqueued_at: std::time::Instant::now(),
                        reply,
                    },
                )
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::Migrate { request } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(db, CommitterRequest::RunMigrate { request, reply })
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::PushSchema { schema } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(db, CommitterRequest::RunPushSchema { schema, reply })
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::MergeUsers { anon_id, real_id } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(
                    db,
                    CommitterRequest::RunMergeUsers {
                        anon_id,
                        real_id,
                        reply,
                    },
                )
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::RestoreSchema { target_version } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(
                    db,
                    CommitterRequest::RunRestoreSchema {
                        target_version,
                        reply,
                    },
                )
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::Purge {
            table,
            filter,
            limit,
            confirm,
            admission_epoch,
        } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(
                    db,
                    CommitterRequest::RunPurge {
                        table,
                        filter,
                        limit,
                        confirm,
                        admission_epoch,
                        reply,
                    },
                )
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::BulkDeleteStart {
            table,
            filter,
            principal,
            id_cap,
            admission_epoch,
        } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(
                    db,
                    CommitterRequest::RunBulkDeleteStart {
                        table,
                        filter,
                        principal_ctx: *principal,
                        id_cap,
                        admission_epoch,
                        reply,
                    },
                )
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
        ForwardWrite::BulkDeleteChunk {
            table,
            ids,
            principal,
            admission_epoch,
        } => {
            let (reply, reply_rx) = oneshot::channel();
            committers
                .submit_owned(
                    db,
                    CommitterRequest::RunBulkDeleteChunk {
                        table,
                        ids,
                        principal,
                        admission_epoch,
                        reply,
                    },
                )
                .await
                .ok()?;
            recv_forwarded(reply_rx).await.and_then(serialize_result)
        }
    };
    match result {
        // ARC-016: the lease slipped away between our `is_owner` check and
        // `submit_owned` landing — not a genuine failure of this write, so
        // stay silent like a plain non-owner instead of surfacing CONFLICT.
        Err(ref err) if is_shadow_ownership_conflict(err) => None,
        other => Some(other),
    }
}

/// Spool a reply and notify its row id (ARC-002). Best-effort in the same
/// sense the old direct `pg_notify` was: a failure here means the origin times
/// out and takes over, which is the documented failover path.
async fn publish_reply(pool: &PgPool, reply: ForwardReply) {
    let target = reply.target.clone();
    let Ok(json) = serde_json::to_string(&reply) else {
        tracing::warn!("forward listener: reply failed to serialize");
        return;
    };
    let row_id = uuid::Uuid::now_v7();
    if spool_insert(pool, row_id, "reply", &target, &json)
        .await
        .is_err()
    {
        return;
    }
    if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
        .bind(WRITE_REPLY_CHANNEL)
        .bind(row_id.to_string())
        .execute(pool)
        .await
    {
        tracing::warn!(error = %e, "forward listener: reply pg_notify failed");
        let _ = spool_delete(pool, row_id).await;
    }
}

/// Periodic reclaim of spool rows nobody consumed (ARC-002): an origin that
/// timed out before its request was picked up, a reply whose target died, or a
/// row orphaned by a listener reconnect. `retention` is derived from the
/// forward timeout — anything older than twice the timeout can no longer
/// matter to a live request.
pub async fn run_forward_sweeper(pool: PgPool, retention: std::time::Duration) {
    let tick = retention.max(std::time::Duration::from_secs(1));
    let retention_ms = retention.as_millis().min(i64::MAX as u128) as i64;
    loop {
        tokio::time::sleep(tick).await;
        if let Err(e) = sqlx::query(
            "DELETE FROM rtdb_auth.forward_queue \
             WHERE created_at < now() - make_interval(secs => $1::double precision)",
        )
        .bind(retention_ms as f64 / 1000.0)
        .execute(&pool)
        .await
        {
            tracing::warn!(error = %e, "forward sweeper: delete failed; retrying next tick");
        }
    }
}

/// Serialize an arm's concrete result for the reply payload. Infallible for
/// these plain serde types; a failure still maps to an internal error rather
/// than panicking inside the listener.
fn serialize_result<T: serde::Serialize>(value: T) -> Result<serde_json::Value, RtDbError> {
    serde_json::to_value(value).map_err(|e| {
        tracing::error!(error = %e, "forward reply serialize failed");
        RtDbError::internal("forward reply serialize failed")
    })
}

/// Long-lived LISTEN loop for Stage 4c, spawned by `AppState::new` only when
/// `RTDB_MULTI_INSTANCE` is true. Subscribes to both forward channels:
///
/// - `rtdb_write_fwd` requests: skip self-originated payloads, spawn the
///   owner-side execution (a spawned task per request so a busy committer
///   queue on one db cannot head-of-line-block forwarded writes for other
///   dbs), and notify the reply when this replica is the owner.
/// - `rtdb_write_replies` replies: resolve the local pending oneshot when
///   this replica is the target.
///
/// Runs on the shared `notify::run_pg_listener` loop like every other
/// cross-replica listener: connect/listen errors log and retry on a 2s backoff,
/// a lost connection reconnects and is counted, and a malformed payload
/// (version skew between replicas) is skipped, never fatal. Nothing converges on
/// reconnect: a forward notification lost to a gap is bounded by the
/// requester's `RTDB_FORWARD_TIMEOUT_MS` and its lease takeover.
///
/// ARC-008: `concurrency` (`RTDB_FORWARD_CONCURRENCY`) bounds how many
/// forwarded-write executions this replica runs at once — the previous
/// unbounded `tokio::spawn` per request let a burst of forwarded writes pile
/// up an unbounded number of concurrent committer submits against the owner.
/// A request that arrives once the cap is saturated gets an immediate
/// `RATE_LIMITED` reply (retryable) instead of executing or silently timing
/// out into the origin's lease-takeover path.
pub async fn run_forward_listener(
    pool: PgPool,
    committers: Committers,
    forwarder: Arc<Forwarder>,
    own_instance_id: String,
    concurrency: usize,
    metrics: Arc<crate::metrics::Metrics>,
) {
    let handler = ForwardHandler {
        pool: pool.clone(),
        committers,
        forwarder,
        own_instance_id: own_instance_id.clone(),
        concurrency,
        // Shared across reconnects: the cap bounds this replica's total
        // in-flight forwarded-write executions, not per-connection state.
        semaphore: Arc::new(Semaphore::new(concurrency)),
    };
    crate::notify::run_pg_listener(
        &pool,
        crate::metrics::NotifyListener::Forward,
        &[WRITE_FORWARD_CHANNEL, WRITE_REPLY_CHANNEL],
        &own_instance_id,
        &metrics,
        handler,
    )
    .await;
}

struct ForwardHandler {
    pool: PgPool,
    committers: Committers,
    forwarder: Arc<Forwarder>,
    own_instance_id: String,
    concurrency: usize,
    semaphore: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl crate::notify::ListenerHandler for ForwardHandler {
    async fn on_notification(&mut self, notification: PgNotification) {
        // ENH-029 chaos hook (test-support only): a live-but-slow replica.
        #[cfg(any(test, feature = "test-support"))]
        if let Some(delay) = self.forwarder.delay_listener_duration() {
            tracing::debug!(
                "chaos: delay_listener sleeping {delay:?} before handling a forward notification"
            );
            tokio::time::sleep(delay).await;
        }
        match notification.channel() {
            WRITE_REPLY_CHANNEL => {
                // ARC-002: the NOTIFY carries only the spool row id; the
                // atomic `DELETE … RETURNING` both claims the reply and
                // filters out replicas this reply is not addressed to.
                let Ok(id) = notification.payload().parse::<uuid::Uuid>() else {
                    tracing::warn!("forward listener: reply notify was not a row id; skipping");
                    return;
                };
                let Some(reply) = spool_claim_reply(&self.pool, id, &self.own_instance_id).await
                else {
                    return;
                };
                self.forwarder.handle_reply(reply).await;
            }
            _ => {
                let Ok(id) = notification.payload().parse::<uuid::Uuid>() else {
                    tracing::warn!("forward listener: request notify was not a row id; skipping");
                    return;
                };
                // Every replica loads the body (the lease on `request.db`
                // decides who executes). A miss means the owner already
                // consumed it, or the sweeper reclaimed a stale row.
                let Some(request) = spool_load_request(&self.pool, id).await else {
                    return;
                };
                // Self-dedupe: the origin is a non-owner by construction,
                // and re-processing its own broadcast would loop.
                if request.origin == self.own_instance_id {
                    return;
                }
                let committers = self.committers.clone();
                let notify_pool = self.pool.clone();
                #[cfg(any(test, feature = "test-support"))]
                let chaos = self.forwarder.clone();
                // ARC-008: acquire a permit BEFORE spawning, so the cap
                // bounds actual in-flight executions rather than merely
                // throttling inside an already-spawned task.
                match self.semaphore.clone().try_acquire_owned() {
                    Ok(permit) => {
                        tokio::spawn(async move {
                            // Held for the task's lifetime; dropped (and
                            // the slot freed) when the task ends.
                            let _permit = permit;
                            match execute_as_owner(&committers, &request.db, request.write).await {
                                Some(result) => {
                                    let reply = match result {
                                        Ok(value) => ForwardReply::success(
                                            request.request_id,
                                            request.origin.clone(),
                                            value,
                                        ),
                                        Err(err) => ForwardReply::failure(
                                            request.request_id,
                                            request.origin,
                                            err,
                                        ),
                                    };
                                    #[cfg(any(test, feature = "test-support"))]
                                    let suppress_reply = chaos.drop_replies_enabled();
                                    #[cfg(not(any(test, feature = "test-support")))]
                                    let suppress_reply = false;

                                    if suppress_reply {
                                        tracing::debug!(
                                            request_id = %reply.request_id,
                                            "chaos: drop_replies enabled; owner dropping forward reply"
                                        );
                                    } else {
                                        publish_reply(&notify_pool, reply).await;
                                    }
                                    // The request row's work is done on
                                    // the only replica that will ever
                                    // execute it.
                                    let _ = spool_delete(&notify_pool, id).await;
                                }
                                None => {
                                    // Not the owner (or lost the lease
                                    // between the check and the submit,
                                    // ARC-016) — stay silent so the
                                    // origin times out into takeover.
                                    tracing::debug!(
                                        db = %request.db,
                                        "forward listener: not the owner; dropping forwarded write"
                                    );
                                }
                            }
                        });
                    }
                    Err(_) => {
                        // ARC-008: concurrency cap saturated. Only the
                        // OWNER answers — a saturated non-owner would
                        // have dropped this request silently anyway, and
                        // replying on its behalf would race the real
                        // owner's reply and could make the origin
                        // believe an unexecuted write landed.
                        if committers.is_owner(&request.db).await {
                            tracing::warn!(
                                db = %request.db,
                                concurrency = self.concurrency,
                                "forward listener: forward concurrency saturated; \
                                 replying RATE_LIMITED instead of executing"
                            );
                            let reply = ForwardReply::failure(
                                request.request_id,
                                request.origin,
                                RtDbError::rate_limited(1),
                            );
                            publish_reply(&notify_pool, reply).await;
                            let _ = spool_delete(&notify_pool, id).await;
                        } else {
                            tracing::debug!(
                                db = %request.db,
                                "forward listener: concurrency saturated and not the \
                                 owner; dropping forwarded write"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forward_write_round_trips_through_json() {
        // The payload types cross replicas as JSON; every variant must
        // round-trip losslessly (the serde tag shape is internal to the
        // server, but a drift here breaks same-version replicas silently).
        let txn: Transaction = serde_json::from_value(serde_json::json!({
            "steps": [{ "op": "insert", "table": "items", "doc": { "title": "x" } }]
        }))
        .unwrap();
        let cases = vec![
            ForwardWrite::Mutate {
                idempotency_key: Some("k".into()),
                txn: txn.clone(),
                principal: Box::new(PrincipalCtx {
                    user_id: Some("u1".into()),
                    email: Some("u1@example.com".into()),
                    token_id: None,
                    tables: None,
                    host_capability: None,
                    owner_scope: None,
                    insert_values: None,
                    enqueuer: None,
                    admin: false,
                    session_hash: None,
                }),
                admission_epoch: None,
            },
            ForwardWrite::MergeUsers {
                anon_id: "anon".into(),
                real_id: "real".into(),
            },
            ForwardWrite::RestoreSchema { target_version: 3 },
            ForwardWrite::Purge {
                table: "feed".into(),
                filter: Some(
                    serde_json::from_value(serde_json::json!({
                        "op": "eq", "field": "kind", "value": "wake"
                    }))
                    .expect("filter"),
                ),
                limit: 100,
                confirm: Some("tok".into()),
                admission_epoch: 7,
            },
            ForwardWrite::BulkDeleteStart {
                table: "feed".into(),
                filter: None,
                principal: Box::new(PrincipalCtx::bypass()),
                id_cap: 10,
                admission_epoch: 7,
            },
            ForwardWrite::BulkDeleteChunk {
                table: "feed".into(),
                ids: vec!["a".into()],
                principal: Box::new(PrincipalCtx::bypass()),
                admission_epoch: 7,
            },
        ];
        for case in cases {
            let json = serde_json::to_string(&case).unwrap();
            let back: ForwardWrite = serde_json::from_str(&json).unwrap();
            let json2 = serde_json::to_string(&back).unwrap();
            assert_eq!(json, json2, "variant must round-trip stably");
        }
    }

    #[test]
    fn forward_reply_carries_error_verbatim() {
        let reply = ForwardReply::failure(
            "r1".into(),
            "replica-a".into(),
            RtDbError::conflict("owned elsewhere"),
        );
        let json = serde_json::to_string(&reply).unwrap();
        let back: ForwardReply = serde_json::from_str(&json).unwrap();
        match back.outcome() {
            Err(e) => {
                assert_eq!(e.code, crate::error::ErrorCode::Conflict);
                assert_eq!(e.message, "owned elsewhere");
            }
            Ok(v) => panic!("expected an error reply, got {v}"),
        }
    }

    #[test]
    fn shadow_ownership_conflict_is_classified_by_marker() {
        // The exact wording the shadow backstop emits (mirrored from
        // `committer::lease::reply_ownership_conflict` /
        // `acquire_ownership_lease`) — must classify as the TOCTOU race.
        // Classification is by the marker phrase only (RT-041): the
        // backstop's code is now OVERLOADED, and the marker is stable.
        let shadow = RtDbError::new(
            crate::error::ErrorCode::Overloaded,
            "database 'db1' is owned by another replica (single-writer lease); \
             the write raced an ownership handoff, so its outcome is unknown — \
             resubmit with the same idempotencyKey to reach the owning replica",
        );
        assert!(is_shadow_ownership_conflict(&shadow));

        // A different CONFLICT (e.g. a unique-index violation inside the
        // write itself) must NOT be swallowed into a silent drop.
        let unrelated_conflict = RtDbError::conflict("unique constraint violated");
        assert!(!is_shadow_ownership_conflict(&unrelated_conflict));

        // A pool-saturation OVERLOADED without the marker must not match
        // either — the marker phrase is what identifies the backstop.
        let plain_overloaded = RtDbError::new(
            crate::error::ErrorCode::Overloaded,
            "connection pool acquire timed out",
        );
        assert!(!is_shadow_ownership_conflict(&plain_overloaded));
    }
}
