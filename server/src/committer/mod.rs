//! Committer — the correctness core. Each database owns one committer task that
//! serializes ALL writes, then — before dequeuing the next message — re-runs
//! affected subscriptions, diffs against the last pushed value, and pushes only
//! on change. This serialization is load-bearing: `execute_txn`/`execute_query`
//! run READ COMMITTED with no row locking, so every durable write must pass
//! through here. Handles all eleven `CommitterRequest` arms — `Mutate`,
//! `Subscribe`, `RunScheduled`, `RunMigrate`, `RunPushSchema`, `RunReaper`,
//! `RunPurge`, `RunBulkDeleteStart`, `RunBulkDeleteChunk`,
//! `RunWorkflowAdvance`, `RunMergeUsers`, `RunRestoreSchema`, and
//! `Shutdown` —
//! and publishes the write arms at the four tap sites (subscription fan-out,
//! op-feed, audit log, webhooks). Never add a second writer.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::ws::Outbound;
use arc_swap::ArcSwap;
use sqlx::PgPool;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tracing::Instrument;

use crate::auth::PrincipalCtx;
use crate::config::{Config, HotConfig};
use crate::db::{SchemaCache, database_exists, now_ms};
use crate::error::RtDbError;
use crate::metrics::Metrics;
use crate::mutation_log;
use crate::protocol::ServerMessage;
use crate::query::{Query, diff_canonical, execute_query};
use crate::scheduler;
use crate::subs::{ConnId, SubscriptionManager};
use crate::txn::{OpKind, Transaction, TxnOutcome, WriteSet};

pub(in crate::committer) mod arms;
mod forwarding;
mod lease;
mod quiesce;
mod registry;
mod supervisor;
mod taps;
mod wake;

/// Public re-export: integration tests exercise the over-cap branch by
/// submitting `RunBulkDeleteStart` with a test-only tiny cap, which needs the
/// reply type nameable.
pub use arms::bulk::BulkStartResult;
use arms::merge::handle_merge_users;
use arms::migrate::handle_migrate;
use arms::mutate::handle_mutate;
/// Crate-visible re-export: the admin purge route matches on the arm's
/// phase-shaped reply, and `arms` itself is committer-private.
pub(crate) use arms::purge::PurgeResult;
use arms::purge::handle_purge;
use arms::reaper::{ReaperCursors, handle_reaper};
use arms::scheduled::handle_scheduled;
use arms::schema::{handle_push_schema, handle_restore_schema};
use arms::subscribe::handle_subscribe;
use arms::workflow::handle_workflow_advance;
use forwarding::{
    decode_or_internal, fail_forwarded_reply, forward_write_of, mint_forward_idempotency_key,
};
use lease::{
    LeaseVerification, acquire_ownership_lease, reply_ownership_conflict, request_needs_write,
    verify_write_lease_and_demote,
};

pub(crate) use lease::SHADOW_CONFLICT_MARKER;
use registry::ChannelRegistry;
use supervisor::{reclaim_idle_pass, run_quota_warmer};
use taps::{publish_taps, publish_taps_skip_side_writes, publish_unknown_commit};

/// Cap on the idle-reclamation sweep's cadence (`spawn_idle_reclaimer`):
/// `min(idle_threshold, RECLAIM_INTERVAL)`, so a db is retired within roughly
/// one sweep of going idle without spamming the channel-map lock on huge
/// configured thresholds.
const RECLAIM_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Awaits a committer request's reply. A reply channel dropped without an
/// answer means the task panicked or was torn down while holding the request,
/// so whether it executed is unknown: it stays `Internal` and callers must not
/// retry it. A request the task provably never accepted comes back as
/// `RtDbError::committer_gone` from the send path instead.
pub(crate) async fn await_reply<T>(
    reply_rx: oneshot::Receiver<Result<T, RtDbError>>,
) -> Result<T, RtDbError> {
    reply_rx
        .await
        .unwrap_or_else(|_| Err(RtDbError::committer_dropped_reply()))
}

pub enum CommitterRequest {
    Mutate {
        idempotency_key: Option<String>,
        txn: Transaction,
        principal_ctx: PrincipalCtx,
        admission_epoch: Option<i64>,
        /// Monotonic instant the request was enqueued (ENH-018). Subtracted
        /// from `Instant::now()` at dequeue to produce `queue_wait_ms` on the
        /// `committer.mutate` span — the gap between enqueue and execution is
        /// invisible today and is the single most likely source of surprising
        /// latency under load (the ARC-102 idle-poller class of problem).
        enqueued_at: std::time::Instant,
        reply: oneshot::Sender<Result<TxnOutcome, RtDbError>>,
    },
    Subscribe {
        conn: ConnId,
        query_id: String,
        query: Box<Query>,
        tx: Arc<Outbound>,
        principal_ctx: PrincipalCtx,
        reply: oneshot::Sender<Result<(), RtDbError>>,
    },
    /// A scheduled/cron job whose `due_at` arrived. Fire-and-forget: the
    /// scheduler does not wait for a reply (it would only stall the timer).
    /// The committer executes the txn through the normal `execute_txn` path
    /// and finalizes the row.
    RunScheduled {
        id: String,
        kind: String,
        txn: Box<Transaction>,
        cron: Option<String>,
        every_ms: Option<i64>,
        tz: Option<String>,
        /// The row's `due_at` at claim time — the window this fire was due
        /// for. Used to detect and count missed windows at finalize.
        due_at: i64,
        /// SEC-001: the enqueuing user, when a `User` enqueued the job.
        /// `None` (system/machine) fires as the bypass principal.
        enqueuer: Option<crate::auth::EnqueuerIdentity>,
        /// Signalled once the arm returns, so the scheduler reads the row the
        /// fire re-armed instead of sleeping out `MAX_SLEEP`.
        wake: Arc<Notify>,
        /// IMP-050: the minting machine token's id, when a machine token
        /// enqueued the job; `None` otherwise. The arm re-checks this token
        /// live at fire time and refuses the run when it is revoked, expired,
        /// or narrowed out of the job's tables.
        enqueuer_token: Option<String>,
        admission_epoch: i64,
    },
    /// Apply a declarative schema migration on this database. Serialized through
    /// the per-db committer like `Mutate`, so the migration's DDL+DML and the
    /// four downstream taps (fan-out / op-feed / audit / webhook) all observe
    /// the same single-writer ordering a mutate does. `reply` carries the
    /// `MigrateResult` (post-migration schema + per-directive reports).
    RunMigrate {
        request: crate::migrate::MigrateRequest,
        reply: oneshot::Sender<Result<crate::migrate::MigrateResult, RtDbError>>,
    },
    /// Apply a schema push on this database. Serialized through the per-db
    /// committer like `RunMigrate` — a push's backfill UPDATEs (ttl
    /// `defaultDurationMs`, computed entries) are document writes, so they
    /// belong inside the single-writer turn; running them on the HTTP task
    /// raced concurrent committer txns and left subscriptions serving stale
    /// values until the table's next write. After the apply, the
    /// backfill-affected tables' subscriptions re-run (table-level, no
    /// per-doc captures); so do those of tables whose declaration changed.
    /// `reply` carries the applied schema.
    RunPushSchema {
        schema: crate::schema::SchemaDef,
        reply: oneshot::Sender<Result<crate::schema::SchemaDef, RtDbError>>,
    },
    /// A TTL reaper sweep is due. Fire-and-forget like `RunScheduled`: the
    /// reaper task does not wait for a reply. The committer runs the batch
    /// delete inside its serialized turn and publishes through the four tap
    /// sites with `source = "ttl"`.
    RunReaper { admission_epoch: i64 },
    /// An admin purge of an insertOnly table is due. Reply-carrying and
    /// forwardable like `RunMergeUsers`: the committer verifies the confirm
    /// handshake against the serialized snapshot and batch-deletes the rows
    /// the predicate selects inside its turn, publishing through the four
    /// tap sites with `source = "purge"`. `confirm = None` is the preview
    /// half of the handshake: a read-only turn returning the count + token.
    RunPurge {
        table: String,
        filter: Option<crate::query::FilterExpr>,
        limit: u32,
        confirm: Option<String>,
        admission_epoch: i64,
        reply: oneshot::Sender<Result<PurgeResult, RtDbError>>,
    },
    /// ARC-005 background bulk delete. `RunBulkDeleteStart` is the read-only
    /// id freeze (a scan compiled with the submitting caller's per-row auth,
    /// capped at `id_cap + 1` rows so over-cap is detectable); each
    /// `RunBulkDeleteChunk` deletes exactly the ids it carries inside one
    /// serialized turn and publishes through the four tap sites with
    /// `source = "bulk"`. Both arms are forwarded from a non-owner to the lease
    /// owner, while the op and its driver stay in the registry of the replica
    /// that took the request (see `arms::bulk`'s module docs).
    RunBulkDeleteStart {
        table: String,
        filter: Option<crate::query::FilterExpr>,
        principal_ctx: PrincipalCtx,
        id_cap: usize,
        admission_epoch: i64,
        reply: oneshot::Sender<Result<crate::committer::BulkStartResult, RtDbError>>,
    },
    RunBulkDeleteChunk {
        table: String,
        ids: Vec<String>,
        principal: Box<PrincipalCtx>,
        admission_epoch: i64,
        reply: oneshot::Sender<Result<u64, RtDbError>>,
    },
    /// A claimed workflow run is due for advancement (FM-29). Fire-and-forget
    /// like `RunReaper`: the scheduler claims the row; the committer executes
    /// the current step's txn and writes the bookkeeping inside its serialized
    /// turn (single-writer invariant — the scheduler never executes a step).
    RunWorkflowAdvance {
        row: Box<crate::workflows::WorkflowRow>,
        admission_epoch: i64,
        /// As on `RunScheduled`.
        wake: Arc<Notify>,
    },
    /// FM-27: re-stamp every principal-bearing field referencing `anon_id` to
    /// `real_id` across this db's tables, inside the serialized committer turn.
    /// `reply` carries the per-table restamp counts and skipped conflicts.
    RunMergeUsers {
        anon_id: String,
        real_id: String,
        reply: oneshot::Sender<Result<crate::merge::MergeDbResult, RtDbError>>,
    },
    /// Restore the database's schema shape to a captured `schema_history`
    /// snapshot. Serialized through the committer like `RunMigrate`: the
    /// destructive DDL reconcile runs inside the serialized turn, the outgoing
    /// schema is captured first (so the restore is itself undoable), and the
    /// incoming schema is captured after. `reply` carries the restored version.
    RunRestoreSchema {
        target_version: i64,
        reply: oneshot::Sender<Result<i64, RtDbError>>,
    },
    /// A barrier placed behind every already-queued request. Once this arm
    /// replies, client-plane work admitted before the barrier has completed.
    Quiesce {
        reply: oneshot::Sender<Result<(), RtDbError>>,
    },
    /// Best-effort immediate retirement of all five per-db tasks. Enqueued by
    /// `drop_db` behind any in-flight work so the committer exits once the
    /// queue drains (it would otherwise block on `recv()` until all four
    /// poller tasks independently detect db-deletion on their own poll cadence
    /// — up to 60s). On receipt `run_committer` breaks its loop, drops `rx`,
    /// and every poller's `committer_tx.closed()` resolves immediately. Does
    /// not carry a reply: the cascade is fire-and-forget and the task exits
    /// are not joined (ARC-125).
    Shutdown,
}

/// Owns one serialized committer task per database. Every mutation and every
/// subscribe for a given database is funneled through that single task, which
/// processes messages strictly one at a time — see `run_committer` for the
/// ordering guarantee this provides.
///
/// This is the property `execute_txn` (see `txn.rs`) depends on: it runs
/// under READ COMMITTED with no row locking; correctness depends on all
/// writes for a database being serialized through the per-db committer.
/// Never call `execute_txn` from a non-committer production path.
///
/// `Clone` (ENH-022 Stage 4c): every field is a `PgPool`, `Arc`, scalar, or
/// the shared `channels` map, so a clone is reference bumps — the forward
/// listener task holds a clone to execute forwarded writes as the owner.
#[derive(Clone)]
pub struct Committers {
    pool: PgPool,
    subs: Arc<SubscriptionManager>,
    schemas: SchemaCache,
    op_feed: Arc<crate::op_feed::OpFeed>,
    hot: Arc<ArcSwap<HotConfig>>,
    audit_log_enabled: bool,
    webhooks_enabled: bool,
    ttl_sweep_interval: std::time::Duration,
    ttl_batch: i64,
    metrics: Arc<Metrics>,
    quotas: Arc<crate::quota::UsageCache>,
    quota_cache_ttl_secs: u64,
    /// 0 = idle reclamation off (default, preserves today's behavior — a db's
    /// tasks live for the process once spawned). When non-zero, a background
    /// sweep retires per-db committers whose last client activity is older than
    /// this and which hold no live subscriptions, no pending or running job or
    /// workflow run (ARC-102 step 4), and no expired row of a ttl table. See
    /// `reclaim_idle_once` / `spawn_idle_reclaimer`.
    idle_threshold: std::time::Duration,
    /// This process's replica id, used to tag cross-instance NOTIFY payloads so
    /// a receiving instance can skip its own notifications (ENH-022 Stage 2).
    /// Only meaningful when `multi_instance` is true.
    instance_id: String,
    /// When true, `publish_taps` also emits one `pg_notify` per DocOp so peer
    /// replicas sharing this Postgres see the write in their op-feed rings
    /// (ENH-022 Stage 2). Default false — a single-instance deploy never calls
    /// `pg_notify`, so the feature is zero-cost when off.
    multi_instance: bool,
    /// Stage 4c origin-side forwarding handle. `Some` exactly when
    /// `multi_instance` is true (built in `AppState::new`, shared with the
    /// forward listener). A write submitted against a SHADOW committer is
    /// broadcast through it to the lease owner; a failed/timeout forward
    /// falls back to the local takeover attempt.
    forwarder: Option<Arc<crate::forward::Forwarder>>,
    /// Schema-DDL admission gate shared with the backup paths (2026-11-05
    /// incident); reaches the DDL arms through `CommitterCtx`. See
    /// `crate::schema_gate`.
    schema_gate: Arc<crate::schema_gate::SchemaGate>,
    channels: ChannelRegistry,
    /// Taken by every path that spawns a committer or removes an entry
    /// (`channel_for`'s miss path, `drop_db`), so two callers cannot spawn one
    /// database and a removal cannot interleave with a spawn. It is held
    /// across the ownership-lease connect, a Postgres connect that can wait
    /// out its 5 s limit, so it is always taken BEFORE the registry lock in
    /// `channels` and never while that lock is held: lookups of every other
    /// database must not wait for it.
    spawn_lock: Arc<tokio::sync::Mutex<()>>,
    quiesce_leases: Arc<Mutex<HashMap<String, sqlx::PgConnection>>>,
}

/// Config scalars the committer needs (ARC-204): `Committers::new` takes
/// these as one named struct instead of a positional list where same-typed
/// neighbors (`u64` secs next to `u64` secs) could transpose silently. The
/// six non-config handles (pool, subscription manager, schema cache,
/// op-feed, hot config, metrics) stay separate parameters — they are
/// dependencies, not config.
pub struct CommitterConfig {
    pub audit_log_enabled: bool,
    pub webhooks_enabled: bool,
    pub ttl_sweep_interval_secs: u64,
    pub ttl_batch: i64,
    /// Per-db storage-usage cache, shared with `AppState`'s storage paths.
    /// A runtime handle rather than boot config, but carried here — paired
    /// with `quota_cache_ttl_secs`, which configures its refresh — so
    /// `Committers::new` stays under clippy's too-many-arguments threshold.
    pub quotas: Arc<crate::quota::UsageCache>,
    pub quota_cache_ttl_secs: u64,
    /// 0 = idle reclamation off; see `Committer::idle_threshold`.
    pub idle_reclaim_secs: u64,
    /// This process's replica id. Resolved once at boot in `AppState::new`
    /// (explicit `RTDB_INSTANCE_ID` or generated) and shared with presence,
    /// the NOTIFY listeners, and `AppState.instance_id` — passed in rather
    /// than re-derived here so every consumer tags payloads with the same id.
    pub instance_id: String,
    pub multi_instance: bool,
    /// Stage 4c forwarding handle, `Some` exactly when `multi_instance`.
    /// Built in `AppState::new` and shared with the forward listener task
    /// (`forward::run_forward_listener`), which resolves its replies.
    pub forwarder: Option<Arc<crate::forward::Forwarder>>,
    /// Schema-DDL admission gate (2026-11-05 incident): bounds concurrent DDL
    /// passes and serializes them against backups. A runtime handle shared
    /// with the backup paths via `AppState::runtime.schema_gate`. See
    /// `crate::schema_gate`.
    pub schema_gate: Arc<crate::schema_gate::SchemaGate>,
}

impl CommitterConfig {
    /// Derive the committer's config slice from the boot `Config` in one
    /// place. `quotas`, `instance_id`, and `forwarder` are the boot-built
    /// handles/ids shared with `AppState` (see the field docs).
    pub fn from_config(
        config: &Config,
        quotas: Arc<crate::quota::UsageCache>,
        instance_id: String,
        forwarder: Option<Arc<crate::forward::Forwarder>>,
        schema_gate: Arc<crate::schema_gate::SchemaGate>,
    ) -> Self {
        Self {
            audit_log_enabled: config.audit_log_enabled,
            webhooks_enabled: config.webhooks_enabled,
            ttl_sweep_interval_secs: config.ttl_sweep_interval_secs,
            ttl_batch: config.ttl_batch,
            quotas,
            quota_cache_ttl_secs: config.quota_cache_ttl_secs,
            idle_reclaim_secs: config.db_idle_reclaim_secs,
            instance_id,
            multi_instance: config.multi_instance.enabled,
            forwarder,
            schema_gate,
        }
    }
}

impl Committers {
    pub fn new(
        pool: PgPool,
        subs: Arc<SubscriptionManager>,
        schemas: SchemaCache,
        op_feed: Arc<crate::op_feed::OpFeed>,
        hot: Arc<ArcSwap<HotConfig>>,
        metrics: Arc<Metrics>,
        cfg: CommitterConfig,
    ) -> Self {
        let channels = ChannelRegistry::new(Arc::clone(&metrics));
        Self {
            pool,
            subs,
            schemas,
            op_feed,
            hot,
            metrics,
            quotas: cfg.quotas,
            audit_log_enabled: cfg.audit_log_enabled,
            webhooks_enabled: cfg.webhooks_enabled,
            ttl_sweep_interval: std::time::Duration::from_secs(cfg.ttl_sweep_interval_secs),
            ttl_batch: cfg.ttl_batch,
            quota_cache_ttl_secs: cfg.quota_cache_ttl_secs,
            idle_threshold: std::time::Duration::from_secs(cfg.idle_reclaim_secs),
            instance_id: cfg.instance_id,
            multi_instance: cfg.multi_instance,
            forwarder: cfg.forwarder,
            schema_gate: cfg.schema_gate,
            channels,
            spawn_lock: Arc::new(tokio::sync::Mutex::new(())),
            quiesce_leases: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Removes `db`'s committer channel from the map so future mutate/subscribe
    /// requests 404 (the next `submit` would fail `database_exists` first
    /// anyway after `drop_database`), then enqueues a best-effort `Shutdown`
    /// so the five per-db tasks retire immediately rather than each waiting up
    /// to its own poll cadence (ARC-125, recurring ARC-012). Used by
    /// `delete-db`.
    ///
    /// The five per-db tasks spawned by `channel_for` are: the committer
    /// itself, the scheduler, the mutation-log cleanup task, the TTL reaper,
    /// and the storage-quota warmer (the reaper and warmer were added after
    /// the original three; the prior comment named only three). Each poller
    /// task also holds its own clone of the channel sender, so removing the
    /// map entry alone does not close the channel. The enqueued `Shutdown`
    /// makes `run_committer` break its loop and drop `rx`; that drop makes
    /// every poller's `committer_tx.closed()` selector resolve immediately, so
    /// all five tasks exit near-instantly instead of each independently
    /// detecting db-deletion on its own poll cadence (the scheduler polls
    /// every 2s, the reaper/warmer/cleanup every 60s).
    ///
    /// `try_send` is used so `drop_db` never blocks on a full channel buffer;
    /// on failure the db-deletion self-termination each poller already has
    /// still retires the tasks (just slower). Residual: the five task exits
    /// are not awaited (no `JoinHandle` registry), so a `drop_db` caller sees
    /// the channel evicted immediately but the task teardown completes
    /// asynchronously. The single-writer invariant is preserved throughout —
    /// `Shutdown` runs inside the committer's serialized turn behind any
    /// queued work, and no new requests can reach the retiring tasks once the
    /// map entry is gone.
    ///
    /// Lock order: the spawn lock first, then the registry lock, as everywhere.
    /// A spawn of `db` that is still opening its lease connection has the
    /// spawn lock, so it finishes first and the removal below retires its
    /// entry too, instead of leaving a committer for a database that no
    /// longer exists.
    pub async fn drop_db(&self, db: &str) {
        let _spawn_guard = self.spawn_lock.lock().await;
        if let Some(entry) = self.channels.remove(db).await {
            let _ = entry.sender.try_send(CommitterRequest::Shutdown);
        }
    }

    /// ENH-029: Gated accessor for the forwarder, so the integration-test
    /// `Cluster` harness can reach its chaos knobs.
    #[cfg(any(test, feature = "test-support"))]
    pub fn forwarder(&self) -> Option<Arc<crate::forward::Forwarder>> {
        self.forwarder.clone()
    }

    /// Bundles this `Committers`'s shared state with a per-task `db` into a
    /// `CommitterCtx` ready to hand to `run_committer` by value. Constructs
    /// the ctx once at spawn time in `channel_for` so `run_committer` accepts
    /// a single `ctx` argument instead of re-receiving 12 individual params
    /// (ARC-002). All fields are `Clone` (`Arc`/`PgPool`/`bool`/`i64`/`u64`),
    /// so this is cheap reference-bumps + primitive copies.
    fn make_ctx(
        &self,
        db: String,
        pool: PgPool,
        owns_writes: bool,
        lease_lost: Option<Arc<AtomicBool>>,
    ) -> CommitterCtx {
        CommitterCtx {
            read_pool: self.pool.clone(),
            pool,
            db,
            subs: self.subs.clone(),
            schemas: self.schemas.clone(),
            op_feed: self.op_feed.clone(),
            hot: self.hot.clone(),
            audit_log_enabled: self.audit_log_enabled,
            webhooks_enabled: self.webhooks_enabled,
            ttl_batch: self.ttl_batch,
            metrics: self.metrics.clone(),
            quotas: self.quotas.clone(),
            instance_id: self.instance_id.clone(),
            multi_instance: self.multi_instance,
            owns_writes,
            lease_lost,
            schema_gate: self.schema_gate.clone(),
        }
    }

    /// Submits a request to `db`'s committer task, lazily spawning it on
    /// first use. Errors `NotFound` if `db` isn't a registered database.
    ///
    /// ENH-022 Stage 4c: under multi-instance, a WRITE arm that lands on a
    /// SHADOW (non-owner) committer is forwarded to the lease owner over
    /// NOTIFY (`forward_or_takeover`) instead of refusing it; only the
    /// owner executes, and its outcome travels back to this replica's caller.
    /// Read arms and single-instance submits are unchanged.
    ///
    /// A send that meets a closed receiver (the task exited after the caller
    /// took the sender) evicts the stale entry and resubmits ONCE: the request
    /// never entered the queue, so it cannot have executed, and the second
    /// attempt respawns the entry or routes through the shadow path.
    pub async fn submit(&self, db: &str, req: CommitterRequest) -> Result<(), RtDbError> {
        self.deliver(db, None, req).await
    }

    /// `submit` with an optionally pre-resolved first sender (`first`), so a
    /// test can model a caller whose cloned sender outlived its task.
    async fn deliver(
        &self,
        db: &str,
        mut first: Option<(mpsc::Sender<CommitterRequest>, bool)>,
        mut req: CommitterRequest,
    ) -> Result<(), RtDbError> {
        for _ in 0..2 {
            let (sender, is_shadow) = match first.take() {
                Some(resolved) => resolved,
                None => self.channel_for(db, false).await?,
            };
            if self.multi_instance && is_shadow && request_needs_write(&req) {
                return self.forward_or_takeover(db, req).await;
            }
            match self.send_or_evict(db, &sender, req).await {
                Ok(()) => return Ok(()),
                Err(returned) => req = *returned,
            }
        }
        Err(RtDbError::committer_gone())
    }

    /// Test seam for the "task exited after the caller took its sender"
    /// window: retires `db`'s committer, then submits through the sender
    /// taken before the exit.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn mutate_through_stale_sender(
        &self,
        db: &str,
        txn: Transaction,
        principal_ctx: PrincipalCtx,
    ) -> Result<TxnOutcome, RtDbError> {
        let (sender, is_shadow) = self.channel_for(db, false).await?;
        sender
            .send(CommitterRequest::Shutdown)
            .await
            .map_err(|_| RtDbError::committer_gone())?;
        sender.closed().await;
        let (reply, reply_rx) = oneshot::channel();
        self.deliver(
            db,
            Some((sender, is_shadow)),
            CommitterRequest::Mutate {
                idempotency_key: None,
                txn,
                principal_ctx,
                admission_epoch: None,
                enqueued_at: std::time::Instant::now(),
                reply,
            },
        )
        .await?;
        await_reply(reply_rx).await
    }

    /// Owner-side submit used by the forward listener (`forward.rs`): the
    /// same send-and-evict path as `submit`, but it NEVER forwards — this
    /// replica has already been verified to hold `db`'s lease, so
    /// re-broadcasting would loop the request around the fleet.
    pub(crate) async fn submit_owned(
        &self,
        db: &str,
        req: CommitterRequest,
    ) -> Result<(), RtDbError> {
        let (sender, _) = self.channel_for(db, false).await?;
        self.send_and_evict(db, sender, req).await
    }

    /// Send into `db`'s committer channel. A send that meets a closed
    /// receiver evicts the stale entry and resends ONCE through a fresh
    /// `channel_for` (the request never entered the queue, so it cannot have
    /// executed); a second closed receiver surfaces `committer_gone`.
    async fn send_and_evict(
        &self,
        db: &str,
        sender: mpsc::Sender<CommitterRequest>,
        mut req: CommitterRequest,
    ) -> Result<(), RtDbError> {
        match self.send_or_evict(db, &sender, req).await {
            Ok(()) => return Ok(()),
            Err(returned) => req = *returned,
        }
        let (sender, _) = self.channel_for(db, false).await?;
        self.send_or_evict(db, &sender, req)
            .await
            .map_err(|_| RtDbError::committer_gone())
    }

    /// One send attempt. On a closed receiver (the task exited, e.g. it
    /// panicked or demoted after a lease loss) the stale entry is evicted so
    /// the next request respawns a fresh task, and the undelivered request
    /// comes back to the caller. The eviction only removes the entry if it
    /// still holds the sender that just failed (`same_channel`), otherwise a
    /// concurrent caller already respawned under this db key and evicting
    /// would drop the live replacement.
    async fn send_or_evict(
        &self,
        db: &str,
        sender: &mpsc::Sender<CommitterRequest>,
        req: CommitterRequest,
    ) -> Result<(), Box<CommitterRequest>> {
        match sender.send(req).await {
            Ok(()) => Ok(()),
            Err(mpsc::error::SendError(req)) => {
                self.channels.evict_if_same(db, sender).await;
                Err(Box::new(req))
            }
        }
    }

    /// True when THIS replica holds `db`'s ownership lease (a live, non-
    /// draining entry with `lease: Some`). The forward listener uses this to
    /// decide whether a broadcast write belongs here — every replica receives
    /// the NOTIFY, and only the owner executes + replies. ARC-001: a lease
    /// whose backend died and was reconnected without re-acquiring the lock
    /// (`lease_lost`) no longer counts as ownership — the replica is a
    /// de-facto shadow until the entry respawns.
    pub async fn is_owner(&self, db: &str) -> bool {
        self.channels.is_owner(db).await
    }

    /// Stage 4c: forward a write that landed on this SHADOW (non-owner)
    /// committer to the lease owner, and on a forward that produced no owner
    /// reply (owner dead, or notify failed) attempt the lease takeover —
    /// `channel_for(db, true)` retires the shadow and respawns with an
    /// acquire attempt; if another replica still owns, the respawn is a
    /// shadow whose write arm replies OVERLOADED (the `run_committer`
    /// backstop), which is the honest answer: retry reaches the new owner.
    async fn forward_or_takeover(
        &self,
        db: &str,
        mut req: CommitterRequest,
    ) -> Result<(), RtDbError> {
        let Some(forwarder) = self.forwarder.clone() else {
            // multi_instance without a forwarder is a wiring bug (AppState
            // always builds one); Stage 4a behavior is the safe fallback.
            return self.takeover_submit(db, req).await;
        };
        // ARC-003: mint an idempotency key for an unkeyed forwarded mutate.
        // The forward path has a documented timeout ambiguity — a reply racing
        // the timeout is dropped, and the origin then takes over and RESUBMITS
        // the same write, which without a key executes it a second time. The
        // minted key is stamped on both the request and the forwarded payload,
        // so the owner logs it in the shared `mutation_cache_v2` dedup table and the
        // takeover's resubmission comes back as a replay of the first outcome
        // instead of a duplicate write. Only `Mutate` needs this: migrate,
        // push, merge, and restore are idempotent by construction. The key is
        // internal — it never appears in the client's response.
        mint_forward_idempotency_key(&mut req);
        let Some(write) = forward_write_of(&req) else {
            // Fire-and-forget write arm reaching a shadow — only possible
            // when a poller raced the takeover. Submit locally; the shadow's
            // OVERLOADED backstop (`run_committer`) answers it.
            return self.submit_owned(db, req).await;
        };
        match forwarder.forward(db, write).await {
            Ok(Ok(value)) => {
                self.complete_forwarded_reply(db, req, value).await;
                Ok(())
            }
            Ok(Err(err)) => {
                fail_forwarded_reply(req, err);
                Ok(())
            }
            Err(fail) => {
                if matches!(fail, crate::forward::ForwardFail::Timeout) {
                    self.metrics.record_forward_timeout();
                }
                tracing::info!(
                    db = %db,
                    reason = %match &fail {
                        crate::forward::ForwardFail::Notify(_) => "notify",
                        crate::forward::ForwardFail::Timeout => "timeout",
                    },
                    "forward: no owner replied; attempting lease takeover"
                );
                self.takeover_submit(db, req).await
            }
        }
    }

    /// The takeover half of the Stage 4c failover path: retire any shadow and
    /// respawn with a lease attempt (`channel_for(db, true)`), then submit the
    /// original request. Owner acquired → the write executes locally; lease
    /// still held elsewhere → the respawned shadow replies OVERLOADED.
    async fn takeover_submit(&self, db: &str, req: CommitterRequest) -> Result<(), RtDbError> {
        // ARC-001: `channel_for(upgrade)` can fail (drain deadline exceeded
        // while the retiring shadow exits, or the db disappeared). Replying
        // with that error here — instead of dropping `req` —
        // guarantees every reply-carrying write arm gets an answer; a dropped
        // oneshot surfaces to the caller as a generic internal error and the
        // honest "lease is contested, retry" answer is lost.
        let (sender, _) = match self.channel_for(db, true).await {
            Ok(pair) => pair,
            Err(err) => {
                fail_forwarded_reply(req, err);
                return Ok(());
            }
        };
        self.send_and_evict(db, sender, req).await
    }

    /// Deliver the owner's serialized outcome into the original request's
    /// reply channel, decoding it back into the arm's concrete type. For a
    /// Mutate, also re-run this replica's local subscriptions against the
    /// owner's `WriteSet` — the owner fanned out to ITS subscribers inside
    /// its committer turn; this pass extends the same invalidation to the
    /// subscribers connected to THIS replica (reads fan out safely under
    /// READ COMMITTED). `doc_values` did not travel (it is `#[serde(skip)]`),
    /// so Indexed/Ordered subscriptions degrade to their conservative
    /// "unrankable ⇒ re-run" fallback — never a missed push.
    async fn complete_forwarded_reply(
        &self,
        db: &str,
        req: CommitterRequest,
        value: serde_json::Value,
    ) {
        match req {
            CommitterRequest::Mutate { reply, .. } => {
                match serde_json::from_value::<TxnOutcome>(value.clone()) {
                    Ok(outcome) => {
                        if outcome.write_set != WriteSet::default() {
                            match self.schemas.get(&self.pool, db).await {
                                Ok(schema) => {
                                    self.subs
                                        .fan_out(&self.pool, db, &schema, &outcome.write_set)
                                        .await;
                                }
                                Err(err) => tracing::warn!(
                                    db = %db,
                                    error = %err,
                                    "forwarded mutate fan-out skipped: schema fetch failed"
                                ),
                            }
                        }
                        let _ = reply.send(Ok(outcome));
                    }
                    Err(err) => {
                        tracing::error!(
                            error = %err,
                            "forwarded mutate reply failed to decode"
                        );
                        let _ = reply.send(Err(RtDbError::internal(
                            "forwarded mutate reply failed to decode",
                        )));
                    }
                }
            }
            CommitterRequest::RunMigrate { reply, .. } => {
                // ARC-004: the origin did not execute this migration — refresh
                // its cache entry (the reply does not carry the derived schema,
                // so a full put is impossible; invalidate for a lazy reload).
                self.schemas.invalidate(db).await;
                decode_or_internal::<crate::migrate::MigrateResult>(value, reply)
            }
            CommitterRequest::RunPushSchema { reply, .. } => {
                match serde_json::from_value::<crate::schema::SchemaDef>(value.clone()) {
                    // ARC-004: the reply carries the applied schema — put it
                    // directly so the origin's very next read sees it.
                    Ok(applied) => self.schemas.put(db, applied).await,
                    Err(err) => {
                        tracing::warn!(db, error = %err, "forwarded push reply failed to decode as schema; invalidating cache instead");
                        self.schemas.invalidate(db).await;
                    }
                }
                decode_or_internal::<crate::schema::SchemaDef>(value, reply)
            }
            CommitterRequest::RunMergeUsers { reply, .. } => {
                decode_or_internal::<crate::merge::MergeDbResult>(value, reply)
            }
            CommitterRequest::RunPurge { reply, .. } => {
                decode_or_internal::<PurgeResult>(value, reply)
            }
            CommitterRequest::RunBulkDeleteStart { reply, .. } => {
                decode_or_internal::<BulkStartResult>(value, reply)
            }
            CommitterRequest::RunBulkDeleteChunk { reply, .. } => {
                decode_or_internal::<u64>(value, reply)
            }
            CommitterRequest::RunRestoreSchema { reply, .. } => {
                // ARC-004: same as migrate — invalidate for a lazy reload.
                self.schemas.invalidate(db).await;
                decode_or_internal::<i64>(value, reply)
            }
            // `forward_write_of` returned Some only for the arms above;
            // anything else never reaches this method. Drop it with an
            // internal error — never resubmit: the owner already executed.
            other => {
                tracing::error!("complete_forwarded_reply: unmatched request arm (unreachable)");
                fail_forwarded_reply(
                    other,
                    RtDbError::internal("forwarded reply had no matching arm"),
                );
            }
        }
    }

    /// Spawns `db`'s per-db tasks (committer + scheduler + reaper + warmers)
    /// if not already running, without submitting anything. Workflow start
    /// surfaces call this before `workflows::insert`: steps fire from the
    /// per-db scheduler, which only exists once the tasks spawn — a run
    /// started on a cold db (no Mutate/Subscribe since creation) would
    /// otherwise sit `pending` until unrelated data-plane traffic spawns them.
    pub(crate) async fn ensure_spawned(&self, db: &str) -> Result<(), RtDbError> {
        self.channel_for(db, false).await.map(|_| ())
    }

    /// Executes `txn` on `db` and waits for the fan-out-then-reply cycle to
    /// complete. `idempotency_key`, when present, is the caller-opted-in
    /// dedup key: a repeat call with the same `db` + key replays the first
    /// call's cached results instead of re-executing. This is distinct from
    /// any transport-level reply-correlation id (e.g. WS's `mutId`, which is
    /// always sent and never reaches this layer) — dedup only ever applies
    /// when a caller explicitly supplies this key.
    pub async fn mutate(
        &self,
        db: &str,
        idempotency_key: Option<String>,
        txn: Transaction,
        principal_ctx: PrincipalCtx,
    ) -> Result<TxnOutcome, RtDbError> {
        self.mutate_with_admission(db, idempotency_key, txn, principal_ctx, None)
            .await
    }

    pub async fn mutate_with_admission(
        &self,
        db: &str,
        idempotency_key: Option<String>,
        txn: Transaction,
        principal_ctx: PrincipalCtx,
        admission_epoch: Option<i64>,
    ) -> Result<TxnOutcome, RtDbError> {
        let admission_epoch = match admission_epoch {
            Some(epoch) => Some(epoch),
            None => Some(crate::db::admission_epoch(&self.pool).await?),
        };
        let (reply, reply_rx) = oneshot::channel();
        // ENH-018: stamp the enqueue instant so the committer's dequeue can
        // derive `queue_wait_ms` on the `committer.mutate` span.
        let enqueued_at = std::time::Instant::now();
        self.submit(
            db,
            CommitterRequest::Mutate {
                idempotency_key,
                txn,
                principal_ctx,
                admission_epoch,
                enqueued_at,
                reply,
            },
        )
        .await?;
        await_reply(reply_rx).await
    }

    /// Purges the rows a predicate selects on an insertOnly table and waits
    /// for the commit-then-fan-out cycle to complete. Funneled through the
    /// per-db committer like `mutate`, so a SHADOW replica forwards it to the
    /// lease owner (Stage 4c) and the four downstream taps fire on the owner's
    /// serialized turn. `confirm = None` runs the read-only preview half of
    /// the handshake. See `handle_purge` for the execution and the admin
    /// purge route for the API shape.
    pub async fn purge(
        &self,
        db: &str,
        table: String,
        filter: Option<crate::query::FilterExpr>,
        limit: u32,
        confirm: Option<String>,
        admission_epoch: i64,
    ) -> Result<PurgeResult, RtDbError> {
        let (reply, reply_rx) = oneshot::channel();
        self.submit(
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
        .await?;
        await_reply(reply_rx).await
    }

    /// Applies `request`'s directives on `db` and waits for the commit-then-
    /// fan-out cycle to complete. Like `mutate`, this funnels through the per-db
    /// committer so the migration is serialized with concurrent writes, runs the
    /// four downstream taps (subscription fan-out, op-feed, audit, webhook) on
    /// the durable result, and — when `request.dry_run` is false — persists the
    /// derived schema. `dry_run` rolls the migration tx back and publishes
    /// nothing. See `handle_migrate` for the load-bearing tap-site contract.
    pub async fn migrate(
        &self,
        db: &str,
        request: crate::migrate::MigrateRequest,
    ) -> Result<crate::migrate::MigrateResult, RtDbError> {
        let (reply, reply_rx) = oneshot::channel();
        self.submit(db, CommitterRequest::RunMigrate { request, reply })
            .await?;
        await_reply(reply_rx).await
    }

    /// Restores `db`'s schema shape to the captured `schema_history` snapshot
    /// at `target_version` and waits for the commit-then-fan-out cycle to
    /// complete. Funneled through the per-db committer like `migrate` so the
    /// destructive reconcile (drop tables/columns/indexes in the live shape but
    /// not the target, then additive-create the inverse) runs inside the only
    /// writer's serialized turn. The outgoing (current) schema is captured to
    /// history first, so a restore is itself undoable; the incoming (target)
    /// schema is captured after, so the latest history row always equals the
    /// live schema. Returns the restored version. See `handle_restore_schema`.
    pub async fn restore_schema(&self, db: &str, target_version: i64) -> Result<i64, RtDbError> {
        let (reply, reply_rx) = oneshot::channel();
        self.submit(
            db,
            CommitterRequest::RunRestoreSchema {
                target_version,
                reply,
            },
        )
        .await?;
        await_reply(reply_rx).await
    }

    /// Applies a schema push on `db` and waits for the commit-then-fan-out
    /// cycle to complete. Funneled through the per-db committer like `mutate`
    /// so the push's backfill UPDATEs are serialized with concurrent writes
    /// (single-writer invariant) and the subscriptions of backfilled and
    /// changed tables re-run on the durable result. Returns the applied
    /// schema. See `handle_push_schema`.
    pub async fn push_schema(
        &self,
        db: &str,
        schema: crate::schema::SchemaDef,
    ) -> Result<crate::schema::SchemaDef, RtDbError> {
        let (reply, reply_rx) = oneshot::channel();
        self.submit(db, CommitterRequest::RunPushSchema { schema, reply })
            .await?;
        await_reply(reply_rx).await
    }

    /// Runs the FM-27 anon→real merge for one database inside its serialized
    /// committer turn. Document rewrites happen there (single-writer
    /// invariant); storage/session/user-row steps live in `merge::merge_users`
    /// (later tasks). Returns per-table restamp counts and skipped conflicts.
    pub async fn merge_users(
        &self,
        db: &str,
        anon_id: &str,
        real_id: &str,
    ) -> Result<crate::merge::MergeDbResult, RtDbError> {
        let (reply, reply_rx) = oneshot::channel();
        self.submit(
            db,
            CommitterRequest::RunMergeUsers {
                anon_id: anon_id.to_string(),
                real_id: real_id.to_string(),
                reply,
            },
        )
        .await?;
        await_reply(reply_rx).await
    }

    /// Runs `query` on `db`, sends the initial result on `tx`, and registers
    /// the subscription for future push-on-change updates. `principal_ctx` is
    /// the subscriber's per-row auth identity (captured on the `SubEntry` and
    /// applied to every re-run in `fan_out`); `user_id = None` = bypass.
    pub async fn subscribe(
        &self,
        db: &str,
        conn: ConnId,
        query_id: String,
        query: Query,
        tx: Arc<Outbound>,
        principal_ctx: PrincipalCtx,
    ) -> Result<(), RtDbError> {
        let (reply, reply_rx) = oneshot::channel();
        self.submit(
            db,
            CommitterRequest::Subscribe {
                conn,
                query_id,
                query: Box::new(query),
                tx,
                principal_ctx,
                reply,
            },
        )
        .await?;
        await_reply(reply_rx).await
    }

    /// Returns true when `db`'s committer task is currently spawned (it has a
    /// live channel entry). A test/observability seam for idle reclamation
    /// (ARC-102 step 4): production paths use `submit`/`channel_for`, which
    /// respawn on demand, so a `false` here is not itself an error.
    pub async fn is_spawned(&self, db: &str) -> bool {
        self.channels.is_spawned(db).await
    }

    /// Queues mutations on `db`'s committer until its inbox is full, without
    /// waiting for room. The returned receivers keep the replies open.
    #[cfg(feature = "test-support")]
    pub async fn fill_queue(
        &self,
        db: &str,
        txn: Transaction,
    ) -> Vec<oneshot::Receiver<Result<TxnOutcome, RtDbError>>> {
        let mut replies = Vec::new();
        let Ok((sender, _)) = self.channel_for(db, false).await else {
            return replies;
        };
        loop {
            let (reply, reply_rx) = oneshot::channel();
            let request = CommitterRequest::Mutate {
                idempotency_key: None,
                txn: txn.clone(),
                principal_ctx: PrincipalCtx::bypass(),
                admission_epoch: None,
                enqueued_at: std::time::Instant::now(),
                reply,
            };
            if sender.try_send(request).is_err() {
                return replies;
            }
            replies.push(reply_rx);
        }
    }

    /// One idle-reclamation sweep pass (ARC-102 step 4). A no-op when
    /// `idle_threshold` is zero. Delegates to `reclaim_idle_pass`; tests call
    /// this directly for determinism instead of waiting on the sweep loop's
    /// cadence.
    pub async fn reclaim_idle_once(&self) -> usize {
        reclaim_idle_pass(&self.pool, &self.subs, &self.channels, self.idle_threshold).await
    }

    /// Spawns the long-lived idle-reclamation sweep for the whole server (one
    /// task, not per-db). A no-op when `idle_threshold` is zero (the default),
    /// so an instance that does not opt in pays zero background cost. The sweep
    /// cadence is `min(idle_threshold, 60s)` so a db is retired within roughly
    /// one sweep of going idle without spamming the lock on huge thresholds.
    /// Called once from `AppState::new` after the `Committers` is constructed.
    ///
    /// ARC-009: returns the sweep's `JoinHandle` (`None` when the sweep is
    /// disabled) so `AppState::new` can register it with `BackgroundTasks` and
    /// have it stop on shutdown. Previously this spawned and dropped the
    /// handle, leaving one untracked loop alive past graceful shutdown.
    #[must_use]
    pub fn spawn_idle_reclaimer(&self) -> Option<tokio::task::JoinHandle<()>> {
        if self.idle_threshold.is_zero() {
            return None;
        }
        let channels = self.channels.clone();
        let subs = Arc::clone(&self.subs);
        let pool = self.pool.clone();
        let threshold = self.idle_threshold;
        let sweep_interval = threshold.min(RECLAIM_INTERVAL);
        Some(tokio::spawn(async move {
            let mut tick = tokio::time::interval(sweep_interval);
            // Skip the immediate first tick — a db just spawned is fresh.
            tick.tick().await;
            loop {
                tick.tick().await;
                reclaim_idle_pass(&pool, &subs, &channels, threshold).await;
            }
        }))
    }
}

/// Shared, unchanging context for one per-db committer task: the pool, the
/// database name, the schema/subscription state, and the live hot config
/// (read for the dedup TTL at `mutation_log::store` time), bundled to keep
/// the per-request handlers' argument lists small.
struct CommitterCtx {
    /// The write pool: the lease pool under multi-instance (its backend holds
    /// the ownership advisory lock), the main pool otherwise. Document writes
    /// and side-table claims go here.
    pool: PgPool,
    /// ARC-005: read/independent-insert pool — always the main pool. Non-write
    /// work in the committer turn (subscription fan-out re-runs, cross-replica
    /// NOTIFY publishing, audit rows, webhook enqueues, quota-cache refresh)
    /// runs here so it never contends with — or lands on — the single locked
    /// lease backend. READ COMMITTED on another connection still sees the
    /// just-committed write (this code runs after `tx.commit()`).
    read_pool: PgPool,
    db: String,
    subs: Arc<SubscriptionManager>,
    schemas: SchemaCache,
    op_feed: Arc<crate::op_feed::OpFeed>,
    hot: Arc<ArcSwap<HotConfig>>,
    audit_log_enabled: bool,
    webhooks_enabled: bool,
    ttl_batch: i64,
    metrics: Arc<Metrics>,
    /// Per-db storage-usage cache (ENH-011). Stale-read by `enforce` at the three
    /// committer arms (`handle_mutate`/`handle_scheduled`/`handle_migrate`) so the
    /// serialized turn never blocks on `pg_total_relation_size` (ARC-004); kept
    /// current by a per-db background warmer (`run_quota_warmer`) + the post-commit
    /// refresh. The upload route reads it via `current_usage` (TTL-bounded).
    quotas: Arc<crate::quota::UsageCache>,
    /// This process's replica id (ENH-022 Stage 2). Tagged onto every NOTIFY
    /// payload so a receiving instance can skip its own notifications. Only read
    /// when `multi_instance` is true.
    instance_id: String,
    /// ENH-022 Stage 4: false on a SHADOW committer (a non-owner replica's
    /// read-only stand-in). Every write arm rejects with OVERLOADED; the
    /// ownership upgrade (the failover path) happens in `submit` before a
    /// write ever reaches a shadow.
    pub owns_writes: bool,
    /// ARC-001: set by the lease check at the start of a write turn when the
    /// lease backend no longer holds the advisory lock (the lease pool's
    /// `after_connect` hook only sets TCP bounds). The ownership lease is then
    /// gone and this committer must not write. `Some` only on multi-instance
    /// owners; checked at the start of every write turn (plus the per-turn
    /// `verify_lease` backend probe) and demoted to shadow behavior, then
    /// self-shutdown so the entry respawns.
    lease_lost: Option<Arc<AtomicBool>>,
    /// When true, `publish_taps` also emits one `pg_notify` per DocOp (ENH-022
    /// Stage 2). False on a single-instance deploy — the publish tap is
    /// zero-cost when off.
    multi_instance: bool,
    /// Schema-DDL admission gate (2026-11-05 incident). The three DDL arms
    /// (`handle_push_schema`/`handle_migrate`/`handle_restore_schema`) admit
    /// their DDL pass through `begin_ddl` so lock waits cannot exhaust the
    /// shared query pool and backups serialize against migrations. See
    /// `crate::schema_gate`.
    schema_gate: Arc<crate::schema_gate::SchemaGate>,
}

/// The per-db committer task loop: processes exactly one `CommitterRequest`
/// to completion before pulling the next. This is the correctness property
/// the whole system relies on:
/// - `Mutate`: the transaction commits, then every affected subscription is
///   re-run and (if changed) pushed, and only then does the caller's `reply`
///   resolve — fan-out is always complete before the next request is taken
///   off the channel.
/// - `Subscribe`: the query runs, its initial result is sent on `tx`, and
///   only then is the subscription registered — both steps happen before any
///   other message (in particular, a concurrent `Mutate`) can be processed,
///   so no update between execute and register can be missed.
///
/// Takes `ctx` by value (ARC-002): the ctx is constructed once in
/// `channel_for` via `Committers::make_ctx`, eliminating the prior 12-arg
/// signature and the second copy of the field list that used to live here.
async fn run_committer(ctx: CommitterCtx, mut rx: mpsc::Receiver<CommitterRequest>) {
    if let Err(err) = mutation_log::ensure_table(&ctx.pool, &ctx.db).await {
        tracing::error!(db = %ctx.db, error = %err, "failed to ensure mutation_cache_v2 dedup table");
    }
    if let Err(err) = crate::storage::ensure_table(&ctx.pool, &ctx.db).await {
        tracing::error!(db = %ctx.db, error = %err, "committer: storage::ensure_table failed");
    }
    if let Err(err) = crate::change_log::ensure_table(&ctx.pool, &ctx.db).await {
        // The change-feed append inside execute_txn needs the counter row —
        // an ensure failure here would fail every write on this db, so log
        // loudly. New dbs seeded the row at create_database; this covers dbs
        // created before the change feed existed.
        tracing::error!(db = %ctx.db, error = %err, "committer: change_log::ensure_table failed");
    }
    let mut reaper_cursors = ReaperCursors::new();
    loop {
        // Write-path stall observability: sample the queue depth each
        // iteration, before the blocking `recv` — a scrape during a slowdown
        // sees how far behind this database's serialized queue is. A committer
        // wedged inside a single hung turn stops sampling, which is itself
        // diagnostic (the depth gauge freezes instead of growing).
        ctx.metrics.set_committer_queue_depth(rx.len() as u64);
        let Some(req) = rx.recv().await else {
            break;
        };
        // ENH-022 Stage 4: a SHADOW committer (non-owner replica) serves read
        // arms only — a write arm reaching here lost the ownership-upgrade
        // race in `submit` (another replica holds the lease), so it replies
        // OVERLOADED instead of writing.
        if !ctx.owns_writes && request_needs_write(&req) {
            reply_ownership_conflict(&ctx, req).await;
            continue;
        }
        // ARC-001: verify the write lease before any write turn; on a lost
        // lease `verify_write_lease_and_demote` answers OVERLOADED to this
        // request and everything queued behind it and returns `Lost`, which
        // shuts the committer down so the next submit re-acquires (or
        // demotes to a shadow). See `lease.rs` for the full contract.
        let LeaseVerification::Held(req) = verify_write_lease_and_demote(&ctx, req, &mut rx).await
        else {
            break;
        };
        // ENH-018: the `db` field on every span is bounded (one per database
        // name, not per document), so it is safe to put on a span attribute —
        // unlike doc ids or content, which would blow up cardinality.
        // `Held` boxes the request (clippy large-enum-variant); deref-move it
        // back out for dispatch.
        match *req {
            CommitterRequest::Mutate {
                idempotency_key,
                txn,
                principal_ctx,
                admission_epoch,
                enqueued_at,
                reply,
            } => {
                // ENH-018: `queue_wait_ms` is the delta between enqueue and
                // dequeue — the gap the committer's serialized queue can
                // introduce, and the single most useful per-request latency
                // signal (the ARC-102 idle-poller class of problem). The span
                // wraps the whole mutate via `.instrument` so the child
                // `txn.execute` and `subs.fan_out` spans nest under it.
                let queue_wait_us = enqueued_at.elapsed().as_micros() as u64;
                let queue_wait_ms = queue_wait_us / 1000;
                // Degradation-watchdog groundwork: the queue-wait percentiles
                // are the primary "updates wedged while queries serve" signal
                // on the scrape (the read-path stage gauges stay fast during
                // the prod livelock episodes).
                ctx.metrics.record_committer_queue_wait(queue_wait_us);
                let span = tracing::info_span!(
                    "committer.mutate",
                    db = %ctx.db,
                    queue_wait_ms,
                    steps = txn.steps.len(),
                );
                let outcome =
                    handle_mutate(&ctx, idempotency_key, txn, principal_ctx, admission_epoch)
                        .instrument(span)
                        .await;
                let _ = reply.send(outcome);
            }
            CommitterRequest::Subscribe {
                conn,
                query_id,
                query,
                tx,
                principal_ctx,
                reply,
            } => {
                let span = tracing::info_span!("committer.subscribe", db = %ctx.db);
                let result = handle_subscribe(&ctx, conn, query_id, *query, tx, principal_ctx)
                    .instrument(span)
                    .await;
                let _ = reply.send(result);
            }
            CommitterRequest::RunScheduled {
                id,
                kind,
                txn,
                cron,
                every_ms,
                tz,
                due_at,
                enqueuer,
                enqueuer_token,
                admission_epoch,
                wake,
            } => {
                let span = tracing::info_span!(
                    "committer.scheduled",
                    db = %ctx.db,
                    kind,
                    id,
                );
                let outcome = handle_scheduled(
                    &ctx,
                    id,
                    kind,
                    *txn,
                    cron,
                    every_ms,
                    tz,
                    due_at,
                    enqueuer,
                    enqueuer_token,
                    admission_epoch,
                )
                .instrument(span)
                .await;
                wake.notify_one();
                if let Err(err) = outcome {
                    tracing::error!(db = %ctx.db, error = %err, "scheduled job handling failed");
                }
            }
            CommitterRequest::RunMigrate { request, reply } => {
                let directives = request.directives.len();
                let dry_run = request.dry_run;
                let span = tracing::info_span!(
                    "committer.migrate",
                    db = %ctx.db,
                    directives,
                    dry_run,
                );
                let result = handle_migrate(&ctx, request).instrument(span).await;
                let _ = reply.send(result);
            }
            CommitterRequest::RunPushSchema { schema, reply } => {
                let span = tracing::info_span!("committer.push_schema", db = %ctx.db);
                let result = handle_push_schema(&ctx, schema).instrument(span).await;
                let _ = reply.send(result);
            }
            CommitterRequest::RunReaper { admission_epoch } => {
                let span = tracing::info_span!("committer.reaper", db = %ctx.db);
                let outcome = handle_reaper(&ctx, admission_epoch, &mut reaper_cursors)
                    .instrument(span)
                    .await;
                if let Err(err) = outcome {
                    tracing::error!(db = %ctx.db, error = %err, "ttl reaper handling failed");
                }
            }
            CommitterRequest::RunPurge {
                table,
                filter,
                limit,
                confirm,
                admission_epoch,
                reply,
            } => {
                let span = tracing::info_span!("committer.purge", db = %ctx.db, table = %table);
                let outcome = handle_purge(
                    &ctx,
                    &table,
                    filter.as_ref(),
                    limit,
                    confirm.as_deref(),
                    admission_epoch,
                )
                .instrument(span)
                .await;
                let _ = reply.send(outcome);
            }
            CommitterRequest::RunBulkDeleteStart {
                table,
                filter,
                principal_ctx,
                id_cap,
                admission_epoch,
                reply,
            } => {
                let span = tracing::info_span!(
                    "committer.bulk_start",
                    db = %ctx.db,
                    table = %table,
                    id_cap,
                );
                let result = arms::bulk::handle_bulk_delete_start(
                    &ctx,
                    &table,
                    filter.as_ref(),
                    &principal_ctx,
                    id_cap,
                    admission_epoch,
                )
                .instrument(span)
                .await;
                let _ = reply.send(result);
            }
            CommitterRequest::RunBulkDeleteChunk {
                table,
                ids,
                principal,
                admission_epoch,
                reply,
            } => {
                let span = tracing::info_span!(
                    "committer.bulk_chunk",
                    db = %ctx.db,
                    table = %table,
                    ids = ids.len(),
                );
                let outcome = arms::bulk::handle_bulk_delete_chunk(
                    &ctx,
                    &table,
                    &ids,
                    &principal,
                    admission_epoch,
                )
                .instrument(span)
                .await;
                let _ = reply.send(outcome);
            }
            CommitterRequest::RunWorkflowAdvance {
                row,
                admission_epoch,
                wake,
            } => {
                let id = row.id.clone();
                let span = tracing::info_span!("committer.workflow", db = %ctx.db, id);
                let outcome = handle_workflow_advance(&ctx, *row, admission_epoch)
                    .instrument(span)
                    .await;
                wake.notify_one();
                if let Err(err) = outcome {
                    tracing::error!(db = %ctx.db, error = %err, "workflow advance failed");
                }
            }
            CommitterRequest::RunMergeUsers {
                anon_id,
                real_id,
                reply,
            } => {
                let span = tracing::info_span!("committer.merge_users", db = %ctx.db);
                let outcome = handle_merge_users(&ctx, &anon_id, &real_id)
                    .instrument(span)
                    .await;
                if let Err(err) = &outcome {
                    tracing::error!(db = %ctx.db, error = %err, "merge users handling failed");
                }
                let _ = reply.send(outcome);
            }
            CommitterRequest::RunRestoreSchema {
                target_version,
                reply,
            } => {
                let span = tracing::info_span!(
                    "committer.restore_schema",
                    db = %ctx.db,
                    target_version,
                );
                let outcome = handle_restore_schema(&ctx, target_version)
                    .instrument(span)
                    .await;
                let _ = reply.send(outcome);
            }
            CommitterRequest::Quiesce { reply } => {
                let _ = reply.send(Ok(()));
            }
            CommitterRequest::Shutdown => {
                // ARC-125: best-effort retirement requested by `drop_db`.
                // Breaking here drops `rx`, which makes every poller task's
                // `committer_tx.closed()` selector resolve immediately. Any
                // requests queued ahead of this `Shutdown` were already
                // processed in their serialized order, so the single-writer
                // invariant is intact.
                tracing::info!(db = %ctx.db, "committer: shutdown requested, exiting");
                break;
            }
        }
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[tokio::test]
    async fn a_reply_dropped_by_a_panicked_task_is_an_unknown_outcome() {
        let (reply, reply_rx) = oneshot::channel::<Result<(), RtDbError>>();
        let task = tokio::spawn(async move {
            let _held = reply;
            panic!("committer arm panicked mid-request");
        });
        assert!(task.await.is_err());
        let err = await_reply(reply_rx).await.expect_err("reply was dropped");
        assert_eq!(err.code, crate::error::ErrorCode::Internal);
        assert!(err.is_committer_dropped_reply());
        assert!(!err.is_committer_gone());
    }

    #[tokio::test]
    async fn an_answered_reply_passes_through() {
        let (reply, reply_rx) = oneshot::channel::<Result<u8, RtDbError>>();
        let _ = reply.send(Err(RtDbError::conflict("lease held elsewhere")));
        let err = await_reply(reply_rx).await.expect_err("conflict");
        assert_eq!(err.code, crate::error::ErrorCode::Conflict);
    }
}
