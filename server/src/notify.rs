//! Cross-instance op-feed fan-out via Postgres LISTEN/NOTIFY (ENH-022 Stage 2),
//! plus cross-replica presence gossip (Stage 3) and cross-replica subscription
//! invalidation (ARC-001).
//!
//! Three publish/listen pairs live here, all gated on `RTDB_MULTI_INSTANCE`
//! and all self-deduping on `instance_id`:
//!
//! - `rtdb_ops` — the admin activity ring ([`publish_ops`] / [`run_listener`]).
//! - `rtdb_presence` — per-room member snapshots ([`run_presence_listener`]).
//! - `rtdb_write_sets` — subscription invalidation
//!   ([`publish_write_set`] / [`run_write_set_listener`]). This is the one that
//!   keeps a client's live query correct when the write landed on a different
//!   replica; the op-feed channel below only feeds the dashboard. LISTEN/NOTIFY
//!   has no replay, so on reconnect the write-set listener sweeps every live
//!   subscription (ARC-205 — see the listener's doc comment for the contract).
//!
//! The op-feed ring (`op_feed::OpFeed`) is in-process and instance-local: a
//! write committed on replica A publishes into A's ring only, so a dashboard
//! streaming `/admin/stream` on replica B never sees A's writes. Stage 2 lifts
//! that boundary for the op-feed without touching the single-writer invariant.
//!
//! ## How it works
//!
//! After every durable write commits inside the committer's serialized turn,
//! `publish_taps` spawns [`publish_ops`] here off the turn — fire-and-forget,
//! mirroring the storage-quota refresh spawn, so a large batch's NOTIFY round
//! trips never hold up the next queued request. `DocOp`s are serialized in
//! chunks (ARC-006): each chunk's JSON array of per-op payload objects stays
//! under `OP_NOTIFY_CHUNK_LIMIT` bytes and is sent as one `pg_notify(
//! 'rtdb_ops', …)`, so a 1000-row delete or TTL sweep costs a handful of round
//! trips instead of one per op. All ops in one call share a single `ts`
//! (mirroring `OpFeed::publish`), so ordering across chunks is preserved by
//! that timestamp even though a batch spans several NOTIFYs.
//!
//! A long-lived listener task ([`run_listener`]) on each instance holds a
//! `PgListener` subscribed to the `rtdb_ops` channel. On each notification it
//! decodes either a single payload object or a batch array (backward
//! compatible with a peer mid-rolling-deploy still sending one-per-op), and
//! for each payload reconstructs an [`OpEvent`] and
//! feeds it into the local ring via `OpFeed::publish_injected`. The listener
//! performs NO write and NO committer interaction — it only mirrors the
//! notification into local memory — so the single-writer invariant is
//! preserved. A second replica is not a second writer.
//!
//! ## Self-dedupe
//!
//! Postgres delivers a session's own `pg_notify` back to that same session, so
//! a process always receives its own notifications. Each payload carries the
//! origin `instance_id`; the listener skips any notification whose id matches
//! its own. Without this, every local write would land in the ring twice (once
//! from the direct `publish`, once from the echoed NOTIFY), which would double
//! the `/admin/stream` event count and confuse the dashboard.
//!
//! ## Gating
//!
//! Both sides are gated on `RTDB_MULTI_INSTANCE` (default false):
//! - The publish tap in `publish_taps` only fires when `multi_instance` is true,
//!   so a single-instance deploy pays zero `pg_notify` cost.
//! - The listener task is only spawned when `multi_instance` is true.
//!
//! A single-instance deploy is unchanged. `RTDB_INSTANCE_ID` is an optional
//! stable replica id; when unset, one is generated at boot.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgNotification};
use tokio::task::JoinSet;

use crate::db::now_ms;
use crate::metrics::{Metrics, NotifyListener};
use crate::op_feed::{OpEvent, OpFeed};
use crate::presence::{PresenceManager, PresenceNotifyPayload, PresenceParts};
use crate::txn::{DocOp, OpKind, WriteSet};

/// Postgres NOTIFY channel name for op-feed fan-out. Fixed across every
/// instance — all replicas LISTEN and NOTIFY on the same channel.
pub const OP_FEED_CHANNEL: &str = "rtdb_ops";

#[cfg(any(test, feature = "test-support"))]
static LISTENER_READY: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashSet<(String, String)>>,
> = std::sync::OnceLock::new();

/// Test-support readiness marks for the config listener's recovery paths:
/// a reload that failed and is being retried, and a lost connection.
#[cfg(any(test, feature = "test-support"))]
pub const CONFIG_RELOAD_FAILED: &str = "rtdb_config:reload-failed";
#[cfg(any(test, feature = "test-support"))]
pub const CONFIG_CONNECTION_LOST: &str = "rtdb_config:connection-lost";

#[cfg(any(test, feature = "test-support"))]
fn mark_listener_ready(instance_id: &str, channel: &str) {
    LISTENER_READY
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert((instance_id.to_string(), channel.to_string()));
}

#[cfg(any(test, feature = "test-support"))]
pub async fn wait_listener_ready(
    instance_id: &str,
    channel: &str,
    timeout: std::time::Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let ready = LISTENER_READY.get().is_some_and(|slot| {
            slot.lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains(&(instance_id.to_string(), channel.to_string()))
        });
        if ready {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep((deadline - now).min(std::time::Duration::from_millis(10))).await;
    }
}

/// Postgres NOTIFY channel name for cross-instance presence gossip
/// (ENH-022 Stage 3). Fixed across every instance — all replicas LISTEN and
/// NOTIFY on the same channel. The payload is a [`PresenceNotifyPayload`]:
/// a full per-room local snapshot. See `presence::gossip_publish`.
pub const PRESENCE_CHANNEL: &str = "rtdb_presence";

/// Postgres NOTIFY channel for cross-replica subscription invalidation
/// (ARC-001). Every durable write publishes its `WriteSet` here so replicas
/// that did not execute the write still re-run the subscriptions it touched.
/// See [`publish_write_set`] and [`run_write_set_listener`].
pub const WRITE_SET_CHANNEL: &str = "rtdb_write_sets";

/// Postgres NOTIFY channel for cross-replica schema-cache invalidation
/// (ARC-004). After a replica pushes, migrates, restores, imports or clones a
/// schema, it publishes `{"i": instance_id, "db": db}` here so every OTHER
/// replica invalidates its in-memory [`crate::db::SchemaCache`] entry; the next
/// read reloads from Postgres. A delete-db adds `"dropped": true`, and every
/// other replica then evicts all its in-memory state for that database.
/// Server-internal payload — not part of the wire protocol.
pub const SCHEMA_CHANNEL: &str = "rtdb_schema";

/// Postgres NOTIFY channel for cross-replica hot-config coherence (ARC-201).
/// After a replica persists a `PATCH /admin/config` result it publishes its
/// instance id here (the listener's self-dedupe key — the patcher already
/// swapped its own `ArcSwap`), and every OTHER replica reloads the
/// authoritative `rtdb_config` row without a restart. Server-internal — not
/// part of the wire protocol. See [`run_config_listener`].
pub const CONFIG_CHANNEL: &str = "rtdb_config";

/// Serialized-size threshold above which a write set travels through the
/// forward spool instead of inline in the NOTIFY. Postgres caps a `pg_notify`
/// payload at 8000 bytes; 7500 leaves headroom for multi-byte escaping in the
/// table/id strings.
const WRITE_SET_INLINE_LIMIT: usize = 7500;

/// Serialized-size threshold (ARC-006) a chunk of batched [`OpNotifyPayload`]s
/// stays under before [`publish_ops`] flushes it as one `pg_notify`. Same
/// 7500-byte headroom under Postgres's 8000-byte `pg_notify` cap as
/// [`WRITE_SET_INLINE_LIMIT`], kept as a separate constant because the two
/// payload shapes (a batch of small per-op objects vs. one write set) evolve
/// independently.
const OP_NOTIFY_CHUNK_LIMIT: usize = 7500;

/// One cross-replica subscription-invalidation payload (ARC-001). `write_set`
/// carries `tables`/`docs`/`ops`; `doc_values` is `#[serde(skip)]` on
/// `WriteSet` and therefore never travels, so `Indexed`/`Ordered`
/// subscriptions on the receiving replica degrade to their conservative
/// "unrankable ⇒ re-run" fallback — never a missed push.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteSetNotifyPayload {
    pub instance_id: String,
    pub db: String,
    pub write_set: WriteSet,
    /// Set when the publisher could not spool a write set too large to travel
    /// inline: `write_set` is then empty and the receiver re-runs every
    /// subscription on `db` instead (QA-102). Absent on the wire otherwise, and
    /// a replica that predates the field decodes the payload and its empty
    /// write set invalidates nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all: bool,
}

/// One NOTIFY payload per `DocOp`. `camelCase` on the wire for consistency with
/// `OpEvent`. `instance_id` is the origin replica's id (self-dedupe); `source`
/// is the same `&'static str` tag the tap-site helper receives ("mutate" /
/// "scheduled" / "ttl" / "migrate"), owned as `String` for the wire.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpNotifyPayload {
    pub instance_id: String,
    pub db: String,
    pub table: String,
    pub doc_id: String,
    pub kind: OpKind,
    pub ts: i64,
    pub owner: Option<String>,
    pub source: String,
}

/// Wire shape `run_listener` decodes (ARC-006): a batch array (current
/// senders) or a single object (backward compatibility with a peer still
/// sending one `pg_notify` per op during a rolling deploy). `untagged` picks
/// whichever variant parses — arrays and objects never collide.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum OpNotifyPayloadOrBatch {
    Batch(Vec<OpNotifyPayload>),
    Single(OpNotifyPayload),
}

/// Generate a short random hex instance id (8 hex chars = 4 bytes). Used when
/// `RTDB_INSTANCE_ID` is unset; NOT cryptographically significant — it only
/// needs to be unique among the replicas sharing one Postgres, and to stay
/// stable for the process lifetime so self-dedupe works. Uses `ring` (already a
/// dependency) for a CSPRNG so the id is not guessable across instances on a
/// shared DB, mirroring the repo's `auth::apple` randomness pattern.
pub fn generate_instance_id() -> String {
    let rng = ring::rand::SystemRandom::new();
    let mut bytes = [0u8; 4];
    if let Err(err) = ring::rand::SecureRandom::fill(&rng, &mut bytes) {
        // A zero id on EVERY replica (every replica collides with every
        // other) breaks self-dedupe and cross-replica message routing, so a
        // failed fill falls back to a process-id + nanosecond-derived value
        // instead of the all-zero bytes `fill` leaves behind.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let mixed = (std::process::id() as u64) ^ nanos.rotate_left(32);
        tracing::warn!(
            error = %err,
            instance_id = %hex::encode(mixed.to_le_bytes()),
            "system RNG unavailable for instance id; using pid+time fallback"
        );
        return hex::encode(mixed.to_le_bytes());
    }
    hex::encode(bytes)
}

/// Publish one NOTIFY per chunk of `DocOp`s (ARC-006), best-effort. Called
/// off the committer's serialized turn (`taps::publish_taps` spawns this via
/// `tokio::spawn`, mirroring the storage-quota refresh spawn) so a large
/// batch's `pg_notify` round trips never block the next queued request. A
/// failure logs a `warn!` and continues — the write has already committed
/// (matching the audit/webhook tap semantics: these taps can never fail the
/// mutation). Uses a single `ts` for all ops in the call, mirroring
/// `OpFeed::publish` (all ops in one txn share a timestamp) — this is what
/// keeps ordering meaningful across chunks even though a large write spans
/// several NOTIFYs.
pub async fn publish_ops(
    pool: &PgPool,
    instance_id: &str,
    db: &str,
    owner: Option<&str>,
    source: &str,
    ops: &[DocOp],
) {
    if ops.is_empty() {
        return;
    }
    let ts = now_ms();
    let payloads: Vec<OpNotifyPayload> = ops
        .iter()
        .map(|op| OpNotifyPayload {
            instance_id: instance_id.to_string(),
            db: db.to_string(),
            table: op.table.clone(),
            doc_id: op.id.clone(),
            kind: op.kind,
            ts,
            owner: owner.map(|s| s.to_string()),
            source: source.to_string(),
        })
        .collect();
    for chunk in chunk_op_payloads(&payloads, OP_NOTIFY_CHUNK_LIMIT) {
        let payload_json = match serde_json::to_string(chunk) {
            Ok(s) => s,
            Err(e) => {
                // Serialization cannot fail for this struct in practice (no
                // custom serialize), but a future field could change that. Log
                // and move on so one bad chunk never blocks the others.
                tracing::warn!(
                    db = %db,
                    ops = chunk.len(),
                    error = %e,
                    "notify: failed to serialize op batch; skipping this chunk"
                );
                continue;
            }
        };
        if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
            .bind(OP_FEED_CHANNEL)
            .bind(&payload_json)
            .execute(pool)
            .await
        {
            tracing::warn!(
                db = %db,
                ops = chunk.len(),
                error = %e,
                "notify: pg_notify failed (best-effort; write already committed)"
            );
        }
    }
}

/// Split `payloads` into chunks whose serialized JSON array stays under
/// `limit` bytes (ARC-006), so [`publish_ops`] never builds a `pg_notify`
/// payload past Postgres's 8000-byte cap regardless of batch size. Sized by
/// summing each item's individually-serialized length (plus separator/bracket
/// overhead) rather than round-tripping the whole array repeatedly. A single
/// item wider than `limit` still gets its own one-item chunk — best-effort
/// truncation isn't attempted; `pg_notify` itself is the enforcement backstop.
fn chunk_op_payloads(payloads: &[OpNotifyPayload], limit: usize) -> Vec<&[OpNotifyPayload]> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut running = 2; // "[" + "]"
    for (i, payload) in payloads.iter().enumerate() {
        let item_len = serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0) + 1; // +1 for the "," separator
        if i > start && running + item_len > limit {
            chunks.push(&payloads[start..i]);
            start = i;
            running = 2;
        }
        running += item_len;
    }
    if start < payloads.len() {
        chunks.push(&payloads[start..]);
    }
    chunks
}

/// Publish one write set for cross-replica subscription invalidation (ARC-001),
/// best-effort, once per commit. Called from `publish_taps` inside the
/// committer's serialized turn, alongside the op-feed NOTIFY.
///
/// Without this, a subscription living on replica B never re-runs for a write
/// the OWNER (replica A) executed: the op-feed NOTIFY only feeds the admin
/// activity ring, and the origin-side fan-out in `complete_forwarded_reply`
/// only covers the narrow case where B itself forwarded the write. Every
/// owner-side write — an HTTP mutate that reached the owner directly, a
/// scheduled job, the TTL reaper, a migration — was invisible to B's clients
/// until their next local write.
///
/// A `WriteSet` for a bulk write easily exceeds Postgres's 8000-byte
/// `pg_notify` cap, so payloads at or above `WRITE_SET_INLINE_LIMIT` travel
/// through the forward spool and the NOTIFY carries only the row id. The
/// receiving side tells the two apart by shape: a JSON object starts with `{`,
/// a spool reference is a bare uuid.
pub async fn publish_write_set(pool: &PgPool, instance_id: &str, db: &str, write_set: &WriteSet) {
    let payload = WriteSetNotifyPayload {
        instance_id: instance_id.to_string(),
        db: db.to_string(),
        write_set: write_set.clone(),
        all: false,
    };
    let json = match serde_json::to_string(&payload) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(db = %db, error = %e, "notify: write set failed to serialize; skipping");
            return;
        }
    };
    let notify_payload = if json.len() < WRITE_SET_INLINE_LIMIT {
        json
    } else {
        match crate::forward::spool_broadcast(pool, "writeset", &json).await {
            Ok(id) => id.to_string(),
            Err(e) => {
                // Dropping the invalidation would leave peer subscriptions
                // stale until the next write touches their tables, so ask
                // them to re-run the whole db instead.
                tracing::warn!(
                    db = %db,
                    error = %e,
                    "notify: write-set spool failed; publishing db-only invalidation"
                );
                let db_only = WriteSetNotifyPayload {
                    write_set: WriteSet::default(),
                    all: true,
                    ..payload
                };
                match serde_json::to_string(&db_only) {
                    Ok(json) => json,
                    Err(e) => {
                        tracing::warn!(db = %db, error = %e, "notify: db-only invalidation failed to serialize; skipping");
                        return;
                    }
                }
            }
        }
    };
    if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
        .bind(WRITE_SET_CHANNEL)
        .bind(&notify_payload)
        .execute(pool)
        .await
    {
        tracing::warn!(
            db = %db,
            error = %e,
            "notify: write-set pg_notify failed (best-effort; write already committed)"
        );
    }
}

/// Ask every peer to re-run all its subscriptions on `db`, best-effort. For a
/// commit that has no write set to publish, such as an import.
pub async fn publish_invalidate_all(pool: &PgPool, instance_id: &str, db: &str) {
    let payload = WriteSetNotifyPayload {
        instance_id: instance_id.to_string(),
        db: db.to_string(),
        write_set: WriteSet::default(),
        all: true,
    };
    let json = match serde_json::to_string(&payload) {
        Ok(json) => json,
        Err(e) => {
            tracing::warn!(db = %db, error = %e, "notify: invalidation failed to serialize; skipping");
            return;
        }
    };
    if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
        .bind(WRITE_SET_CHANNEL)
        .bind(&json)
        .execute(pool)
        .await
    {
        tracing::warn!(db = %db, error = %e, "notify: invalidate-all pg_notify failed (best-effort)");
    }
}

/// Publish that `db` was deleted (multi-instance only), best-effort: the
/// scheduler's own "database removed" exit covers a lost notification.
pub async fn publish_db_dropped(pool: &PgPool, instance_id: &str, db: &str) {
    let payload = serde_json::json!({ "i": instance_id, "db": db, "dropped": true }).to_string();
    if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
        .bind(SCHEMA_CHANNEL)
        .bind(&payload)
        .execute(pool)
        .await
    {
        tracing::warn!(db = %db, error = %e, "notify: db-dropped pg_notify failed (best-effort)");
    }
}

/// Publish a schema-changed notification (ARC-004), best-effort. Called after a
/// successful `schemas.put` on push, restore, migrate, import and clone
/// (multi-instance only). Receivers self-dedupe by `instance_id` — the publisher already put
/// the fresh schema into its own cache.
pub async fn publish_schema_changed(pool: &PgPool, instance_id: &str, db: &str) {
    let payload = serde_json::json!({ "i": instance_id, "db": db }).to_string();
    if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
        .bind(SCHEMA_CHANNEL)
        .bind(&payload)
        .execute(pool)
        .await
    {
        tracing::warn!(
            db = %db,
            error = %e,
            "notify: schema-changed pg_notify failed (best-effort)"
        );
    }
}

/// Backoff between LISTEN (re)connect attempts and after a lost connection.
/// Short enough that a brief Postgres restart recovers within a tick, long
/// enough not to spin during an outage.
const LISTENER_BACKOFF: std::time::Duration = std::time::Duration::from_secs(2);

/// Quiet time on a LISTEN connection before it is probed. A connection that
/// goes silent without a close (dead peer, dropped NAT entry) never errors on
/// its own, so only a round trip finds it.
const LISTENER_IDLE_PROBE: std::time::Duration = std::time::Duration::from_secs(15);

/// How long that round trip may take before the connection counts as lost.
const LISTENER_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// What differs between the cross-replica LISTEN loops. [`run_pg_listener`]
/// owns connecting, LISTENing, reconnecting, and the readiness/metric hooks
/// (including the connected state behind `rtdb_listener_*` and `/healthz`,
/// ENH-058); an implementor supplies only how it handles a (re)connect and a
/// notification.
#[async_trait::async_trait]
pub(crate) trait ListenerHandler: Send {
    /// Runs after every successful LISTEN, before the first notification is
    /// read. `reconnected` is false for the first connect and true for every
    /// later one: LISTEN/NOTIFY has no replay, so everything published while
    /// the previous connection was down is gone and a handler that cares must
    /// converge here instead.
    async fn on_connect(&mut self, _reconnected: bool) {}

    /// Runs when a live connection is reported lost, before the backoff.
    fn on_connection_lost(&mut self) {}

    async fn on_notification(&mut self, notification: PgNotification);
}

/// The one LISTEN loop every cross-replica listener runs on. sqlx 0.9's
/// `PgListener::recv` reconnects on its own after a lost connection without
/// reporting it, which would skip every `on_connect(true)` convergence step. The
/// loop therefore polls `try_recv` with eager reconnect switched off: a lost
/// connection is reported as `Ok(None)`, and breaking out to the outer loop is
/// what reconnects and re-runs `on_connect`.
pub(crate) async fn run_pg_listener<H: ListenerHandler>(
    pool: &PgPool,
    kind: NotifyListener,
    channels: &[&str],
    own_instance_id: &str,
    metrics: &Metrics,
    mut handler: H,
) {
    let name = kind.as_str();
    let mut ever_connected = false;
    metrics.listener_register(kind);
    loop {
        let mut listener = match PgListener::connect_with(pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "{name} listener: connect_with failed; retrying in {LISTENER_BACKOFF:?}"
                );
                tokio::time::sleep(LISTENER_BACKOFF).await;
                continue;
            }
        };
        if let Err(e) = listener.listen_all(channels.iter().copied()).await {
            tracing::error!(
                error = %e,
                "{name} listener: listen_all failed; retrying in {LISTENER_BACKOFF:?}"
            );
            tokio::time::sleep(LISTENER_BACKOFF).await;
            continue;
        }
        listener.eager_reconnect(false);
        metrics.listener_set_connected(kind, true);
        if ever_connected {
            metrics.record_notify_listener_reconnect(kind);
        }
        handler.on_connect(ever_connected).await;
        ever_connected = true;
        tracing::info!(
            "{name} listener: LISTENing on {channels:?} (instance_id={own_instance_id})"
        );
        #[cfg(any(test, feature = "test-support"))]
        for channel in channels {
            mark_listener_ready(own_instance_id, channel);
        }
        loop {
            match tokio::time::timeout(LISTENER_IDLE_PROBE, listener.try_recv()).await {
                Ok(Ok(Some(notification))) => handler.on_notification(notification).await,
                Ok(Ok(None)) => break,
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "{name} listener: recv failed");
                    break;
                }
                // Notifications arriving during the probe are buffered and
                // returned by the next `try_recv`.
                Err(_) => {
                    let probe = sqlx::query("SELECT 1").execute(&mut listener);
                    match tokio::time::timeout(LISTENER_PROBE_TIMEOUT, probe).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(e)) => {
                            tracing::warn!(error = %e, "{name} listener: probe failed");
                            break;
                        }
                        Err(_) => {
                            tracing::warn!("{name} listener: probe got no answer");
                            break;
                        }
                    }
                }
            }
        }
        metrics.listener_set_connected(kind, false);
        tracing::warn!("{name} listener: connection lost; reconnecting in {LISTENER_BACKOFF:?}");
        handler.on_connection_lost();
        tokio::time::sleep(LISTENER_BACKOFF).await;
    }
}

/// Payload of an `rtdb_schema` notification: the publisher's instance id (the
/// self-dedupe key) and the database whose schema changed.
#[derive(Deserialize)]
struct SchemaNotifyPayload {
    i: String,
    db: String,
    #[serde(default)]
    dropped: bool,
}

struct SchemaHandler {
    schemas: crate::db::SchemaCache,
    subs: Arc<crate::subs::SubscriptionManager>,
    committers: crate::committer::Committers,
    quotas: Arc<crate::quota::UsageCache>,
    own_instance_id: String,
}

#[async_trait::async_trait]
impl ListenerHandler for SchemaHandler {
    async fn on_connect(&mut self, reconnected: bool) {
        if reconnected {
            // Invalidations published during the gap are gone and no cached
            // entry can be trusted. The next `get` per database reloads from
            // Postgres.
            self.schemas.invalidate_all();
        }
    }

    async fn on_notification(&mut self, notification: PgNotification) {
        let payload = match serde_json::from_str::<SchemaNotifyPayload>(notification.payload()) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(error = %e, "schema listener: failed to decode payload");
                return;
            }
        };
        // Self-dedupe: the publisher already put the fresh schema in its own
        // cache; invalidating here would just force a wasteful reload.
        if payload.i == self.own_instance_id {
            return;
        }
        if payload.dropped {
            crate::ddl::evict_ensure_registry(&payload.db);
            self.schemas.invalidate(&payload.db).await;
            self.subs.drop_db(&payload.db).await;
            self.committers.drop_db(&payload.db).await;
            self.quotas.evict(&payload.db);
        } else {
            self.schemas.invalidate(&payload.db).await;
        }
    }
}

/// Long-lived LISTEN loop for the `rtdb_schema` channel (ARC-004). Spawned by
/// `AppState::new` only when `RTDB_MULTI_INSTANCE` is true. On a notification
/// from ANOTHER instance it invalidates THIS replica's in-memory schema cache
/// entry for that database; the next `schemas.get` reloads from Postgres. A
/// `dropped` notification also evicts the subscriptions, committer and quota
/// entry, the same eviction the deleting replica ran on itself. A
/// reconnect drops the whole cache (see `SchemaHandler::on_connect`).
/// Performs NO write and NO committer interaction.
pub async fn run_schema_listener(
    pool: PgPool,
    schemas: crate::db::SchemaCache,
    subs: Arc<crate::subs::SubscriptionManager>,
    committers: crate::committer::Committers,
    quotas: Arc<crate::quota::UsageCache>,
    own_instance_id: String,
    metrics: Arc<Metrics>,
) {
    let handler = SchemaHandler {
        schemas,
        subs,
        committers,
        quotas,
        own_instance_id: own_instance_id.clone(),
    };
    run_pg_listener(
        &pool,
        NotifyListener::Schema,
        &[SCHEMA_CHANNEL],
        &own_instance_id,
        &metrics,
        handler,
    )
    .await;
}

/// Long-lived LISTEN loop for the `rtdb_config` channel (ARC-201): converges
/// THIS replica's hot-config `ArcSwap` with patches persisted by OTHER
/// replicas, no restart. Spawned by `AppState::new` only when
/// `RTDB_MULTI_INSTANCE` is true — a single-instance deploy never pays the
/// `PgListener` connection. The payload is the publisher's instance id (the
/// self-dedupe key: the patcher already swapped its own `ArcSwap`).
///
/// Unlike the subscription path (ARC-205), convergence here needs no replay
/// sweep: a reload is idempotent and unconditional, so the listener reloads
/// after EVERY successful (re)connect — that single step both catches the
/// boot race (a patch persisted between this replica's boot-time `load_hot`
/// and its first LISTEN) and replays any notifications lost to a disconnect
/// gap. Each notification then triggers one reload, and a reload that fails
/// is retried until it succeeds (`reload_with_retry`). Reads only: no write
/// and no committer interaction.
pub async fn run_config_listener(
    pool: PgPool,
    hot: Arc<arc_swap::ArcSwap<crate::config::HotConfig>>,
    own_instance_id: String,
    metrics: Arc<Metrics>,
) {
    let handler = ConfigHandler {
        pool: pool.clone(),
        hot,
        own_instance_id: own_instance_id.clone(),
    };
    run_pg_listener(
        &pool,
        NotifyListener::Config,
        &[CONFIG_CHANNEL],
        &own_instance_id,
        &metrics,
        handler,
    )
    .await;
}

struct ConfigHandler {
    pool: PgPool,
    hot: Arc<arc_swap::ArcSwap<crate::config::HotConfig>>,
    own_instance_id: String,
}

#[async_trait::async_trait]
impl ListenerHandler for ConfigHandler {
    async fn on_connect(&mut self, _reconnected: bool) {
        reload_with_retry(
            &self.pool,
            &self.hot,
            &self.own_instance_id,
            LISTENER_BACKOFF,
        )
        .await;
    }

    fn on_connection_lost(&mut self) {
        #[cfg(any(test, feature = "test-support"))]
        mark_listener_ready(&self.own_instance_id, CONFIG_CONNECTION_LOST);
    }

    async fn on_notification(&mut self, notification: PgNotification) {
        // Self-dedupe: this replica already swapped its own ArcSwap in
        // patch_config before publishing.
        if notification.payload() == self.own_instance_id {
            return;
        }
        reload_with_retry(
            &self.pool,
            &self.hot,
            &self.own_instance_id,
            LISTENER_BACKOFF,
        )
        .await;
    }
}

/// One authoritative reload of the `rtdb_config` row into `hot`, retried
/// every `backoff` until it succeeds. Postgres never redelivers a consumed
/// notification, so a failed reload (a pool acquire timeout, an undecodable
/// row) must not be dropped: this replica would keep stale limits until an
/// unrelated later patch. While a retry waits, further notifications only
/// queue on the listener connection and resolve to idempotent reloads once
/// this returns.
#[cfg_attr(not(any(test, feature = "test-support")), allow(unused_variables))]
async fn reload_with_retry(
    pool: &PgPool,
    hot: &Arc<arc_swap::ArcSwap<crate::config::HotConfig>>,
    instance_id: &str,
    backoff: std::time::Duration,
) {
    loop {
        match crate::config::reload_hot_into(pool, hot).await {
            Ok(()) => return,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "config listener: reload failed; retrying in {:?}",
                    backoff
                );
                #[cfg(any(test, feature = "test-support"))]
                mark_listener_ready(instance_id, CONFIG_RELOAD_FAILED);
                tokio::time::sleep(backoff).await;
            }
        }
    }
}

/// Long-lived LISTEN loop for the `rtdb_write_sets` channel (ARC-001). Spawned
/// by `AppState::new` only when `RTDB_MULTI_INSTANCE` is true. For each
/// non-self notification it loads the write set (inline or from the spool) and
/// merges it into the database's pending slot. One worker per database with
/// work resolves the schema and re-runs THIS replica's subscriptions against
/// it — the same `subs.fan_out` call the committer makes locally.
///
/// Performs NO write and NO committer interaction: `fan_out` issues read
/// queries only, and reads are safe outside the serialized turn under READ
/// COMMITTED. The single-writer invariant is intact — this is a second
/// *reader*, not a second writer.
///
/// ## Reconnect gap (ARC-205)
///
/// LISTEN/NOTIFY has no replay: every `rtdb_write_sets` notification
/// published while this listener is disconnected is lost, and a lost
/// notification means a shadow replica's subscriptions stay stale until the
/// next write touches their tables. The reconnect path therefore converges
/// instead of replaying: on the first successful re-LISTEN after a connection
/// loss it re-runs EVERY subscription on every database that has one
/// (`queue_all_dbs`, which drives `SubscriptionManager::refan`) — bounded by the
/// live subscription set, read-only, and idempotent (each re-run pushes only
/// when the canonical result actually changed). Each reconnect is counted on
/// the Prometheus scrape (`rtdb_listener_reconnects_total{listener="write_set"}`,
/// plus the deprecated `rtdb_notify_write_set_reconnects_total` alias).
pub async fn run_write_set_listener(
    pool: PgPool,
    subs: Arc<crate::subs::SubscriptionManager>,
    schemas: crate::db::SchemaCache,
    own_instance_id: String,
    metrics: Arc<Metrics>,
) {
    let handler = WriteSetHandler {
        pool: pool.clone(),
        subs,
        schemas,
        own_instance_id: own_instance_id.clone(),
        metrics: metrics.clone(),
        slots: WriteSetSlots::default(),
        workers: JoinSet::new(),
    };
    run_pg_listener(
        &pool,
        NotifyListener::WriteSet,
        &[WRITE_SET_CHANNEL],
        &own_instance_id,
        &metrics,
        handler,
    )
    .await;
}

/// Pause before the single retry of a failed schema fetch while applying a
/// write-set invalidation.
const SCHEMA_FETCH_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(200);

/// Docs or ops one pending write set may hold before it becomes a full re-run.
const PENDING_DOCS_MAX: usize = 10_000;

/// The invalidations of one database that its worker has not applied yet.
#[derive(Default)]
struct PendingInvalidation {
    write_set: WriteSet,
    /// Re-run every subscription; `write_set` is then unused.
    all: bool,
    invalidate_schema: bool,
}

/// Whether `a` names a table as a whole (no docs) for which `b` lists docs.
fn hides_whole_table(a: &WriteSet, b: &WriteSet) -> bool {
    let has_docs = |set: &WriteSet, table: &str| set.docs.iter().any(|(t, _)| t == table);
    a.tables
        .iter()
        .any(|table| !has_docs(a, table) && has_docs(b, table))
}

impl PendingInvalidation {
    fn merge(&mut self, later: PendingInvalidation) {
        self.invalidate_schema |= later.invalidate_schema;
        // A table without docs means all of its rows. A union with another
        // set's docs for that table would narrow it and lose pushes.
        self.all |= later.all
            || hides_whole_table(&self.write_set, &later.write_set)
            || hides_whole_table(&later.write_set, &self.write_set);
        if !self.all {
            self.write_set.absorb(later.write_set);
            // `ops` grows with every write, also to a doc already listed.
            self.all = self.write_set.docs.len() > PENDING_DOCS_MAX
                || self.write_set.ops.len() > PENDING_DOCS_MAX;
        }
        if self.all {
            self.write_set = WriteSet::default();
        }
    }
}

/// One entry per database with a live worker. The entry is `None` while the
/// worker applies what it took; the worker removes it, under this lock, when
/// it finds nothing more.
type WriteSetSlots = Arc<Mutex<HashMap<String, Option<PendingInvalidation>>>>;

fn lock_slots(
    slots: &WriteSetSlots,
) -> MutexGuard<'_, HashMap<String, Option<PendingInvalidation>>> {
    slots.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a write-set worker needs to re-run one database's subscriptions.
#[derive(Clone)]
struct Refanner {
    pool: PgPool,
    subs: Arc<crate::subs::SubscriptionManager>,
    schemas: crate::db::SchemaCache,
}

impl Refanner {
    async fn run(self, db: String, slots: WriteSetSlots) {
        loop {
            let pending = {
                let mut slots = lock_slots(&slots);
                let pending = slots.get_mut(&db).and_then(Option::take);
                if pending.is_none() {
                    slots.remove(&db);
                }
                pending
            };
            let Some(pending) = pending else {
                return;
            };
            self.apply(&db, pending).await;
        }
    }

    async fn apply(&self, db: &str, pending: PendingInvalidation) {
        if pending.invalidate_schema {
            self.schemas.invalidate(db).await;
        }
        let (schema, schema_recovered) = match self.schemas.get(&self.pool, db).await {
            Ok(schema) => (schema, false),
            Err(first) => {
                tokio::time::sleep(SCHEMA_FETCH_RETRY_DELAY).await;
                match self.schemas.get(&self.pool, db).await {
                    Ok(schema) => (schema, true),
                    Err(e) => {
                        tracing::warn!(
                            db = %db,
                            first_error = %first,
                            error = %e,
                            "write-set listener: schema fetch failed twice; skipping invalidation"
                        );
                        return;
                    }
                }
            }
        };
        // A recovered fetch means the first failure may have hidden a schema
        // change, so converge the db instead of trusting the write set.
        if pending.all || schema_recovered {
            self.subs.refan(&self.pool, db, &schema).await;
        } else {
            self.subs
                .fan_out(&self.pool, db, &schema, &pending.write_set)
                .await;
        }
    }
}

/// Decodes notifications and hands each database's invalidations to a worker
/// of its own, so one database's re-runs never hold back another's.
struct WriteSetHandler {
    pool: PgPool,
    subs: Arc<crate::subs::SubscriptionManager>,
    schemas: crate::db::SchemaCache,
    own_instance_id: String,
    metrics: Arc<Metrics>,
    slots: WriteSetSlots,
    /// Dropping the handler aborts the workers.
    workers: JoinSet<()>,
}

impl WriteSetHandler {
    fn queue(&mut self, db: String, invalidation: PendingInvalidation) {
        while self.workers.try_join_next().is_some() {}
        {
            let mut slots = lock_slots(&self.slots);
            if let Some(slot) = slots.get_mut(&db) {
                match slot {
                    Some(pending) => pending.merge(invalidation),
                    None => *slot = Some(invalidation),
                }
                return;
            }
            slots.insert(db.clone(), Some(invalidation));
        }
        let refanner = Refanner {
            pool: self.pool.clone(),
            subs: self.subs.clone(),
            schemas: self.schemas.clone(),
        };
        self.workers.spawn(refanner.run(db, self.slots.clone()));
    }

    /// Queues a full re-run of every database with a subscription shard
    /// (ARC-205).
    async fn queue_all_dbs(&mut self) {
        for db in self.subs.dbs_with_subs().await {
            self.queue(
                db,
                PendingInvalidation {
                    all: true,
                    ..PendingInvalidation::default()
                },
            );
        }
    }
}

#[async_trait::async_trait]
impl ListenerHandler for WriteSetHandler {
    async fn on_connect(&mut self, reconnected: bool) {
        if reconnected {
            // ARC-205: the previous LISTEN connection died and everything
            // published on `rtdb_write_sets` while it was down is gone.
            // Re-fan-out every live subscription instead of replaying. The
            // sweep re-runs unconditionally rather than diffing against
            // notification timestamps, so notifications published between
            // listen_all and here are covered too.
            self.metrics.record_notify_write_set_reconnect();
            self.queue_all_dbs().await;
        }
    }

    async fn on_notification(&mut self, notification: PgNotification) {
        let raw = notification.payload().to_string();
        let json = if raw.starts_with('{') {
            raw
        } else {
            let Ok(id) = raw.parse::<uuid::Uuid>() else {
                tracing::warn!("write-set listener: payload was neither JSON nor a row id");
                return;
            };
            match crate::forward::spool_load_broadcast(&self.pool, id, "writeset").await {
                Some(body) => body,
                None => {
                    // The row is gone or unreadable, so the db it named is
                    // unknown: converge every live subscription rather than
                    // drop the invalidation.
                    tracing::warn!(
                        spool_id = %id,
                        "write-set listener: spooled write set unavailable; re-running every subscription"
                    );
                    self.queue_all_dbs().await;
                    return;
                }
            }
        };
        let payload = match serde_json::from_str::<WriteSetNotifyPayload>(&json) {
            Ok(p) => p,
            Err(e) => {
                // Version skew between replicas — skip, never fatal.
                tracing::warn!(
                    error = %e,
                    "write-set listener: failed to decode payload; skipping"
                );
                return;
            }
        };
        // Self-notification dedupe: this replica already fanned out inside
        // its own committer turn.
        if payload.instance_id == self.own_instance_id {
            return;
        }
        if !self.subs.has_db(&payload.db).await {
            return;
        }
        // Push, restore and migrate name tables only. Their schema notice
        // arrives on another listener, which may not have run yet.
        let invalidate_schema = payload.write_set.docs.is_empty();
        let mut invalidation = PendingInvalidation {
            invalidate_schema,
            ..PendingInvalidation::default()
        };
        if payload.all {
            invalidation.all = true;
        } else {
            invalidation.write_set = payload.write_set;
        }
        self.queue(payload.db, invalidation);
    }
}

struct OpFeedHandler {
    op_feed: Arc<OpFeed>,
    own_instance_id: String,
}

#[async_trait::async_trait]
impl ListenerHandler for OpFeedHandler {
    async fn on_connect(&mut self, reconnected: bool) {
        if reconnected {
            // The op feed is best-effort and never replays.
            tracing::warn!(
                "op-feed listener reconnected; peer events published during the gap were not received"
            );
        }
    }

    async fn on_notification(&mut self, notification: PgNotification) {
        // ARC-006: the payload is either a batch array (the current shape) or
        // a single object (a peer mid-rolling-deploy still on the
        // pre-batching one-NOTIFY-per-op sender). `untagged` tries each
        // variant in turn, so both shapes decode without a version flag on
        // the wire.
        let payloads = match serde_json::from_str::<OpNotifyPayloadOrBatch>(notification.payload())
        {
            Ok(OpNotifyPayloadOrBatch::Batch(batch)) => batch,
            Ok(OpNotifyPayloadOrBatch::Single(single)) => vec![single],
            Err(e) => {
                // A malformed payload most likely means a version skew between
                // replicas (a newer field a peer sends that this process
                // doesn't know). Skip it; never kill the listener.
                tracing::warn!(
                    error = %e,
                    "op-feed listener: failed to decode payload; skipping"
                );
                return;
            }
        };
        for payload in payloads {
            // Self-notification dedupe: a process always receives its own
            // `pg_notify`. The local `publish` already put this event in the
            // ring, so re-injecting would double-count it.
            if payload.instance_id == self.own_instance_id {
                continue;
            }
            let event = OpEvent {
                db: payload.db,
                table: payload.table,
                doc_id: payload.doc_id,
                kind: payload.kind,
                ts: payload.ts,
                owner: payload.owner,
                // Re-stamped with this feed's (seq, epoch) on inject.
                seq: 0,
                feed_epoch: String::new(),
            };
            self.op_feed.publish_injected(event).await;
        }
    }
}

/// Long-lived LISTEN loop for the `rtdb_ops` channel. Spawned by `AppState::new`
/// only when `RTDB_MULTI_INSTANCE` is true. For each notification: decode the
/// payload, skip self-notifications (dedupe), reconstruct the `OpEvent`, and
/// inject it into the local `OpFeed` ring + broadcast. Performs NO write and NO
/// committer interaction — the single-writer invariant is intact.
///
/// Resilient: a connect/listen error is logged at `error!` and retried with a
/// 2s backoff, and a lost connection reconnects through `run_pg_listener`. The
/// feed is best-effort, so events published during a gap are not replayed.
pub async fn run_listener(
    pool: PgPool,
    op_feed: std::sync::Arc<OpFeed>,
    own_instance_id: String,
    metrics: Arc<Metrics>,
) {
    let handler = OpFeedHandler {
        op_feed,
        own_instance_id: own_instance_id.clone(),
    };
    run_pg_listener(
        &pool,
        NotifyListener::OpFeed,
        &[OP_FEED_CHANNEL],
        &own_instance_id,
        &metrics,
        handler,
    )
    .await;
}

struct PresenceHandler {
    presence: Arc<PresenceManager>,
    parts: PresenceParts,
    own_instance_id: String,
}

#[async_trait::async_trait]
impl ListenerHandler for PresenceHandler {
    async fn on_connect(&mut self, reconnected: bool) {
        if reconnected {
            self.parts = PresenceParts::default();
            // Peers re-publish full room snapshots on their broadcast
            // interval, so presence converges without a sweep here.
            tracing::warn!(
                "presence listener reconnected; peer snapshots published during the gap were not received"
            );
        }
    }

    async fn on_notification(&mut self, notification: PgNotification) {
        let Some(json) = self.parts.accept(notification.payload()) else {
            return;
        };
        let payload = match serde_json::from_str::<PresenceNotifyPayload>(&json) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "presence listener: failed to decode payload; skipping"
                );
                return;
            }
        };
        // Self-notification dedupe: same contract as the op-feed listener. A
        // process always receives its own `pg_notify`. For presence, ingest
        // would only duplicate members the local `peers` map already has under
        // this instance id (which never happens — local members aren't in
        // `peers`), so dedupe is defensive rather than load-bearing here, but
        // skip for clarity.
        if payload.instance_id == self.own_instance_id {
            return;
        }
        self.presence
            .ingest_peer_snapshot(
                &payload.instance_id,
                &payload.db,
                &payload.room,
                payload.seq,
                payload.members,
            )
            .await;
    }
}

/// Long-lived LISTEN loop for the `rtdb_presence` channel (ENH-022 Stage 3).
/// Spawned by `AppState::new` only when BOTH `RTDB_MULTI_INSTANCE` and
/// `RTDB_PRESENCE_ENABLED` are true. For each notification: decode the
/// [`PresenceNotifyPayload`], skip self-notifications (the origin instance is
/// already the source of those members locally), and call
/// `PresenceManager::ingest_peer_snapshot` to refresh the shadow map entry +
/// `last_beat` and mark the room dirty so the next flush broadcasts the union.
///
/// Performs NO write and NO committer interaction — peer presence lives only
/// in the in-memory shadow map inside `PresenceManager`. The single-writer
/// invariant is intact; this listener is a second *reader* of the NOTIFY
/// channel, not a second writer of document tables.
pub async fn run_presence_listener(
    pool: PgPool,
    presence: Arc<PresenceManager>,
    own_instance_id: String,
    metrics: Arc<Metrics>,
) {
    let handler = PresenceHandler {
        presence,
        parts: PresenceParts::default(),
        own_instance_id: own_instance_id.clone(),
    };
    run_pg_listener(
        &pool,
        NotifyListener::Presence,
        &[PRESENCE_CHANNEL],
        &own_instance_id,
        &metrics,
        handler,
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending(tables: &[&str], docs: &[(&str, &str)]) -> PendingInvalidation {
        let mut invalidation = PendingInvalidation::default();
        invalidation.write_set.tables = tables.iter().map(|t| t.to_string()).collect();
        invalidation.write_set.docs = docs
            .iter()
            .map(|(t, id)| (t.to_string(), id.to_string()))
            .collect();
        invalidation
    }

    #[test]
    fn merged_write_sets_union_their_tables_and_docs() {
        let mut merged = pending(&["a"], &[("a", "1")]);
        merged.merge(pending(&["a", "b"], &[("a", "2")]));
        assert!(!merged.all);
        assert_eq!(merged.write_set.tables.len(), 2);
        assert_eq!(merged.write_set.docs.len(), 2);
    }

    /// A table named without docs means the whole table; a union with docs
    /// for it would narrow it and lose pushes.
    #[test]
    fn a_table_without_docs_merged_with_its_docs_reruns_everything() {
        for (first, second) in [
            (pending(&["a"], &[]), pending(&["a"], &[("a", "1")])),
            (pending(&["a"], &[("a", "1")]), pending(&["a"], &[])),
        ] {
            let mut merged = first;
            merged.merge(second);
            assert!(merged.all);
        }
    }

    #[test]
    fn a_merged_write_set_past_the_doc_limit_reruns_everything() {
        let mut merged = pending(&["a"], &[("a", "first")]);
        let ids: Vec<String> = (0..PENDING_DOCS_MAX).map(|i| i.to_string()).collect();
        let docs: Vec<(&str, &str)> = ids.iter().map(|id| ("a", id.as_str())).collect();
        merged.merge(pending(&["a"], &docs));
        assert!(merged.all);
        assert!(merged.write_set.docs.is_empty());
    }

    #[test]
    fn repeated_writes_of_one_doc_past_the_limit_rerun_everything() {
        let mut merged = pending(&["a"], &[("a", "1")]);
        let mut again = pending(&["a"], &[("a", "1")]);
        again.write_set.ops = vec![
            DocOp {
                table: "a".to_string(),
                id: "1".to_string(),
                kind: OpKind::Patch,
            };
            PENDING_DOCS_MAX + 1
        ];
        merged.merge(again);
        assert!(merged.all);
    }

    /// `publish_schema_changed` sends a JSON object. The listener once decoded
    /// it as a `(String, String)` tuple, which serde_json rejects for a map, so
    /// every cross-replica schema invalidation was logged and dropped.
    #[test]
    fn schema_payload_decodes_the_shape_the_publisher_sends() {
        let sent = serde_json::json!({ "i": "replica-a", "db": "tenant1" }).to_string();

        let decoded: SchemaNotifyPayload = serde_json::from_str(&sent).expect("decode object");
        assert_eq!(decoded.i, "replica-a");
        assert_eq!(decoded.db, "tenant1");

        assert!(
            serde_json::from_str::<(String, String)>(&sent).is_err(),
            "the old tuple decode must keep failing, or this test no longer pins the fix"
        );
    }
}
