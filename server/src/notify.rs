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

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::PgListener;

use crate::db::now_ms;
use crate::op_feed::{OpEvent, OpFeed};
use crate::presence::{PresenceManager, PresenceNotifyPayload};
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
/// (ARC-004). After a replica pushes/migrates/restores a schema, it publishes
/// `{"i": instance_id, "db": db}` here so every OTHER replica invalidates its
/// in-memory [`crate::db::SchemaCache`] entry; the next read reloads from
/// Postgres. Server-internal payload — not part of the wire protocol.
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
            Err(_) => return,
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

/// Publish a schema-changed notification (ARC-004), best-effort. Called after a
/// successful `schemas.put` on push, restore, and migrate arms (multi-instance
/// only). Receivers self-dedupe by `instance_id` — the publisher already put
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

/// Long-lived LISTEN loop for the `rtdb_schema` channel (ARC-004). Spawned by
/// `AppState::new` only when `RTDB_MULTI_INSTANCE` is true. On a notification
/// from ANOTHER instance it invalidates THIS replica's in-memory schema cache
/// entry for that database; the next `schemas.get` reloads from Postgres.
/// Performs NO write and NO committer interaction.
pub async fn run_schema_listener(
    pool: PgPool,
    schemas: crate::db::SchemaCache,
    own_instance_id: String,
) {
    let backoff = std::time::Duration::from_secs(2);
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "schema listener: connect_with failed; retrying in {:?}",
                    backoff
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
        };
        if let Err(e) = listener.listen_all([SCHEMA_CHANNEL]).await {
            tracing::error!(
                error = %e,
                "schema listener: listen_all failed; retrying in {:?}",
                backoff
            );
            tokio::time::sleep(backoff).await;
            continue;
        }
        tracing::info!(
            "schema listener: LISTENing on '{}' for cross-replica schema invalidation (instance_id={})",
            SCHEMA_CHANNEL,
            own_instance_id
        );
        loop {
            let notif = match listener.recv().await {
                Ok(n) => n,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "schema listener: recv failed; reconnecting in {:?}",
                        backoff
                    );
                    break;
                }
            };
            let payload: Result<(String, String), _> = serde_json::from_str(notif.payload());
            let (instance_id, db) = match payload {
                Ok((i, db)) => (i, db),
                Err(e) => {
                    tracing::warn!(error = %e, "schema listener: failed to decode payload");
                    continue;
                }
            };
            // Self-dedupe: the publisher already put the fresh schema in its
            // own cache; invalidating here would just force a wasteful reload.
            if instance_id == own_instance_id {
                continue;
            }
            schemas.invalidate(&db).await;
        }
    }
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
///
/// sqlx 0.9's `PgListener::recv` reconnects on its own after a lost connection
/// without reporting it, which would skip the reload-on-reconnect above. The
/// loop therefore polls `try_recv` with eager reconnect switched off: a lost
/// connection is reported as `Ok(None)`, and breaking out to the outer loop
/// is what reconnects and reloads.
pub async fn run_config_listener(
    pool: PgPool,
    hot: Arc<arc_swap::ArcSwap<crate::config::HotConfig>>,
    own_instance_id: String,
) {
    let backoff = std::time::Duration::from_secs(2);
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "config listener: connect_with failed; retrying in {:?}",
                    backoff
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
        };
        if let Err(e) = listener.listen_all([CONFIG_CHANNEL]).await {
            tracing::error!(
                error = %e,
                "config listener: listen_all failed; retrying in {:?}",
                backoff
            );
            tokio::time::sleep(backoff).await;
            continue;
        }
        listener.eager_reconnect(false);
        // Reload-on-(re)connect: boot catch-up and disconnect-gap replay in
        // one idempotent step (see the doc above).
        reload_with_retry(&pool, &hot, &own_instance_id, backoff).await;
        tracing::info!(
            "config listener: LISTENing on '{}' for cross-replica hot-config coherence (instance_id={})",
            CONFIG_CHANNEL,
            own_instance_id
        );
        loop {
            let notif = match listener.try_recv().await {
                Ok(Some(n)) => n,
                Ok(None) => {
                    tracing::warn!(
                        "config listener: connection lost; reconnecting in {:?}",
                        backoff
                    );
                    #[cfg(any(test, feature = "test-support"))]
                    mark_listener_ready(&own_instance_id, CONFIG_CONNECTION_LOST);
                    break;
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "config listener: recv failed; reconnecting in {:?}",
                        backoff
                    );
                    break;
                }
            };
            // Self-dedupe: this replica already swapped its own ArcSwap in
            // patch_config before publishing.
            if notif.payload() == own_instance_id {
                continue;
            }
            reload_with_retry(&pool, &hot, &own_instance_id, backoff).await;
        }
        tokio::time::sleep(backoff).await;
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
/// non-self notification it loads the write set (inline or from the spool),
/// resolves the database's schema, and re-runs THIS replica's subscriptions
/// against it — the same `subs.fan_out` call the committer makes locally.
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
/// (`refan_all_dbs`, which drives `SubscriptionManager::refan`) — bounded by the
/// live subscription set, read-only, and idempotent (each re-run pushes only
/// when the canonical result actually changed). Each reconnect is counted on
/// the Prometheus scrape (`rtdb_notify_write_set_reconnects_total`).
pub async fn run_write_set_listener(
    pool: PgPool,
    subs: Arc<crate::subs::SubscriptionManager>,
    schemas: crate::db::SchemaCache,
    own_instance_id: String,
    metrics: Arc<crate::metrics::Metrics>,
) {
    let backoff = std::time::Duration::from_secs(2);
    // False until the first successful LISTEN; flipped after each successful
    // connect+listen, so the very next success after a connection loss runs
    // the ARC-205 convergence sweep exactly once per gap.
    let mut ever_connected = false;
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "write-set listener: connect_with failed; retrying in {:?}",
                    backoff
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
        };
        if let Err(e) = listener.listen_all([WRITE_SET_CHANNEL]).await {
            tracing::error!(
                error = %e,
                "write-set listener: listen_all failed; retrying in {:?}",
                backoff
            );
            tokio::time::sleep(backoff).await;
            continue;
        }
        // sqlx 0.9 reconnects inside `recv()` without reporting a lost
        // connection, which would skip the sweep below on every reconnect;
        // `try_recv` reports it, and breaking out is what brings the loop
        // back here.
        listener.eager_reconnect(false);
        if ever_connected {
            // ARC-205: the previous LISTEN connection died and everything
            // published on `rtdb_write_sets` while it was down is gone.
            // Re-fan-out every live subscription instead of replaying, count
            // the reconnect, then resume the recv loop — new notifications
            // already published between listen_all and here are also covered,
            // because the sweep re-runs unconditionally rather than
            // diffing against notification timestamps.
            metrics.record_notify_write_set_reconnect();
            refan_all_dbs(&pool, &subs, &schemas).await;
        }
        ever_connected = true;
        tracing::info!(
            "write-set listener: LISTENing on '{}' for cross-replica subscription invalidation (instance_id={})",
            WRITE_SET_CHANNEL,
            own_instance_id
        );
        #[cfg(any(test, feature = "test-support"))]
        mark_listener_ready(&own_instance_id, WRITE_SET_CHANNEL);
        loop {
            let notif = match listener.try_recv().await {
                Ok(Some(n)) => n,
                Ok(None) => break,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "write-set listener: recv failed; reconnecting in {:?}",
                        backoff
                    );
                    break;
                }
            };
            let raw = notif.payload().to_string();
            let json = if raw.starts_with('{') {
                raw
            } else {
                let Ok(id) = raw.parse::<uuid::Uuid>() else {
                    tracing::warn!("write-set listener: payload was neither JSON nor a row id");
                    continue;
                };
                match crate::forward::spool_load_broadcast(&pool, id, "writeset").await {
                    Some(body) => body,
                    None => continue,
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
                    continue;
                }
            };
            // Self-notification dedupe: this replica already fanned out inside
            // its own committer turn.
            if payload.instance_id == own_instance_id {
                continue;
            }
            if !subs.has_db(&payload.db).await {
                continue;
            }
            let schema = match schemas.get(&pool, &payload.db).await {
                Ok(schema) => schema,
                Err(e) => {
                    tracing::warn!(
                        db = %payload.db,
                        error = %e,
                        "write-set listener: schema fetch failed; skipping invalidation"
                    );
                    continue;
                }
            };
            subs.fan_out(&pool, &payload.db, &schema, &payload.write_set)
                .await;
        }
        tracing::warn!(
            "write-set listener: connection lost; reconnecting in {:?}",
            backoff
        );
        tokio::time::sleep(backoff).await;
    }
}

/// Re-run every subscription on every database that has one (ARC-205) — the
/// write-set listener's reconnect convergence sweep. Bounded by the set of
/// dbs with live subscriptions; a db whose schema can no longer be resolved
/// (e.g. it was deleted during the gap) is skipped with a warn, matching the
/// per-notification schema-fetch failure posture above. Read-only: no write,
/// no committer interaction.
async fn refan_all_dbs(
    pool: &PgPool,
    subs: &crate::subs::SubscriptionManager,
    schemas: &crate::db::SchemaCache,
) {
    for db in subs.dbs_with_subs().await {
        let schema = match schemas.get(pool, &db).await {
            Ok(schema) => schema,
            Err(e) => {
                tracing::warn!(
                    db = %db,
                    error = %e,
                    "write-set listener: reconnect re-fan-out schema fetch failed; skipping db"
                );
                continue;
            }
        };
        subs.refan(pool, &db, &schema).await;
    }
}

/// Long-lived LISTEN loop for the `rtdb_ops` channel. Spawned by `AppState::new`
/// only when `RTDB_MULTI_INSTANCE` is true. For each notification: decode the
/// payload, skip self-notifications (dedupe), reconstruct the `OpEvent`, and
/// inject it into the local `OpFeed` ring + broadcast. Performs NO write and NO
/// committer interaction — the single-writer invariant is intact.
///
/// Resilient: a connect/listen error is logged at `error!` and retried with a
/// 2s backoff. The listener is the whole point of cross-instance fan-out, so a
/// transient Postgres blip must not kill it silently — it reconnects and keeps
/// mirroring events once Postgres is reachable again. Bounded-growth backoff
/// caps at 2s (short enough that a brief restart recovers within one tick;
/// long enough not to spin during an outage).
pub async fn run_listener(pool: PgPool, op_feed: std::sync::Arc<OpFeed>, own_instance_id: String) {
    let backoff = std::time::Duration::from_secs(2);
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "notify listener: connect_with failed; retrying in {:?}",
                    backoff
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
        };
        if let Err(e) = listener.listen_all([OP_FEED_CHANNEL]).await {
            tracing::error!(
                error = %e,
                "notify listener: listen_all failed; retrying in {:?}",
                backoff
            );
            tokio::time::sleep(backoff).await;
            continue;
        }
        tracing::info!(
            "notify listener: LISTENing on '{}' for cross-instance op-feed (instance_id={})",
            OP_FEED_CHANNEL,
            own_instance_id
        );
        // `recv` resolves to `Err` on a connection failure. Reconnect from the
        // top — the loop re-runs `connect_with` + `listen_all` and resumes.
        loop {
            let notif = match listener.recv().await {
                Ok(n) => n,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "notify listener: recv failed; reconnecting in {:?}",
                        backoff
                    );
                    break;
                }
            };
            // ARC-006: the payload is either a batch array (the current
            // shape) or a single object (a peer mid-rolling-deploy still on
            // the pre-batching one-NOTIFY-per-op sender). `untagged` tries
            // each variant in turn, so both shapes decode without a version
            // flag on the wire.
            let payloads = match serde_json::from_str::<OpNotifyPayloadOrBatch>(notif.payload()) {
                Ok(OpNotifyPayloadOrBatch::Batch(batch)) => batch,
                Ok(OpNotifyPayloadOrBatch::Single(single)) => vec![single],
                Err(e) => {
                    // A malformed payload most likely means a version skew
                    // between replicas (a newer field a peer sends that this
                    // process doesn't know). Skip it; never kill the listener.
                    tracing::warn!(
                        error = %e,
                        "notify listener: failed to decode payload; skipping"
                    );
                    continue;
                }
            };
            for payload in payloads {
                // Self-notification dedupe: a process always receives its own
                // `pg_notify`. The local `publish` already put this event in
                // the ring, so re-injecting would double-count it.
                if payload.instance_id == own_instance_id {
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
                op_feed.publish_injected(event).await;
            }
        }
        tracing::warn!(
            "notify listener: connection lost; reconnecting in {:?}",
            backoff
        );
        tokio::time::sleep(backoff).await;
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
///
/// Resilient: same connect/listen error + 2s backoff loop as
/// [`run_listener`]; the presence listener is the whole point of cross-
/// instance presence, so a transient Postgres blip must not kill it silently.
pub async fn run_presence_listener(
    pool: PgPool,
    presence: Arc<PresenceManager>,
    own_instance_id: String,
) {
    let backoff = std::time::Duration::from_secs(2);
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "presence listener: connect_with failed; retrying in {:?}",
                    backoff
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
        };
        if let Err(e) = listener.listen_all([PRESENCE_CHANNEL]).await {
            tracing::error!(
                error = %e,
                "presence listener: listen_all failed; retrying in {:?}",
                backoff
            );
            tokio::time::sleep(backoff).await;
            continue;
        }
        tracing::info!(
            "presence listener: LISTENing on '{}' for cross-instance presence (instance_id={})",
            PRESENCE_CHANNEL,
            own_instance_id
        );
        loop {
            let notif = match listener.recv().await {
                Ok(n) => n,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "presence listener: recv failed; reconnecting in {:?}",
                        backoff
                    );
                    break;
                }
            };
            let payload = match serde_json::from_str::<PresenceNotifyPayload>(notif.payload()) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "presence listener: failed to decode payload; skipping"
                    );
                    continue;
                }
            };
            // Self-notification dedupe: same contract as the op-feed listener.
            // A process always receives its own `pg_notify`; the local op
            // already published into the local ring, so re-injecting would
            // double-count. For presence, ingest would only duplicate members
            // the local `peers` map already has under this instance id (which
            // never happens — local members aren't in `peers`), so dedupe is
            // defensive rather than load-bearing here, but skip for clarity.
            if payload.instance_id == own_instance_id {
                continue;
            }
            presence
                .ingest_peer_snapshot(
                    &payload.instance_id,
                    &payload.db,
                    &payload.room,
                    payload.members,
                )
                .await;
        }
        tracing::warn!(
            "presence listener: connection lost; reconnecting in {:?}",
            backoff
        );
        tokio::time::sleep(backoff).await;
    }
}
