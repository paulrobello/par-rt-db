//! Transient, in-memory, connection-bound presence (ENH-015). Per-db "rooms"
//! of ephemeral per-session state. NOT committer-bound, NOT durable, NOT
//! persisted. Driven by `/sync` connection lifecycle; broadcasts over each
//! connection's existing `out_tx`.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::ws::Outbound;
use tokio::sync::Mutex;

use crate::error::RtDbError;
use crate::metrics::Metrics;
use crate::protocol::{AuthedUser, PresenceMember, ServerMessage};
use crate::subs::ConnId;

/// ENH-022 Stage 3: one NOTIFY payload per `(db, room)` snapshot published on
/// the `rtdb_presence` channel. `instance_id` is the origin replica's id
/// (self-dedupe); `members` is the origin's FULL local snapshot for that room
/// (a delta would need reconciliation; a full snapshot is idempotent and
/// small — rooms are capped at `max_room_size`). `camelCase` on the wire for
/// consistency with the Stage 2 op-feed payload. Defined here (not in
/// `notify.rs`) so the presence listener can import it without a circular
/// dependency on presence's types.
mod model;

#[cfg(test)]
mod tests;

pub(crate) use model::PresenceParts;
pub use model::{PresenceConfig, PresenceNotifyPayload, RoomInspect};

use model::{
    DbPresence, PeerSnapshot, Session, diff_members, split_notify_payload, supports_presence_delta,
};

pub struct PresenceManager {
    dbs: Mutex<HashMap<String, Arc<Mutex<DbPresence>>>>,
    /// Rooms that need a broadcast on the next flush.
    dirty: Mutex<HashSet<(String, String)>>, // (db, room)
    metrics: Option<Arc<Metrics>>,
    config: PresenceConfig,
    /// ENH-022 Stage 3: cross-instance presence gossip. When `multi_instance`
    /// is on, every dirty room publishes its local snapshot to peers over
    /// `pg_notify('rtdb_presence', …)` and a per-process LISTEN task feeds
    /// peer notifications back into this map. Keyed `(db, room) → instance_id
    /// → PeerSnapshot`. Empty and unused in single-instance mode.
    peers: Mutex<HashMap<(String, String), HashMap<String, PeerSnapshot>>>,
    /// True when `RTDB_MULTI_INSTANCE=true`. Gates every gossip publish,
    /// ingest, union, and sweep so a single-instance deploy is byte-identical
    /// to pre-Stage-3.
    multi_instance: bool,
    /// This process's replica id. Tags presence NOTIFY payloads so a receiver
    /// can skip its own self-echoed notifications (Postgres delivers a
    /// session's own `pg_notify` back to it).
    instance_id: String,
    /// Numbers this process's split gossip payloads.
    next_message_id: AtomicU64,
    /// Numbers this process's room snapshots. Starts at the epoch time in
    /// microseconds: `instance_id` can be fixed, and a restarted replica
    /// counting from 0 would be ignored until its old entries expired.
    next_snapshot_seq: AtomicU64,
    /// Cloned `PgPool` used for best-effort `pg_notify` publishes from the
    /// mutation ops and the beat task. Held on the manager so every op
    /// site can publish without threading the pool through each call.
    pool: Option<sqlx::PgPool>,
}

/// Construction, per-shard state access, validation, and the membership
/// mutation ops driven by the `/sync` connection lifecycle: `join`,
/// `update_state`, `leave`, `remove_conn` (disconnect), `drop_db`
/// (delete-db), and the dirty-room mark shared by every mutation op.
impl PresenceManager {
    /// Construct a presence manager. The last three args wire ENH-022 Stage 3
    /// cross-instance gossip: `multi_instance` gates the whole layer (false ⇒
    /// single-instance byte-identical behavior, no NOTIFY, no peer map);
    /// `instance_id` tags NOTIFY payloads for self-dedupe; `pool` is used for
    /// the best-effort `pg_notify` publishes (None when multi_instance is
    /// false — the caller passes a real pool only when gossip is active).
    pub fn new(
        metrics: Option<Arc<Metrics>>,
        config: PresenceConfig,
        multi_instance: bool,
        instance_id: String,
        pool: Option<sqlx::PgPool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            dbs: Mutex::new(HashMap::new()),
            dirty: Mutex::new(HashSet::new()),
            metrics,
            config,
            peers: Mutex::new(HashMap::new()),
            multi_instance,
            instance_id,
            next_message_id: AtomicU64::new(0),
            next_snapshot_seq: AtomicU64::new(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_micros() as u64),
            ),
            pool,
        })
    }

    pub fn config(&self) -> PresenceConfig {
        self.config
    }

    async fn shard(&self, db: &str) -> Arc<Mutex<DbPresence>> {
        // Fast path: read existing shard. The outer lock is held only to clone
        // the shard `Arc` — never across a shard lock acquisition (mirrors
        // `subs.rs`'s `shard_insert`/`shard_get` discipline).
        {
            let dbs = self.dbs.lock().await;
            if let Some(s) = dbs.get(db) {
                return s.clone();
            }
        }
        let mut dbs = self.dbs.lock().await;
        dbs.entry(db.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(DbPresence::new())))
            .clone()
    }

    /// `room` cut to `max_room_bytes` at a char boundary: what an error frame
    /// may echo back, so an oversize name is never reflected whole.
    pub fn clip_room(&self, room: &str) -> String {
        let mut end = room.len().min(self.config.max_room_bytes);
        while !room.is_char_boundary(end) {
            end -= 1;
        }
        room[..end].to_string()
    }

    fn validate_room(room: &str, cfg: &PresenceConfig) -> Result<(), RtDbError> {
        if room.is_empty() || room.len() > cfg.max_room_bytes {
            return Err(RtDbError::bad_request("invalid room name"));
        }
        Ok(())
    }

    fn validate_state(state: &serde_json::Value, cfg: &PresenceConfig) -> Result<(), RtDbError> {
        // Cheap byte cap on the serialized blob.
        if serde_json::to_vec(state)
            .map(|v| v.len())
            .unwrap_or(usize::MAX)
            > cfg.max_state_bytes
        {
            return Err(RtDbError::bad_request("presence state too large"));
        }
        Ok(())
    }

    /// Join `room` as `conn`: register present + subscribe. Idempotent
    /// (re-join updates `state`). `tx` is the connection's outbound channel.
    /// `protocol_version` is the connection's negotiated `protocolVersion`
    /// (`None` = omitted on the `Auth` frame, v1 semantics) — see
    /// `Session::protocol_version` for how `flush_once` uses it.
    // QA-005: room/state/user/protocol_version is the join-frame payload and
    // db/conn/tx the connection identity — not context threading.
    #[allow(clippy::too_many_arguments)]
    pub async fn join(
        &self,
        db: &str,
        conn: ConnId,
        room: &str,
        state: Option<serde_json::Value>,
        user: AuthedUser,
        tx: Arc<Outbound>,
        protocol_version: Option<u32>,
    ) -> Result<(), RtDbError> {
        if !self.config.enabled {
            return Err(RtDbError::forbidden("presence not enabled"));
        }
        Self::validate_room(room, &self.config)?;
        let st = state.unwrap_or(serde_json::Value::Null);
        Self::validate_state(&st, &self.config)?;
        let shard = self.shard(db).await;
        let mut p = shard.lock().await;
        // rooms-per-conn cap (only when newly joining this room)
        let already = p
            .conn_rooms
            .get(&conn)
            .map(|v| v.contains(&room.to_string()))
            .unwrap_or(false);
        if !already
            && p.conn_rooms.get(&conn).map(|v| v.len()).unwrap_or(0)
                >= self.config.max_rooms_per_conn
        {
            return Err(RtDbError::forbidden("too many rooms for this connection"));
        }
        let room_map = p.rooms.entry(room.to_string()).or_insert_with(HashMap::new);
        if room_map.len() >= self.config.max_room_size && !room_map.contains_key(&conn) {
            return Err(RtDbError::forbidden("room is full"));
        }
        let now = crate::db::now_ms();
        room_map.insert(
            conn,
            Session {
                user,
                state: st,
                tx,
                updated_at: now,
                joined_at: now,
                expires_at: None,
                caught_up: false,
                protocol_version,
            },
        );
        // index (only on a genuine new join — re-join must not append a
        // duplicate, or `max_rooms_per_conn` accounting drifts on each re-join)
        if !already {
            p.conn_rooms.entry(conn).or_default().push(room.to_string());
        }
        drop(p);
        self.mark_dirty(db, room).await;
        self.gossip_publish(db, room).await;
        Ok(())
    }

    pub async fn update_state(
        &self,
        db: &str,
        conn: ConnId,
        room: &str,
        state: serde_json::Value,
        ttl_ms: Option<u64>,
    ) -> Result<(), RtDbError> {
        if !self.config.enabled {
            return Err(RtDbError::forbidden("presence not enabled"));
        }
        Self::validate_state(&state, &self.config)?;
        // ttl validation (early reject, alongside the state-size check, before
        // the rate-limit window is touched): 0 is nonsensical, over-cap is
        // rejected — never clamped (presence's "no silent clamping" rule).
        if let Some(t) = ttl_ms {
            if t == 0 {
                return Err(RtDbError::bad_request("ttl must be positive"));
            }
            if t > self.config.max_ttl_ms {
                return Err(RtDbError::bad_request("ttl exceeds maximum"));
            }
        }
        let shard = self.shard(db).await;
        let mut p = shard.lock().await;
        // per-conn update rate limit (membership required)
        if !p.rooms.get(room).is_some_and(|m| m.contains_key(&conn)) {
            return Err(RtDbError::bad_request("not present in room"));
        }
        // Per-conn 1-second tumbling window on `presenceState` updates. A
        // not-present conn already got `BadRequest` above — rate-limiting is
        // only for members, never a denial to a connection that can't clear
        // membership.
        let limit = self.config.update_limit_per_sec;
        let now = crate::db::now_ms();
        let win = p.update_window.entry(conn).or_insert((now, 0));
        if now - win.0 >= 1000 {
            *win = (now, 0);
        }
        win.1 += 1;
        if win.1 > limit {
            // Floor retry-after to the remainder of the 1s window, min 1.
            let retry = (((win.0 + 1000) - now) / 1000).max(0) as u32;
            return Err(RtDbError::rate_limited(retry.max(1)));
        }
        let Some(room_map) = p.rooms.get_mut(room) else {
            return Err(RtDbError::bad_request("not present in room"));
        };
        let Some(sess) = room_map.get_mut(&conn) else {
            return Err(RtDbError::bad_request("not present in room"));
        };
        sess.state = state;
        sess.updated_at = now;
        sess.expires_at = ttl_ms.map(|t| now + t as i64); // arm or clear
        drop(p);
        self.mark_dirty(db, room).await;
        self.gossip_publish(db, room).await;
        Ok(())
    }

    /// Replaces the identity of `conn` in every room it is in, and
    /// broadcasts the change.
    pub(crate) async fn rebind_user(&self, db: &str, conn: ConnId, user: AuthedUser) {
        let shard = self.shard(db).await;
        let mut p = shard.lock().await;
        let rooms = p.conn_rooms.get(&conn).cloned().unwrap_or_default();
        for room in &rooms {
            if let Some(session) = p.rooms.get_mut(room).and_then(|m| m.get_mut(&conn)) {
                session.user = user.clone();
            }
        }
        drop(p);
        for room in rooms {
            self.mark_dirty(db, &room).await;
            self.gossip_publish(db, &room).await;
        }
    }

    /// Leave a room; no-op if not joined. Never errors.
    pub async fn leave(&self, db: &str, conn: ConnId, room: &str) {
        let shard = self.shard(db).await;
        let mut p = shard.lock().await;
        let mut changed = false;
        if let Some(room_map) = p.rooms.get_mut(room) {
            if room_map.remove(&conn).is_some() {
                changed = true;
            }
            if room_map.is_empty() {
                p.rooms.remove(room); // prune empty room
            }
        }
        if let Some(rooms) = p.conn_rooms.get_mut(&conn) {
            rooms.retain(|r| r != room);
            if rooms.is_empty() {
                p.conn_rooms.remove(&conn);
            }
        }
        drop(p);
        if changed {
            self.mark_dirty(db, room).await;
            self.gossip_publish(db, room).await;
        }
    }

    /// Evict every room a connection was in (disconnect). Idempotent.
    pub async fn remove_conn(&self, db: &str, conn: ConnId) {
        let shard = self.shard(db).await;
        let mut p = shard.lock().await;
        let rooms = p.conn_rooms.remove(&conn).unwrap_or_default();
        p.update_window.remove(&conn);
        let mut dirty: Vec<String> = Vec::new();
        for room in &rooms {
            if let Some(room_map) = p.rooms.get_mut(room) {
                room_map.remove(&conn);
                if room_map.is_empty() {
                    p.rooms.remove(room);
                }
            }
            dirty.push(room.clone());
        }
        drop(p);
        for room in dirty {
            self.mark_dirty(db, &room).await;
            self.gossip_publish(db, &room).await;
        }
    }

    /// Drop an entire db's presence (delete-db). Idempotent. Also drops any
    /// peer-shadow entries for this db (ENH-022 Stage 3) so a recreated db of
    /// the same name doesn't inherit stale peer members.
    pub async fn drop_db(&self, db: &str) {
        let mut dbs = self.dbs.lock().await;
        dbs.remove(db);
        let mut dirty = self.dirty.lock().await;
        dirty.retain(|(d, _)| d != db);
        let mut peers = self.peers.lock().await;
        peers.retain(|(d, _), _| d != db);
    }

    async fn mark_dirty(&self, db: &str, room: &str) {
        self.dirty
            .lock()
            .await
            .insert((db.to_string(), room.to_string()));
    }
}

/// Cross-replica gossip: publishing, peer snapshots, union and beat.
impl PresenceManager {
    /// This replica's members of `(db, room)` and the sequence number of that
    /// view, taken under one shard lock so a later view has a higher number.
    /// A room that does not exist locally (e.g. `leave` pruned it) is an empty
    /// snapshot, so peers see the room emptied.
    async fn local_snapshot(&self, db: &str, room: &str) -> (u64, Vec<PresenceMember>) {
        let shard = self.shard(db).await;
        let p = shard.lock().await;
        let seq = self.next_snapshot_seq.fetch_add(1, Ordering::Relaxed);
        let members = p.rooms.get(room).map(|m| {
            m.iter()
                .map(|(conn, s)| PresenceMember {
                    connection_id: conn.to_string(),
                    user: s.user.clone(),
                    state: s.state.clone(),
                })
                .collect()
        });
        (seq, members.unwrap_or_default())
    }

    /// ENH-022 Stage 3: publish this instance's local snapshot for `(db, room)`
    /// to peer replicas via `pg_notify('rtdb_presence', …)`. Called from every
    /// mutation op (join/update_state/leave/remove_conn) and from the beat task
    /// — wherever a room goes dirty in multi-instance mode. Best-effort like
    /// the Stage 2 op-feed NOTIFY: a publish failure logs `warn!` and
    /// continues, because the next beat resyncs. Self-publish is fine (the
    /// receiver self-dedupes by instance_id). Skipped entirely when
    /// `multi_instance` is off (single-instance byte-identical).
    ///
    /// Gossip invariant: this method performs NO document write, NO committer
    /// interaction. Presence was never committer-bound; gossip adds only a
    /// NOTIFY publish and (on the receive side) an in-memory shadow write.
    async fn gossip_publish(&self, db: &str, room: &str) {
        if !self.multi_instance {
            return;
        }
        let (seq, members) = self.local_snapshot(db, room).await;
        let Some(pool) = self.pool.as_ref() else {
            // multi_instance on without a pool is a wiring bug — surface it.
            tracing::error!(
                db = %db,
                room = %room,
                "presence gossip: multi_instance on but no pool wired; skipping publish"
            );
            return;
        };
        let payload = PresenceNotifyPayload {
            instance_id: self.instance_id.clone(),
            db: db.to_string(),
            room: room.to_string(),
            members,
            seq,
        };
        let payload_json = match serde_json::to_string(&payload) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(
                    db = %db, room = %room, error = %e,
                    "presence gossip: failed to serialize payload; skipping"
                );
                return;
            }
        };
        let message_id = self.next_message_id.fetch_add(1, Ordering::Relaxed);
        let parts = split_notify_payload(payload_json, &self.instance_id, message_id);
        // One statement, so the parts are delivered together and in order.
        if let Err(e) = sqlx::query("SELECT pg_notify($1, p) FROM unnest($2::text[]) AS p")
            .bind(crate::notify::PRESENCE_CHANNEL)
            .bind(&parts)
            .execute(pool)
            .await
        {
            tracing::warn!(
                db = %db, room = %room, error = %e,
                "presence gossip: pg_notify failed (best-effort; next beat resyncs)"
            );
        }
    }

    /// ENH-022 Stage 3: ingest a peer-reported snapshot into the local shadow
    /// map, refresh the peer's `last_beat`, and mark the room dirty so the
    /// next flush broadcasts the updated union to local members. Called by the
    /// dedicated `rtdb_presence` LISTEN task; self-notifications are skipped
    /// by the caller (the listener) before this is invoked. Performs NO write
    /// and NO committer interaction — peer state lives only in the shadow map.
    pub async fn ingest_peer_snapshot(
        &self,
        instance_id: &str,
        db: &str,
        room: &str,
        seq: u64,
        members: Vec<PresenceMember>,
    ) {
        debug_assert!(
            self.multi_instance,
            "ingest_peer_snapshot called in single-instance mode (listener should not be spawned)"
        );
        let now = crate::db::now_ms();
        let mut peers = self.peers.lock().await;
        let by_instance = peers.entry((db.to_string(), room.to_string())).or_default();
        // An older snapshot delivered late would bring back members that have
        // left. An unnumbered one (0) is always taken.
        if seq != 0
            && by_instance
                .get(instance_id)
                .is_some_and(|held| seq < held.seq)
        {
            return;
        }
        by_instance.insert(
            instance_id.to_string(),
            PeerSnapshot {
                members,
                seq,
                last_beat: now,
            },
        );
        drop(peers);
        // Mark dirty so the next flush broadcasts the union including this
        // peer's members to LOCAL subscribers. mark_dirty takes only the
        // dirty lock; safe to call after releasing the peer lock.
        self.mark_dirty(db, room).await;
    }

    /// ENH-022 Stage 3: evict every `PeerSnapshot` whose `last_beat` is older
    /// than `beat_timeout_ms`, marking each affected room dirty so the next
    /// flush broadcasts the union WITHOUT the dead peer's members. This is the
    /// "killing A evicts A's members within beat_timeout" contract: a dead
    /// instance stops beating, and within the timeout its shadow entries
    /// expire and disappear from peers' unions. Called on the flush task's
    /// tick in multi-instance mode. Also exposed as a `pub` test seam so the
    /// cross-replica eviction test can drive eviction deterministically
    /// without waiting out a real beat timeout.
    pub async fn expire_peers(&self) {
        if !self.multi_instance {
            return;
        }
        let now = crate::db::now_ms();
        let cutoff = now.saturating_sub(self.config.beat_timeout_ms as i64);
        let mut dirty_rooms: Vec<(String, String)> = Vec::new();
        {
            let mut peers = self.peers.lock().await;
            // Retain per-room maps that still have at least one live peer;
            // drop rooms whose every peer has expired.
            peers.retain(|(db, room), by_instance| {
                let before = by_instance.len();
                by_instance.retain(|_id, snap| snap.last_beat >= cutoff);
                if by_instance.len() != before {
                    dirty_rooms.push((db.clone(), room.clone()));
                }
                !by_instance.is_empty()
            });
        }
        for (db, room) in &dirty_rooms {
            self.mark_dirty(db, room).await;
        }
    }

    /// ENH-022 Stage 3: build the union of local members ++ peer members for
    /// the multi-instance broadcast. Local members always win the cap (a local
    /// member is never dropped in favor of a remote one — that would make a
    /// client's own presence invisible to itself). Peer members are
    /// namespaced (`"{instance_id}:{conn_id}"`) and deduped by that
    /// namespaced id. The union is capped at `max_room_size` total; peer
    /// members beyond the cap are dropped (over-approximate freely,
    /// never under-approximate — a dropped remote member reappears on
    /// the next beat, which is the resync contract).
    ///
    /// Determinism: locals first (in their iteration order), then peers
    /// sorted by (instance_id, connection_id) so two flushes of the
    /// same state produce identical wire bytes.
    fn build_union(
        &self,
        local_members: Vec<PresenceMember>,
        peers_for_room: Vec<(String, Vec<PresenceMember>)>,
    ) -> Vec<PresenceMember> {
        let cap = self.config.max_room_size;
        let mut seen: std::collections::HashSet<String> =
            std::collections::HashSet::with_capacity(local_members.len());
        let mut union: Vec<PresenceMember> = Vec::with_capacity(local_members.len());
        for m in local_members.into_iter() {
            if seen.insert(m.connection_id.clone()) {
                union.push(m);
            }
            if union.len() >= cap {
                return union;
            }
        }
        // Collect + namespace peer members, then sort by namespaced id so the
        // order is stable across flushes for the same peer state.
        let mut peer_members: Vec<PresenceMember> = Vec::new();
        for (instance_id, members) in peers_for_room {
            for mut m in members {
                m.connection_id = format!("{instance_id}:{}", m.connection_id);
                peer_members.push(m);
            }
        }
        peer_members.sort_by(|a, b| a.connection_id.cmp(&b.connection_id));
        for m in peer_members {
            if seen.insert(m.connection_id.clone()) {
                union.push(m);
            }
            if union.len() >= cap {
                break;
            }
        }
        union
    }

    /// ENH-022 Stage 3: republish every populated room's local snapshot to
    /// peers. Called by the beat ticker in `run_flush_task`. Gated on
    /// `multi_instance` at the call site (the beat ticker only exists then),
    /// but re-checked here for safety. Best-effort: a publish failure is
    /// logged in `gossip_publish` and the next beat retries.
    async fn beat_all_rooms(&self) {
        if !self.multi_instance {
            return;
        }
        // Collect (db, room) for every populated local room under the brief
        // outer lock, then publish each outside the lock. A room that becomes
        // empty between collect and publish publishes an empty snapshot,
        // which is correct (peers see the room emptied).
        let rooms: Vec<(String, String)> = {
            let dbs = self.dbs.lock().await;
            let mut out = Vec::new();
            for (db, shard) in dbs.iter() {
                let p = shard.lock().await;
                for room in p.rooms.keys() {
                    out.push((db.clone(), room.clone()));
                }
            }
            out
        };
        for (db, room) in rooms {
            self.gossip_publish(&db, &room).await;
        }
    }
}

/// Read-only inspection: the test-facing member snapshot, the
/// `rtdb_presence_rooms` / `rtdb_presence_sessions` gauge counts, and the
/// per-room admin inspector rows (`GET /admin/presence`). No mutation, no
/// broadcast side effects.
impl PresenceManager {
    /// Read-only member list for a room (test helper + Task 4 broadcast input).
    pub async fn snapshot(&self, db: &str, room: &str) -> Vec<PresenceMember> {
        let shard = self.shard(db).await;
        let p = shard.lock().await;
        p.rooms
            .get(room)
            .map(|m| {
                m.iter()
                    .map(|(conn, s)| PresenceMember {
                        connection_id: conn.to_string(),
                        user: s.user.clone(),
                        state: s.state.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Live counts across all shards: `(distinct_rooms, total_sessions)`.
    /// Computed at snapshot time for the `rtdb_presence_rooms` /
    /// `rtdb_presence_sessions` gauges — not atomic counters on `Metrics`, since
    /// membership is per-shard `HashMap` state that can't be tallied at increment
    /// time. Same lock discipline as `shard()`: clone each shard `Arc` under the
    /// brief outer lock, release it, then lock each shard individually (never
    /// hold the outer lock across a shard lock acquisition).
    pub async fn counts(&self) -> (usize, usize) {
        let shards: Vec<Arc<Mutex<DbPresence>>> = {
            let dbs = self.dbs.lock().await;
            dbs.values().cloned().collect()
        };
        let mut rooms = 0usize;
        let mut sessions = 0usize;
        for shard in shards {
            let p = shard.lock().await;
            rooms += p.rooms.len();
            sessions += p.rooms.values().map(|m| m.len()).sum::<usize>();
        }
        (rooms, sessions)
    }

    /// Per-room inspector rows across all shards: name, member count, state
    /// bytes, oldest member age. Consumed by `GET /admin/presence` and the
    /// `presenceDetail` field on `/admin/metrics`. In multi-instance mode
    /// `member_count`/`state_bytes` merge in gossiped peer membership (see
    /// `RoomInspect`) so a partial per-replica view is never mistaken for the
    /// room's whole footprint. Same lock discipline as `counts()`: clone each
    /// shard `Arc` under the brief outer lock, release it, then lock each
    /// shard individually (never hold the outer lock across a shard lock).
    pub async fn inspect(&self) -> Vec<RoomInspect> {
        let now = crate::db::now_ms();
        // Snapshot the peer shadow map ONCE up front (multi-instance only) so
        // both passes below read one consistent view instead of re-locking
        // `peers` per room. Cheap: the map is small (capped at
        // `max_room_size` members per room) and this is an admin-rate call,
        // not a hot path.
        let peers_snapshot: HashMap<(String, String), HashMap<String, PeerSnapshot>> =
            if self.multi_instance {
                self.peers.lock().await.clone()
            } else {
                HashMap::new()
            };

        // Pass 1: rooms this replica has LOCAL members in, merged against the
        // peer snapshot for the same (db, room) key.
        let shards: Vec<(String, Arc<Mutex<DbPresence>>)> = {
            let dbs = self.dbs.lock().await;
            dbs.iter().map(|(db, s)| (db.clone(), s.clone())).collect()
        };
        let mut rooms = Vec::new();
        let mut covered: HashSet<(String, String)> = HashSet::new();
        for (db, shard) in shards {
            let p = shard.lock().await;
            for (room, members) in &p.rooms {
                let key = (db.clone(), room.clone());
                covered.insert(key.clone());
                let local_member_count = members.len() as u64;
                let mut local_state_bytes = 0u64;
                let mut oldest = i64::MAX;
                // Same union-by-namespaced-conn-id dedup as `flush_once`'s
                // `build_union`, but summing rather than materializing the
                // member list — this is an admin-only aggregate, not a
                // broadcast, so it isn't capped by `max_room_size`.
                let mut seen: HashSet<String> = HashSet::with_capacity(members.len());
                for (conn, s) in members {
                    local_state_bytes += serde_json::to_vec(&s.state).map_or(0, |b| b.len() as u64);
                    oldest = oldest.min(s.joined_at);
                    seen.insert(conn.to_string());
                }
                let (member_count, state_bytes, merged_with_peers) = match peers_snapshot.get(&key)
                {
                    Some(by_instance) if !by_instance.is_empty() => {
                        let mut merged_count = local_member_count;
                        let mut merged_bytes = local_state_bytes;
                        for (instance_id, snap) in by_instance {
                            for m in &snap.members {
                                let namespaced = format!("{instance_id}:{}", m.connection_id);
                                if seen.insert(namespaced) {
                                    merged_count += 1;
                                    merged_bytes +=
                                        serde_json::to_vec(&m.state).map_or(0, |b| b.len() as u64);
                                }
                            }
                        }
                        (merged_count, merged_bytes, true)
                    }
                    _ => (local_member_count, local_state_bytes, false),
                };
                rooms.push(RoomInspect {
                    room: room.clone(),
                    member_count,
                    local_member_count,
                    state_bytes,
                    oldest_member_age_ms: now.saturating_sub(oldest) as u64,
                    merged_with_peers,
                });
            }
        }

        // Pass 2: rooms this replica has NEVER locally joined but a peer
        // gossiped into — invisible to pass 1 (no shard entry to iterate
        // from). Membership is entirely remote: `local_member_count` is 0
        // and `oldest_member_age_ms` is 0 (no local join timestamp exists to
        // report; `PresenceMember` carries none for peer members).
        for (key, by_instance) in &peers_snapshot {
            if covered.contains(key) || by_instance.is_empty() {
                continue;
            }
            let mut member_count = 0u64;
            let mut state_bytes = 0u64;
            let mut seen: HashSet<String> = HashSet::new();
            for (instance_id, snap) in by_instance {
                for m in &snap.members {
                    let namespaced = format!("{instance_id}:{}", m.connection_id);
                    if seen.insert(namespaced) {
                        member_count += 1;
                        state_bytes += serde_json::to_vec(&m.state).map_or(0, |b| b.len() as u64);
                    }
                }
            }
            if member_count == 0 {
                continue;
            }
            rooms.push(RoomInspect {
                room: key.1.clone(),
                member_count,
                local_member_count: 0,
                state_bytes,
                oldest_member_age_ms: 0,
                merged_with_peers: true,
            });
        }
        rooms
    }
}

/// Sweep & broadcast — the per-tick work the flush task drives: expire armed
/// TTLs (`expire_once`), broadcast one coalesced snapshot/delta per dirty
/// room (`flush_once`), and `run_flush_task`, the periodic driver tying
/// sweep, flush, and the gossip beat together.
impl PresenceManager {
    /// Clear every session whose armed TTL has elapsed: set its `state` to
    /// `null`, clear its expiry, mark each affected room dirty, and count one
    /// expiry per session. Called at the top of every flush-tick (before
    /// `flush_once`) so the coalesced broadcast picks up the null states.
    /// Returns `true` if any session expired (so the immediate-mode flush loop
    /// can yield instead of sleeping). Membership is never removed here — only
    /// `leavePresence`/disconnect do that.
    pub async fn expire_once(&self) -> bool {
        let now = crate::db::now_ms();
        let shards: Vec<(String, Arc<Mutex<DbPresence>>)> = {
            let dbs = self.dbs.lock().await;
            dbs.iter().map(|(db, s)| (db.clone(), s.clone())).collect()
        };
        let mut expired_any = false;
        for (db, shard) in shards {
            let mut dirty_rooms: Vec<String> = Vec::new();
            {
                let mut p = shard.lock().await;
                for (room, members) in p.rooms.iter_mut() {
                    let mut room_expired = false;
                    for sess in members.values_mut() {
                        if let Some(exp) = sess.expires_at
                            && exp <= now
                        {
                            sess.state = serde_json::Value::Null;
                            sess.expires_at = None;
                            room_expired = true;
                            expired_any = true;
                            if let Some(m) = &self.metrics {
                                m.record_presence_ttl_expiry();
                            }
                        }
                    }
                    if room_expired {
                        dirty_rooms.push(room.clone());
                    }
                }
            }
            // mark_dirty takes only the dirty lock — never hold the shard lock across it.
            for room in &dirty_rooms {
                self.mark_dirty(&db, room).await;
                self.gossip_publish(&db, room).await;
            }
        }
        expired_any
    }

    /// Broadcast one `presenceSnapshot` per dirty room to every member of that
    /// room, then clear the dirty set. Called by the periodic flush task and by
    /// tests. Cheap when there are no dirty rooms.
    ///
    /// Returns `true` if at least one dirty room had members and was broadcast
    /// to (i.e. real work went out), `false` otherwise (no dirty rooms, or all
    /// dirty rooms were empty-between-mark-and-flush). The flush task uses this
    /// to distinguish busy vs idle so the `interval_ms == 0` path can sleep
    /// instead of busy-yielding when there is nothing to do.
    pub async fn flush_once(&self) -> bool {
        let dirty: Vec<(String, String)> = {
            let mut g = self.dirty.lock().await;
            g.drain().collect()
        };
        if dirty.is_empty() {
            return false;
        }
        let mut did_work = false;
        for (db, room) in dirty {
            let shard = self.shard(&db).await;
            let local_members: Vec<PresenceMember> = {
                let p = shard.lock().await;
                p.rooms
                    .get(&room)
                    .map(|m| {
                        m.iter()
                            .map(|(conn, s)| PresenceMember {
                                connection_id: conn.to_string(),
                                user: s.user.clone(),
                                state: s.state.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            };
            // ENH-022 Stage 3: in multi-instance mode, the broadcast is the
            // UNION of local members ++ every peer replica's reported members
            // for this room. Single-instance mode (multi_instance == false)
            // skips this entirely — `members == local_members` and the wire
            // output is byte-identical to pre-Stage-3.
            //
            // Connection-id namespacing: peer-originated members get
            // `connection_id = "{origin_instance_id}:{conn_id}"` so two
            // replicas that both have a local conn "1" cannot collide (a
            // client that identifies "me" by connection_id would otherwise
            // mistake a peer's member for its own). Local members keep their
            // plain per-process conn-id string. Only active in multi-instance
            // mode — opaque to clients (they treat connection_id as a string).
            let members: Vec<PresenceMember> = if self.multi_instance {
                let peers_for_room: Vec<(String, Vec<PresenceMember>)> = {
                    let peers = self.peers.lock().await;
                    peers
                        .get(&(db.clone(), room.clone()))
                        .map(|by_instance| {
                            by_instance
                                .iter()
                                .map(|(id, snap)| (id.clone(), snap.members.clone()))
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default()
                };
                self.build_union(local_members, peers_for_room)
            } else {
                // Single-instance: no peers, no namespacing — byte-identical.
                local_members
            };
            if members.is_empty() {
                // Room emptied between mark_dirty and flush. Drop its
                // baseline too — otherwise a room that goes empty leaves a
                // (seq, members) entry in `room_baselines` forever (nothing
                // else ever removes it), a per-room leak bounded only by how
                // many distinct rooms this db has ever had a member in.
                let mut p = shard.lock().await;
                p.room_baselines.remove(&room);
                continue;
            }
            did_work = true;
            // Capture each recipient's tx, caught_up flag, AND negotiated
            // protocol version under the lock (the room may still be the
            // source of truth), flip every not-yet-caught-up recipient to
            // caught_up = true so the NEXT flush sends it a delta, then send
            // outside the lock. Recipients that are already caught_up AND
            // negotiated at least PRESENCE_DELTA_MIN_VERSION get a delta
            // this tick; the rest (a fresh join, a room's very first flush,
            // or a pre-v3 connection) get the full snapshot instead — a
            // fresh join has nothing to diff against, and an older SDK must
            // never see a frame type it can't parse.
            let recipients: Vec<(Arc<Outbound>, bool, Option<u32>)> = {
                let mut p = shard.lock().await;
                p.rooms
                    .get_mut(&room)
                    .map(|m| {
                        m.values_mut()
                            .map(|s| {
                                let was_caught_up = s.caught_up;
                                s.caught_up = true;
                                (s.tx.clone(), was_caught_up, s.protocol_version)
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            };
            if let Some(metrics) = &self.metrics {
                metrics.record_presence_broadcast();
            }
            // Diff against the room's previous broadcast (if any) and bump
            // seq. A room with no prior baseline (first flush ever, or the
            // baseline was dropped when the room last emptied) has no
            // meaningful diff — every recipient this tick is necessarily
            // !was_caught_up anyway (a room can't have caught-up members
            // without a prior successful flush), so `delta` is computed but
            // never actually sent.
            let (seq, delta) = {
                let mut p = shard.lock().await;
                let prev = p.room_baselines.get(&room);
                let prev_seq = prev.map(|(s, _)| *s).unwrap_or(0);
                let prev_members = prev.map(|(_, m)| m.as_slice()).unwrap_or(&[]);
                let seq = prev_seq + 1;
                let delta = diff_members(prev_members, &members);
                p.room_baselines
                    .insert(room.clone(), (seq, members.clone()));
                (seq, delta)
            };
            for (tx, was_caught_up, negotiated) in recipients {
                let msg = if was_caught_up && supports_presence_delta(negotiated) {
                    ServerMessage::PresenceDelta {
                        room: room.clone(),
                        seq,
                        joined: delta.joined.clone(),
                        left: delta.left.clone(),
                        state_changed: delta.state_changed.clone(),
                    }
                } else {
                    ServerMessage::PresenceSnapshot {
                        room: room.clone(),
                        members: members.clone(),
                    }
                };
                let _ = tx.send(msg);
            }
        }
        did_work
    }

    /// Periodic driver. `interval_ms == 0` means flush as fast as possible
    /// (no coalescing sleep) — used by indicator-only deployments. Runs for
    /// the process lifetime. When `interval_ms == 0`, the loop cooperatively
    /// yields while there is work to flush and sleeps 1ms when idle so an idle
    /// room does not pin a worker core.
    ///
    /// ENH-022 Stage 3: in multi-instance mode, the same task also (a) runs
    /// `expire_peers` on every tick so a dead replica's shadow entries are
    /// evicted within `beat_timeout_ms`, and (b) fires a liveness beat every
    /// `beat_interval_ms` that republishes every populated room's local
    /// snapshot to peers (the resync path for a peer that missed an
    /// incremental NOTIFY). Both are no-ops in single-instance mode.
    pub fn run_flush_task(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let this = self.clone();
        let interval_ms = this.config.broadcast_interval_ms;
        let multi_instance = this.multi_instance;
        let beat_interval_ms = this.config.beat_interval_ms;
        tokio::spawn(async move {
            let mut ticker = if interval_ms == 0 {
                None
            } else {
                Some(tokio::time::interval(tokio::time::Duration::from_millis(
                    interval_ms,
                )))
            };
            // Beat ticker: fires every beat_interval_ms in multi-instance mode.
            // Missed ticks are coalesced (`MissedTickBehavior::Delay` is the
            // default and the safe choice — a beat is a resync, not a deadline).
            let mut beat_ticker = if multi_instance {
                Some(tokio::time::interval(tokio::time::Duration::from_millis(
                    beat_interval_ms,
                )))
            } else {
                None
            };
            // RT-004: the flush cadence and the ENH-022 liveness beat used to
            // run sequentially in one loop — every iteration awaited the 50 ms
            // flush tick and THEN the beat tick, so with RTDB_MULTI_INSTANCE
            // the flush work only ran once per beat interval (default 5 s):
            // joins, state changes and leaves coalesced or stalled for
            // seconds on the same replica and cross-replica. The two tickers
            // now drive independently through select!, so the flush cadence
            // is beat-independent and the beat still fires every
            // beat_interval_ms.
            let has_ticker = ticker.is_some();
            let mut beat_started = false;
            // RT-008: periodic credential-liveness sweep of the WS connection
            // registry — a revoked connection stops receiving fan-out within
            // this cadence instead of at its next own op or ping.
            let mut last_sweep = tokio::time::Instant::now();
            loop {
                // RT-008: periodic credential-liveness sweep of the WS
                // connection registry — a revoked connection stops receiving
                // fan-out within this cadence instead of at its next own op
                // or ping. Checked at the top of every loop iteration so it
                // runs on the cooperative (interval 0) path too.
                if last_sweep.elapsed()
                    >= std::time::Duration::from_millis(crate::ws_liveness::SWEEP_INTERVAL_MS)
                {
                    crate::ws_liveness::sweep(&this).await;
                    last_sweep = tokio::time::Instant::now();
                }
                let flush = async {
                    match ticker.as_mut() {
                        Some(t) => {
                            t.tick().await;
                        }
                        None => {
                            // interval == 0: cooperative poll — busy when
                            // there is work, 1ms sleep when idle. Completes
                            // every cycle so the select keeps arming the beat.
                            let expired = this.expire_once().await;
                            if multi_instance {
                                this.expire_peers().await;
                            }
                            let flushed = this.flush_once().await;
                            if flushed || expired {
                                tokio::task::yield_now().await;
                            } else {
                                tokio::time::sleep(tokio::time::Duration::from_millis(1)).await;
                            }
                        }
                    }
                };
                let beat = async {
                    match beat_ticker.as_mut() {
                        Some(bt) => {
                            bt.tick().await;
                        }
                        // Single-instance: no beat. pending() keeps the arm
                        // permanently unready without a second task.
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::select! {
                    _ = flush => {
                        if has_ticker {
                            if multi_instance {
                                this.expire_peers().await;
                            }
                            let _ = this.expire_once().await;
                            let _ = this.flush_once().await;
                        }
                    }
                    _ = beat => {
                        // ENH-022 Stage 3 liveness beat. Republish every
                        // populated room's local snapshot so a peer that
                        // missed incremental NOTIFYs resyncs on the next beat.
                        // Bounded: snapshot each shard under its lock, release,
                        // then publish (never hold a shard lock across the
                        // pg_notify round-trip). The interval's first tick
                        // fires immediately on construction; skip it so we
                        // don't beat before any local state exists.
                        if beat_started {
                            this.beat_all_rooms().await;
                        } else {
                            beat_started = true;
                        }
                    }
                }
            }
        })
    }
}
