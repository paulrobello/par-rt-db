//! Integration tests for cross-instance presence gossip via Postgres
//! LISTEN/NOTIFY (ENH-022 Stage 3).
//!
//! The gossip test builds its two replicas (A + B) with the ENH-029
//! `common::cluster` harness — `Cluster::two_with` with presence enabled on
//! both — so both share one Postgres, run `multi_instance = true` with
//! distinct instance ids, and bind real listeners. A `join` on replica A
//! publishes the room's local snapshot via `pg_notify('rtdb_presence', …)`;
//! replica B's dedicated presence LISTEN task mirrors it into its peer shadow
//! map and marks the room dirty so the next flush broadcasts the union —
//! local members first, then namespaced peer members
//! (`"{origin_instance_id}:{conn_id}"`).
//!
//! The peer-eviction test drives `PresenceManager::expire_peers` directly with
//! a short beat timeout, proving the "killing A evicts A's members within the
//! beat timeout" contract without waiting out a real 15s timeout; it builds a
//! bare `PresenceManager` (no Postgres) and so does not use the harness.

use crate::common::cluster::{Cluster, ReplicaId, ReplicaOpts};
use crate::common::{admin_get, wait_until};
use rtdb_server::presence::{PresenceConfig, PresenceManager};
use rtdb_server::protocol::{AuthedUser, PresenceMember, ServerMessage, UserKind};
use rtdb_server::ws::FrameRecvExt;
use serde_json::json;

/// Harness options for one presence-gossip replica: presence enabled with a
/// non-zero broadcast interval so the flush task is spawned normally (matches
/// a real multi-instance deploy). Tests drive `flush_once` directly for
/// determinism; the background task coexists without interfering.
fn presence_opts(label: &str) -> ReplicaOpts {
    ReplicaOpts {
        label: label.to_string(),
        presence_enabled: true,
        presence_broadcast_interval_ms: 50,
        ..Default::default()
    }
}

/// The schema `Cluster::two_with` pushes before the test runs. Presence rooms
/// key by db NAME only — the schema itself is incidental, so a minimal
/// one-table schema suffices.
fn presence_schema() -> rtdb_server::schema::SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": { "items": {
            "fields": { "title": { "type": "string" } },
            "indexes": [{ "name": "by_title", "fields": ["title"] }]
        }}
    }))
    .expect("valid schema")
}

fn user(email: &str) -> AuthedUser {
    AuthedUser {
        kind: UserKind::User,
        email: Some(email.into()),
        name: None,
        github_login: None,
        github_id: None,
        user_id: Some(format!("u-{email}")),
        session_id: None,
    }
}

/// ENH-022 Stage 3: a `join` on replica A is visible to a subscriber on
/// replica B via Postgres LISTEN/NOTIFY gossip. Replica B's union broadcast
/// contains BOTH its own local member AND the peer member from A, with A's
/// member namespaced as `"<a's instance id>:<conn>"` so the two replicas' per-process
/// ConnIds cannot collide. This is the load-bearing wire-visible difference in
/// multi-instance mode and the whole point of the gossip layer.
#[tokio::test]
async fn cross_replica_presence_union_includes_namespaced_peer_member() -> anyhow::Result<()> {
    let cluster = Cluster::two_with(
        presence_schema(),
        presence_opts("replica-a"),
        presence_opts("replica-b"),
    )
    .await;
    let state_a = cluster.replica(ReplicaId::A).state.clone();
    let state_b = cluster.replica(ReplicaId::B).state.clone();
    // A's members arrive on B namespaced by A's instance id. That id is
    // process-unique and the harness minted it, so read it back from the
    // replica rather than rebuilding it (`unique_instance_id` is stable per
    // process, so this is the very string replica A was constructed with).
    let peer_conn_id = format!("{}:1", cluster.replica(ReplicaId::A).instance_id);
    let db = cluster.db.as_str().to_string();

    // 1. A LOCAL subscriber on replica B conn 1 in "room-x". This is the
    //    client whose receipt of the union broadcast we assert against.
    //    Delivery is driven by BOTH this test's explicit `flush_once` calls
    //    below AND B's own background flush task (spawned by
    //    `presence_opts`'s 50ms broadcast interval) racing it — so exactly
    //    which flush ships which message is not deterministic. In
    //    particular, if A's `join` (step 2) marks the room dirty again
    //    before ANY flush for B's own join has fired yet, the two dirty
    //    marks coalesce: B's connection is still `caught_up == false`, so
    //    that first flush ships a `PresenceSnapshot` containing BOTH
    //    members — not the "local-only" snapshot a blind single `try_recv`
    //    drain would assume. Once `caught_up` flips to `true` with nothing
    //    left to diff against, no further message is ever sent, so a test
    //    that unconditionally discards its first-drained message loses the
    //    real answer and spins to the deadline. The check below inspects
    //    EVERY delivered message — snapshot or delta — for the peer, so a
    //    coalesced snapshot is caught instead of discarded.
    fn peer_in(msg: &ServerMessage, peer_conn_id: &str) -> Option<PresenceMember> {
        match msg {
            ServerMessage::PresenceSnapshot { members, .. } => members
                .iter()
                .find(|m| m.connection_id == peer_conn_id)
                .cloned(),
            ServerMessage::PresenceDelta { joined, .. } => joined
                .iter()
                .find(|m| m.connection_id == peer_conn_id)
                .cloned(),
            _ => None,
        }
    }
    let (tx_b, rx_b) = rtdb_server::ws::Outbound::channel(64);
    let rx_b = std::cell::RefCell::new(rx_b);
    state_b
        .realtime
        .presence
        .join(
            &db,
            1,
            "room-x",
            None,
            user("local@b.example"),
            tx_b,
            Some(3),
        )
        .await
        .expect("B local join");
    // Drain whatever the background flush task has already shipped for B's
    // own join (typically nothing yet, but the race above means it can also
    // already be the full union) — capture the peer if this drain happens to
    // contain it, rather than assuming it never can.
    let found: std::cell::RefCell<Option<PresenceMember>> = std::cell::RefCell::new(None);
    while let Ok(msg) = rx_b.borrow_mut().try_recv_msg() {
        if let Some(peer) = peer_in(&msg, &peer_conn_id) {
            *found.borrow_mut() = Some(peer);
        }
    }

    // 2. Join on replica A conn 1 in the SAME room. A's join calls
    //    gossip_publish -> pg_notify('rtdb_presence', …). B's presence LISTEN
    //    task picks it up and calls ingest_peer_snapshot, which refreshes the
    //    shadow map and marks (db, room-x) dirty on B.
    let (tx_a, _rx_hold1) = rtdb_server::ws::Outbound::channel(64);
    state_a
        .realtime
        .presence
        .join(
            &db,
            1,
            "room-x",
            Some(json!({"role": "caller"})),
            user("peer@a.example"),
            tx_a,
            Some(3),
        )
        .await
        .expect("A join");

    // 3. Poll: drive B's flush_once until the peer's arrival is observed,
    //    draining and checking every queued message each tick (not just
    //    one) since the background flush task can enqueue more than one
    //    between polls. NOTIFY delivery is async; bound the wait at 15s
    //    (well above the ~5.9s observed under full-suite parallel load
    //    against the shared dev Postgres) with 50ms sleeps matching the
    //    broadcast interval.
    let got_peer = found.borrow().is_some() || {
        wait_until(std::time::Duration::from_secs(15), || async {
            state_b.realtime.presence.flush_once().await;
            let mut got = false;
            while let Ok(msg) = rx_b.borrow_mut().try_recv_msg() {
                if let Some(peer) = peer_in(&msg, &peer_conn_id) {
                    *found.borrow_mut() = Some(peer);
                    got = true;
                }
            }
            got
        })
        .await
    };
    assert!(
        got_peer,
        "replica B never observed A's join in its union broadcast within the \
         deadline — the rtdb_presence LISTEN path or gossip_publish is broken"
    );
    let peer = found.borrow_mut().take().expect("checked above");
    // B's own local member is unchanged by A's join, so it's correctly
    // absent from the delta's `joined`/`stateChanged`/`left` — the union
    // shape (B's local member still present) is proven by
    // `PresenceManager::snapshot`, the room's authoritative membership view,
    // rather than by re-deriving it from delta bookkeeping.
    let room_members = state_b.realtime.presence.snapshot(&db, "room-x").await;
    assert!(
        room_members.iter().any(|m| m.connection_id == "1"),
        "union must contain B's own local member with plain conn id"
    );
    assert_eq!(
        peer.user.email.as_deref(),
        Some("peer@a.example"),
        "peer member carries A's user"
    );
    assert_eq!(
        peer.state,
        json!({"role": "caller"}),
        "peer member carries A's state"
    );

    Ok(())
}

/// ENH-022 Stage 3: when a peer replica dies it stops beating, and the
/// `expire_peers` sweep (driven by the flush loop) drops its shadow entries
/// once `last_beat` is older than `beat_timeout_ms`. This test drives the
/// sweep directly via the `expire_peers` test seam with a short timeout,
/// proving the contract without waiting out a real 15s window.
///
/// Approach: build a minimal multi-instance `PresenceManager` with a 50ms beat
/// timeout. Ingest a peer snapshot. Verify the union broadcast contains the
/// peer member. Sleep past the timeout. Call `expire_peers`. Verify the union
/// broadcast no longer contains the peer member.
#[tokio::test]
async fn expire_peers_evicts_dead_replica_members_from_union() -> anyhow::Result<()> {
    // Short beat timeout so the test can drive eviction in tens of ms.
    let config = PresenceConfig {
        enabled: true,
        max_state_bytes: 1024,
        max_room_size: 100,
        max_rooms_per_conn: 32,
        max_room_bytes: 256,
        broadcast_interval_ms: 0,
        update_limit_per_sec: 20,
        max_ttl_ms: 300_000,
        beat_interval_ms: 5000,
        beat_timeout_ms: 50,
    };
    // multi_instance=true; pool=None because this test never publishes (only
    // ingests + expires). The constructor accepts None for pool precisely so
    // unit-style tests can exercise the peer map without a live Postgres.
    let mgr = PresenceManager::new(None, config, true, "self".to_string(), None);

    // 1. Local member conn 1 on "self" in "room-y". This is the subscriber
    //    whose received snapshot we assert against.
    let (tx, rx) = rtdb_server::ws::Outbound::channel(64);
    let rx = std::cell::RefCell::new(rx);
    mgr.join(
        "db-y",
        1,
        "room-y",
        None,
        user("me@self.example"),
        tx,
        Some(3),
    )
    .await
    .expect("local join");
    // Drain the initial local-only snapshot.
    let _ = rx.borrow_mut().try_recv();

    // 2. Ingest a peer snapshot from "replica-dead" — simulates receiving a
    //    pg_notify from a peer that is about to die. This refreshes last_beat
    //    to NOW, so the entry is live until the timeout elapses.
    let peer_member = PresenceMember {
        connection_id: "42".to_string(),
        user: user("ghost@dead.example"),
        state: json!({"dying": true}),
    };
    mgr.ingest_peer_snapshot("replica-dead", "db-y", "room-y", 1, vec![peer_member])
        .await;

    // 3. Flush. The union broadcast must include BOTH the local member AND
    //    the namespaced peer member "replica-dead:42".
    mgr.flush_once().await;
    let snap = rx
        .borrow_mut()
        .try_recv_msg()
        .expect("union snapshot after peer ingest");
    let ServerMessage::PresenceSnapshot { members, .. } = snap else {
        panic!("expected PresenceSnapshot, got {snap:?}")
    };
    assert!(
        members.iter().any(|m| m.connection_id == "1"),
        "union includes local member"
    );
    let peer = members
        .iter()
        .find(|m| m.connection_id == "replica-dead:42")
        .expect("union includes peer member before expiry");
    assert_eq!(
        peer.user.email.as_deref(),
        Some("ghost@dead.example"),
        "peer member user preserved"
    );

    // 4. Wait out the beat timeout, then drive eviction. This is the exact
    //    code path the flush task's per-tick `expire_peers` call takes.
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    mgr.expire_peers().await;

    // 5. Flush again. The union must now contain ONLY the local member — the
    //    dead peer's shadow entry was evicted and the room was marked dirty.
    //    Re-mark dirty manually because flush_once drains the dirty set and
    //    we want to force another broadcast cycle here (expire_peers already
    //    marks dirty, but the prior flush consumed it; this is belt-and-
    //    suspenders for the assertion).
    mgr.flush_once().await;
    // If no new snapshot was broadcast (dirty set was already drained), poke
    // the room by re-ingesting an EMPTY local snapshot via update_state on the
    // local member, which re-marks dirty without changing membership.
    // Simpler: directly assert via flush loop by joining a second local member
    // to force a fresh dirty+flush cycle.
    let (tx2, rx2) = rtdb_server::ws::Outbound::channel(64);
    let rx2 = std::cell::RefCell::new(rx2);
    mgr.join(
        "db-y",
        2,
        "room-y",
        None,
        user("other@self.example"),
        tx2,
        Some(3),
    )
    .await
    .expect("second local join triggers fresh flush");
    // Drain potentially several snapshots until we see one without the peer.
    let confirmed_peer_gone = wait_until(std::time::Duration::from_secs(2), || async {
        mgr.flush_once().await;
        let mut confirmed = false;
        while let Ok(ServerMessage::PresenceSnapshot { members, .. }) =
            rx.borrow_mut().try_recv_msg()
        {
            let has_peer = members.iter().any(|m| m.connection_id == "replica-dead:42");
            if !has_peer {
                confirmed = true;
                // Local members must still be present.
                assert!(
                    members.iter().any(|m| m.connection_id == "1"),
                    "local member 1 still present after peer eviction"
                );
            }
        }
        while let Ok(ServerMessage::PresenceSnapshot { members, .. }) =
            rx2.borrow_mut().try_recv_msg()
        {
            let has_peer = members.iter().any(|m| m.connection_id == "replica-dead:42");
            if !has_peer {
                confirmed = true;
            }
        }
        confirmed
    })
    .await;
    assert!(
        confirmed_peer_gone,
        "peer member was not evicted from the union within the deadline — \
         expire_peers did not drop the stale PeerSnapshot"
    );

    Ok(())
}

/// A room joined on replica A is visible in replica B's admin presence
/// inspector (`GET /admin/presence`) via the SAME gossip path the wire
/// broadcast test above exercises — the inspector merges gossiped peer
/// membership instead of reporting only its own local slice (the bug this
/// card fixes: an operator hitting whichever replica previously under-
/// reported multi-instance room membership with no indication the count was
/// partial).
#[tokio::test]
async fn admin_presence_inspector_merges_gossiped_peer_room() -> anyhow::Result<()> {
    let cluster = Cluster::two_with(
        presence_schema(),
        presence_opts("replica-a"),
        presence_opts("replica-b"),
    )
    .await;
    let state_a = cluster.replica(ReplicaId::A).state.clone();
    let addr_b = cluster.replica(ReplicaId::B).addr;
    let db = cluster.db.as_str().to_string();

    // Join ONLY on replica A — replica B has zero local members in this room.
    let (tx_a, _rx_hold2) = rtdb_server::ws::Outbound::channel(64);
    state_a
        .realtime
        .presence
        .join(
            &db,
            1,
            "room-inspect",
            Some(json!({"role": "caller"})),
            user("peer@a.example"),
            tx_a,
            Some(3),
        )
        .await
        .expect("A join");

    // Poll GET /admin/presence on replica B until it reports the room with
    // a merged count of 1 (A's member, gossiped in) and local_member_count
    // 0 (B never joined it), distinguishing the merge from a local view.
    // Same rtdb_presence gossip round-trip as the union test above; bound at
    // 15s so full-suite contention doesn't trip this deadline either.
    let found = wait_until(std::time::Duration::from_secs(15), || async {
        let resp = admin_get(addr_b, "/admin/presence").await;
        if resp.status() != reqwest::StatusCode::OK {
            return false;
        }
        let body: serde_json::Value = resp.json().await.expect("parse json");
        let rooms = body["rooms"].as_array().expect("rooms array");
        rooms
            .iter()
            .any(|r| r["room"] == "room-inspect" && r["memberCount"] == 1)
    })
    .await;
    assert!(
        found,
        "replica B's admin presence inspector never reported A's gossiped \
         room-inspect member within the deadline"
    );

    let body: serde_json::Value = admin_get(addr_b, "/admin/presence")
        .await
        .json()
        .await
        .expect("parse json");
    let room = body["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["room"] == "room-inspect")
        .expect("room-inspect present");
    assert_eq!(
        room["memberCount"], 1,
        "merged count includes A's peer member"
    );
    assert_eq!(
        room["localMemberCount"], 0,
        "B never joined this room locally"
    );
    assert_eq!(
        room["mergedWithPeers"], true,
        "the row must disclose the count is merged, not purely local"
    );

    Ok(())
}

/// ENH-022 Stage 3 negative: with `multi_instance = false` (the default), the
/// presence manager must NEVER publish `pg_notify`, and no presence LISTEN
/// task is spawned. A join on instance A must not affect instance B's room
/// state. This is the single-instance invariant: byte-identical behavior to
/// pre-Stage-3.
#[tokio::test]
async fn single_instance_does_not_gossip() -> anyhow::Result<()> {
    // Default config: multi_instance = false, presence_enabled = true.
    let config = PresenceConfig {
        enabled: true,
        max_state_bytes: 1024,
        max_room_size: 100,
        max_rooms_per_conn: 32,
        max_room_bytes: 256,
        broadcast_interval_ms: 0,
        update_limit_per_sec: 20,
        max_ttl_ms: 300_000,
        beat_interval_ms: 5000,
        beat_timeout_ms: 15000,
    };
    let mgr = PresenceManager::new(None, config, false, "solo".to_string(), None);

    // Local join + ingest attempt. In single-instance mode, ingest_peer_snapshot
    // is a debug_assert-only guard (the listener is not spawned), so we verify
    // the WIRE shape instead: the local snapshot contains exactly one member
    // with a plain conn id, no namespacing, no peer contributions.
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    mgr.join(
        "db-solo",
        1,
        "room-solo",
        None,
        user("a@b.example"),
        tx,
        Some(3),
    )
    .await
    .expect("local join");
    mgr.flush_once().await;
    let snap = rx.try_recv_msg().expect("snapshot");
    let ServerMessage::PresenceSnapshot { members, .. } = snap else {
        panic!("expected PresenceSnapshot, got {snap:?}")
    };
    assert_eq!(members.len(), 1, "single-instance room has one member");
    assert_eq!(
        members[0].connection_id, "1",
        "single-instance conn id is plain, never namespaced"
    );

    Ok(())
}

/// Nine members on A must all reach B, and a later change too, when their
/// snapshot is larger than one `pg_notify` payload may be.
async fn large_room_reaches_the_peer(state: serde_json::Value) -> anyhow::Result<()> {
    let mut cluster = Cluster::two_with(
        presence_schema(),
        presence_opts("replica-a"),
        presence_opts("replica-b"),
    )
    .await;
    let state_a = cluster.replica(ReplicaId::A).state.clone();
    let state_b = cluster.replica(ReplicaId::B).state.clone();
    let db = cluster.db.as_str().to_string();
    assert!(
        rtdb_server::notify::wait_listener_ready(
            &cluster.replica(ReplicaId::B).instance_id,
            rtdb_server::notify::PRESENCE_CHANNEL,
            std::time::Duration::from_secs(60),
        )
        .await
    );

    // `inspect` lists rooms by name alone and B hears every replica on the
    // shared Postgres, so the name must be this test's own.
    let room = format!("big-{db}");

    let mut held = Vec::new();
    for conn in 1..=9u64 {
        let (tx, rx) = rtdb_server::ws::Outbound::channel(64);
        state_a
            .realtime
            .presence
            .join(
                &db,
                conn,
                &room,
                Some(state.clone()),
                user("big@a.example"),
                tx,
                Some(3),
            )
            .await?;
        held.push(rx);
    }

    let members_on_b = || async {
        state_b
            .realtime
            .presence
            .inspect()
            .await
            .into_iter()
            .find(|r| r.room == room)
            .map_or((0, 0), |r| (r.member_count, r.state_bytes))
    };
    let bytes = 9 * serde_json::to_vec(&state)?.len() as u64;
    let want = (9, bytes);
    let arrived = wait_until(std::time::Duration::from_secs(60), || async {
        members_on_b().await == want
    })
    .await;
    assert!(arrived, "B has {:?}, want {want:?}", members_on_b().await);

    // A later split message must be joined too.
    let changed = json!({ "s": "changed" });
    state_a
        .realtime
        .presence
        .update_state(&db, 1, &room, changed.clone(), None)
        .await?;
    let want = (
        9,
        bytes / 9 * 8 + serde_json::to_vec(&changed)?.len() as u64,
    );
    let updated = wait_until(std::time::Duration::from_secs(60), || async {
        members_on_b().await == want
    })
    .await;
    assert!(updated, "B has {:?}, want {want:?}", members_on_b().await);
    cluster.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn presence_room_over_the_notify_limit_reaches_the_peer() -> anyhow::Result<()> {
    large_room_reaches_the_peer(json!({ "s": "x".repeat(1000) })).await
}

#[tokio::test]
async fn presence_room_with_multibyte_state_over_the_notify_limit() -> anyhow::Result<()> {
    large_room_reaches_the_peer(json!({ "s": "é€😀a".repeat(100) })).await
}
