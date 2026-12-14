use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::common::{admin_post, fresh_db, mint_user_session, spawn_app, test_state_with_presence};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use rtdb_server::AppState;

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn ws_connect(addr: SocketAddr) -> WsStream {
    let (ws, _) = connect_async(format!("ws://{addr}/sync"))
        .await
        .expect("connect websocket");
    ws
}

async fn send_json(ws: &mut WsStream, msg: Value) {
    ws.send(Message::Text(msg.to_string().into()))
        .await
        .expect("send frame");
}

async fn recv_json(ws: &mut WsStream) -> Value {
    match ws.next().await.expect("stream ended").expect("frame ok") {
        Message::Text(text) => serde_json::from_str(&text).expect("parse json"),
        other => panic!("expected text frame, got {other:?}"),
    }
}

/// Authenticate as a v3 client: the explicit `protocolVersion: 3` is what
/// lets these tests receive `presenceDelta` frames — a connection that
/// omits the field (or negotiates below `PRESENCE_DELTA_MIN_VERSION`) keeps
/// getting full snapshots (see `legacy_connection_keeps_receiving_snapshots`).
async fn auth(ws: &mut WsStream, token: &str, db: &str) -> Value {
    send_json(
        ws,
        json!({"type": "auth", "token": token, "db": db, "protocolVersion": 3}),
    )
    .await;
    recv_json(ws).await
}

/// Authenticate WITHOUT a `protocolVersion` (legacy v1 semantics) — the
/// pre-delta SDK shape. Used by the gate test to prove such a connection
/// never sees a `presenceDelta`.
async fn auth_legacy(ws: &mut WsStream, token: &str, db: &str) -> Value {
    send_json(ws, json!({"type": "auth", "token": token, "db": db})).await;
    recv_json(ws).await
}

/// Allowlist every `email` for `db` via the admin route (mirrors
/// `per_row_auth_test.rs::wire_setup_two_users` exactly — the only established
/// way tests seed the db allowlist before a user-session handshake).
async fn allowlist(addr: SocketAddr, db: &str, emails: &[&str]) {
    for email in emails {
        let r = admin_post(
            addr,
            "/admin/allowlist",
            json!({"db": db, "action": "add", "email": email}),
        )
        .await;
        assert_eq!(
            r.status(),
            reqwest::StatusCode::OK,
            "allowlist add failed for {email}"
        );
    }
}

/// Read frames from `ws` until a `presenceSnapshot` for `room` whose member
/// count satisfies `pred`, discarding stray frames (e.g. `pong`). Bounded by a
/// 2s timeout so a missing/wrong snapshot fails the test fast instead of
/// hanging the binary. Returns the matching snapshot for member-level
/// assertions.
async fn drain_until_snapshot<F>(ws: &mut WsStream, room: &str, pred: F) -> Value
where
    F: Fn(usize) -> bool,
{
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let msg = recv_json(ws).await;
            if msg["type"] == "presenceSnapshot" && msg["room"] == room {
                let n = msg["members"].as_array().map(|a| a.len()).unwrap_or(0);
                if pred(n) {
                    return msg;
                }
            }
        }
    })
    .await
    .expect("timed out waiting for presenceSnapshot")
}

/// Read frames from `ws` until a `presenceDelta` for `room` matching `pred`
/// (invoked with the frame itself, so a caller can inspect `joined`/`left`/
/// `stateChanged`), discarding stray frames. A connection only ever receives
/// a delta once it has been sent at least one `presenceSnapshot` for the room
/// (`flush_once`'s `caught_up` gate — see `presence.rs`), so every test that
/// uses this must have already drained that connection's initial snapshot.
/// Bounded by a 2s timeout, same rationale as `drain_until_snapshot`.
async fn drain_until_delta<F>(ws: &mut WsStream, room: &str, pred: F) -> Value
where
    F: Fn(&Value) -> bool,
{
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let msg = recv_json(ws).await;
            if msg["type"] == "presenceDelta" && msg["room"] == room && pred(&msg) {
                return msg;
            }
        }
    })
    .await
    .expect("timed out waiting for presenceDelta")
}

/// Mint a user session with an identity derived from `db` so concurrent tests
/// in the same binary never collide on `rtdb_auth.users.id` / `.email` /
/// `.github_id` (all UNIQUE). Mirrors `per_row_auth_test.rs::alice_uid`'s
/// rationale. Returns `(token, email)`.
async fn mint_user_for_db(state: &Arc<AppState>, db: &str, suffix: &str) -> (String, String) {
    let email = format!("{suffix}-{db}@example.com");
    let user_id = format!("{suffix}-{db}");
    let token = mint_user_session(&state.pool, &user_id, &email).await;
    (token, email)
}

/// Two connections join the same room; each receives a `presenceSnapshot`
/// containing the other. Drives determinism by explicitly flushing the
/// presence manager after each client action (the interval=0 background flush
/// task also spins, but `flush_once` guarantees the snapshot is enqueued before
/// we drain).
#[tokio::test]
async fn two_conns_see_each_other_in_a_room() {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_a, email_a) = mint_user_for_db(&state, &db, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db, "b").await;
    allowlist(addr, &db, &[&email_a, &email_b]).await;

    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    let ok_a = auth(&mut wa, &token_a, &db).await;
    let ok_b = auth(&mut wb, &token_b, &db).await;
    assert_eq!(ok_a["type"], json!("authOk"));
    assert_eq!(ok_b["type"], json!("authOk"));

    // wa joins first → 1-member snapshot to wa. That snapshot marks wa
    // caught_up, so every LATER broadcast to wa is a delta, not a snapshot.
    send_json(&mut wa, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    let snap = drain_until_snapshot(&mut wa, "doc:1", |n| n == 1).await;
    assert_eq!(snap["members"].as_array().map(|a| a.len()), Some(1));

    // wb joins → the ALREADY-caught-up wa gets a delta (wb joined); the
    // FRESHLY-joining wb still gets its own full snapshot (nothing to diff
    // against yet).
    send_json(&mut wb, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    let delta_a = drain_until_delta(&mut wa, "doc:1", |_| true).await;
    let snap_b = drain_until_snapshot(&mut wb, "doc:1", |n| n == 2).await;
    assert_eq!(
        delta_a["joined"].as_array().map(|a| a.len()),
        Some(1),
        "wa's delta should report wb joining"
    );
    assert!(
        delta_a["left"].as_array().is_none_or(|a| a.is_empty()),
        "no one left"
    );
    assert_eq!(snap_b["members"].as_array().map(|a| a.len()), Some(2));
}

/// The ARC-013 gate, end to end: a connection that negotiated v3 receives a
/// `presenceDelta` on the next flush, while a legacy connection (no
/// `protocolVersion` on its auth frame) in the SAME room receives a full
/// `presenceSnapshot` instead — an SDK that predates the delta frame never
/// sees a message type its parser rejects, so the rollout is not lockstep.
#[tokio::test]
async fn legacy_connection_keeps_receiving_snapshots() {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_a, email_a) = mint_user_for_db(&state, &db, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db, "b").await;
    allowlist(addr, &db, &[&email_a, &email_b]).await;

    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    let ok_a = auth(&mut wa, &token_a, &db).await; // v3: deltas enabled
    let ok_b = auth_legacy(&mut wb, &token_b, &db).await; // legacy: never
    assert_eq!(ok_a["type"], json!("authOk"));
    assert_eq!(ok_b["type"], json!("authOk"));

    send_json(&mut wa, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    let snap_a = drain_until_snapshot(&mut wa, "doc:1", |n| n == 1).await;
    assert_eq!(snap_a["type"], json!("presenceSnapshot"));

    send_json(&mut wb, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    // wb's first broadcast is a full snapshot (fresh join); whichever flush
    // (background or explicit) delivers it carries both members.
    let snap_b = drain_until_snapshot(&mut wb, "doc:1", |n| n == 2).await;
    assert_eq!(snap_b["type"], json!("presenceSnapshot"));

    // A state change on the next flush: the v3 connection gets a delta;
    // the legacy connection gets a full snapshot whose members carry the
    // new state — never a `presenceDelta` frame.
    send_json(
        &mut wa,
        json!({"type": "presenceState", "room": "doc:1", "state": {"cursor": 7}}),
    )
    .await;
    state.realtime.presence.flush_once().await;
    let delta_a = drain_until_delta(&mut wa, "doc:1", |d| {
        d["stateChanged"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    assert_eq!(delta_a["type"], json!("presenceDelta"));
    assert_eq!(delta_a["stateChanged"][0]["state"], json!({"cursor": 7}));

    let frame_b = recv_json(&mut wb).await;
    assert_eq!(
        frame_b["type"],
        json!("presenceSnapshot"),
        "a legacy connection must receive a snapshot, not a delta"
    );
    let members_b = frame_b["members"].as_array().unwrap();
    assert_eq!(members_b.len(), 2);
    assert!(
        members_b.iter().any(|m| m["state"] == json!({"cursor": 7})),
        "legacy snapshot carries the updated state"
    );
}

/// A `presenceState` update from one member is observed, via the next
/// snapshot, by its peer. Asserts both the member count is unchanged AND the
/// peer's snapshot carries the new state blob on the updating member.
#[tokio::test]
async fn state_update_is_observed_by_peer() {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_a, email_a) = mint_user_for_db(&state, &db, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db, "b").await;
    allowlist(addr, &db, &[&email_a, &email_b]).await;

    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    auth(&mut wa, &token_a, &db).await;
    auth(&mut wb, &token_b, &db).await;

    send_json(&mut wa, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    // wa's first snapshot marks it caught_up, so its own next broadcast (wb's
    // join, below) is a delta.
    drain_until_snapshot(&mut wa, "doc:1", |n| n == 1).await;

    send_json(&mut wb, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    drain_until_delta(&mut wa, "doc:1", |_| true).await;
    drain_until_snapshot(&mut wb, "doc:1", |n| n == 2).await;

    // wa publishes a state update; both wa and wb are now caught up (each got
    // their own snapshot above), so wb's next broadcast is a delta whose
    // `stateChanged` carries wa's updated state.
    send_json(
        &mut wa,
        json!({"type": "presenceState", "room": "doc:1", "state": {"typing": true}}),
    )
    .await;
    state.realtime.presence.flush_once().await;
    let delta = drain_until_delta(&mut wb, "doc:1", |d| {
        d["stateChanged"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    assert!(
        delta["joined"].as_array().is_none_or(|a| a.is_empty()),
        "no one joined"
    );
    assert!(
        delta["left"].as_array().is_none_or(|a| a.is_empty()),
        "no one left"
    );
    let state_changed = delta["stateChanged"].as_array().expect("stateChanged");
    let has_typing = state_changed
        .iter()
        .any(|m| m["state"] == json!({"typing": true}));
    assert!(
        has_typing,
        "peer's delta should carry wa's updated state; got {delta}"
    );
}

/// A presenceState ttl clears the sender's state to null (member still present),
/// observed by the peer via a presenceSnapshot.
#[tokio::test]
async fn ttl_expires_state_to_null_member_remains() {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_a, email_a) = mint_user_for_db(&state, &db, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db, "b").await;
    allowlist(addr, &db, &[&email_a, &email_b]).await;
    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    assert_eq!(auth(&mut wa, &token_a, &db).await["type"], json!("authOk"));
    assert_eq!(auth(&mut wb, &token_b, &db).await["type"], json!("authOk"));

    // both join in the same flush tick -> 2-member snapshot to both (the
    // room's first-ever flush, so nobody is caught_up yet). Every LATER
    // broadcast to wb is a delta.
    send_json(&mut wa, json!({"type": "presence", "room": "doc:1"})).await;
    send_json(&mut wb, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    let _ = drain_until_snapshot(&mut wb, "doc:1", |n| n == 2).await;

    // conn A arms a 100ms ttl on its typing state.
    send_json(
        &mut wa,
        json!({"type": "presenceState", "room": "doc:1", "state": {"typing": true}, "ttlMs": 100}),
    )
    .await;
    state.realtime.presence.flush_once().await;
    // peer observes typing:true via a delta's stateChanged entry.
    let delta = drain_until_delta(&mut wb, "doc:1", |d| {
        d["stateChanged"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    let typing = delta["stateChanged"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["state"]["typing"] == json!(true));
    assert!(typing, "peer saw typing:true before ttl");
    assert!(
        delta["joined"].as_array().is_none_or(|a| a.is_empty())
            && delta["left"].as_array().is_none_or(|a| a.is_empty()),
        "only a state change happened"
    );

    // wait out the ttl, then drive expiry + flush explicitly.
    tokio::time::sleep(std::time::Duration::from_millis(140)).await;
    state.realtime.presence.expire_once().await;
    state.realtime.presence.flush_once().await;

    // peer sees conn A's state clear to null via another delta's
    // stateChanged (never `left` — expiry clears state, not membership).
    let delta = drain_until_delta(&mut wb, "doc:1", |d| {
        d["stateChanged"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    assert!(
        delta["left"].as_array().is_none_or(|a| a.is_empty()),
        "expiry clears state, not membership — must never appear as left"
    );
    let state_changed = delta["stateChanged"].as_array().unwrap();
    assert!(state_changed.iter().any(|m| m["state"].is_null()));
    assert!(
        state_changed
            .iter()
            .all(|m| m["state"]["typing"] != json!(true))
    );
}

/// `leavePresence` removes the member; the survivor's next snapshot shrinks
/// to 1. (The leaver is NOT broadcast to — `leave` drops them from the room
/// before the flush sends the snapshot — so only the survivor observes it.)
#[tokio::test]
async fn leave_shrinks_the_room() {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_a, email_a) = mint_user_for_db(&state, &db, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db, "b").await;
    allowlist(addr, &db, &[&email_a, &email_b]).await;

    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    auth(&mut wa, &token_a, &db).await;
    auth(&mut wb, &token_b, &db).await;

    send_json(&mut wa, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    // wa's first snapshot marks it caught_up, so its next broadcast (wb's
    // join) is a delta, not a snapshot.
    drain_until_snapshot(&mut wa, "doc:1", |n| n == 1).await;

    send_json(&mut wb, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    drain_until_delta(&mut wa, "doc:1", |_| true).await;
    drain_until_snapshot(&mut wb, "doc:1", |n| n == 2).await;

    // wb leaves; wa (already caught_up) sees it via a delta's `left` list.
    send_json(&mut wb, json!({"type": "leavePresence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    let delta = drain_until_delta(&mut wa, "doc:1", |d| {
        d["left"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    assert!(
        delta["joined"].as_array().is_none_or(|a| a.is_empty()),
        "no one joined"
    );
    assert_eq!(delta["left"].as_array().map(|a| a.len()), Some(1));
}

/// An abrupt TCP disconnect fires the `remove_conn` hook (ws.rs cleanup),
/// which evicts the member from every room; the survivor sees the room shrink.
/// Bound by a 3s timeout — the TCP close is detected quickly by tokio, but the
/// server's ws loop return + `remove_conn` + background flush task takes a few
/// ticks, so the outer wait must accommodate that polling cadence.
#[tokio::test]
async fn disconnect_evicts_the_member() {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (token_a, email_a) = mint_user_for_db(&state, &db, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db, "b").await;
    allowlist(addr, &db, &[&email_a, &email_b]).await;

    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    auth(&mut wa, &token_a, &db).await;
    auth(&mut wb, &token_b, &db).await;

    send_json(&mut wa, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    // wa's first snapshot marks it caught_up, so its next broadcast (wb's
    // join) is a delta, not a snapshot.
    drain_until_snapshot(&mut wa, "doc:1", |n| n == 1).await;

    send_json(&mut wb, json!({"type": "presence", "room": "doc:1"})).await;
    state.realtime.presence.flush_once().await;
    drain_until_delta(&mut wa, "doc:1", |_| true).await;
    drain_until_snapshot(&mut wb, "doc:1", |n| n == 2).await;

    // Drop wb's socket → server reads EOF → remove_conn → room dirty → the
    // interval=0 background flush task broadcasts a delta (wa is already
    // caught_up) reporting wb's departure.
    // An explicit `flush_once` here would race the background task (both drain
    // the same dirty set under one mutex), so we rely on the background task.
    drop(wb);
    // `drain_until_delta`'s own 2s timeout is the single bound on the
    // eviction wait — the prior outer 3s wrapper was unreachable dead code (the
    // inner helper times out first). The interval=0 flush task enqueues the
    // eviction delta within milliseconds of the TCP close, so 2s is ample.
    let delta = drain_until_delta(&mut wa, "doc:1", |d| {
        d["left"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    assert_eq!(delta["left"].as_array().map(|a| a.len()), Some(1));
}

/// A connection authed to db1 joining room "X" and a connection authed to db2
/// joining room "X" are in different room instances (presence is db-sharded):
/// neither ever sees the other. Asserted at the wire (each client's snapshot
/// for "X" has exactly 1 member) AND at the manager's `snapshot()` API (db1
/// room "X" and db2 room "X" each have 1 member, never 2), plus a bounded
/// negative check that wa receives no frame at all after wb's db2 join.
#[tokio::test]
async fn rooms_are_db_scoped() {
    let state: Arc<AppState> = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db1 = fresh_db(&state).await;
    let db2 = fresh_db(&state).await;
    // Identities are derived per-db so both dbs can mint without colliding
    // on the shared `rtdb_auth.users` UNIQUE constraints.
    let (token_a, email_a) = mint_user_for_db(&state, &db1, "a").await;
    let (token_b, email_b) = mint_user_for_db(&state, &db2, "b").await;
    allowlist(addr, &db1, &[&email_a, &email_b]).await;
    allowlist(addr, &db2, &[&email_a, &email_b]).await;

    let mut wa = ws_connect(addr).await;
    let mut wb = ws_connect(addr).await;
    auth(&mut wa, &token_a, &db1).await;
    auth(&mut wb, &token_b, &db2).await;

    // wa joins "X" in db1 → 1-member snapshot.
    send_json(&mut wa, json!({"type": "presence", "room": "X"})).await;
    state.realtime.presence.flush_once().await;
    let snap_a = drain_until_snapshot(&mut wa, "X", |n| n == 1).await;
    assert_eq!(snap_a["members"].as_array().map(|a| a.len()), Some(1));

    // wb joins "X" in db2 → 1-member snapshot (a DIFFERENT room instance).
    send_json(&mut wb, json!({"type": "presence", "room": "X"})).await;
    state.realtime.presence.flush_once().await;
    let snap_b = drain_until_snapshot(&mut wb, "X", |n| n == 1).await;
    assert_eq!(snap_b["members"].as_array().map(|a| a.len()), Some(1));

    // wb's join must not have leaked into db1's room "X": wa should not see a
    // 2-member snapshot. Verify at the db-sharded manager state...
    let db1_members = state.realtime.presence.snapshot(&db1, "X").await;
    let db2_members = state.realtime.presence.snapshot(&db2, "X").await;
    assert_eq!(db1_members.len(), 1, "db1 room X has only wa");
    assert_eq!(db2_members.len(), 1, "db2 room X has only wb");
    // ...and at the wire: wa receives NO frame within 150ms after wb's db2
    // join, because db1's room "X" was never dirtied by wb's action. 150ms is
    // a safe negative window: the flush task runs at interval=0 here (a genuine
    // cross-db leak would land within ~ms, not 150), the only periodic wire
    // frame is the 30s PING (well outside this window), and the dirty set is
    // keyed by (db, room) so a db2 join can never mark db1's room dirty.
    let leaked = tokio::time::timeout(Duration::from_millis(150), wa.next()).await;
    assert!(
        leaked.is_err(),
        "wa should not receive any frame from wb's db2 join, got {leaked:?}"
    );
}

// --- Smoke test (Task 7) — retained --------------------------------------

#[tokio::test]
async fn presence_manager_is_wired_and_disabled_by_default() {
    let state = crate::common::test_state().await;
    let cfg = state.realtime.presence.config();
    assert!(!cfg.enabled, "test_config defaults presence off");
    // joining is rejected when disabled.
    let (t, _rx_hold1) = rtdb_server::ws::Outbound::channel(64);
    let err = state
        .realtime
        .presence
        .join(
            "any",
            1,
            "room",
            None,
            rtdb_server::protocol::AuthedUser {
                kind: rtdb_server::protocol::UserKind::Machine,
                email: None,
                name: None,
                github_login: None,
                github_id: None,
                user_id: None,
                session_id: None,
            },
            t,
            Some(3),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, rtdb_server::error::ErrorCode::Forbidden);
}

// =====================================================================
// RT-008 regression (adversarial round 1, high): a machine token revoked
// after the handshake kept a fully live presence session — `presenceState`
// published without any per-op authorize re-check, and `flush_once` fanned
// deltas out to every session with no credential-liveness check, so the
// revoked connection kept receiving other members' states and its own
// publishes kept reaching the room. `presenceState`/`leavePresence` now
// re-run `authorize_op`, and the ping-cycle liveness sweep closes a
// revoked connection (4401), which `remove_conn` turns into presence
// eviction for every watcher.
// =====================================================================
#[tokio::test]
async fn revoked_connection_is_refused_and_evicted_from_presence() -> anyhow::Result<()> {
    let state = test_state_with_presence().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    // Two machine tokens; keep the victim's tokenId for revocation.
    // Capture a plain String, NOT a TestDb clone: every TestDb drop queues
    // the database for deletion, so a clone dropped at closure end would
    // delete the db out from under the running test (its tokens go with it).
    let db_name = db.as_str().to_string();
    let mint = |name: &'static str| {
        let db = db_name.clone();
        async move {
            let resp =
                admin_post(addr, "/admin/mint-token", json!({ "db": db, "name": name })).await;
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let body: Value = resp.json().await.expect("mint json");
            (
                body["token"].as_str().expect("token").to_string(),
                body["tokenId"].as_str().expect("tokenId").to_string(),
            )
        }
    };
    let (token_v, token_id_v) = mint("victim").await;
    let (token_w, _token_id_w) = mint("watcher").await;

    let mut victim = ws_connect(addr).await;
    auth(&mut victim, &token_v, &db).await;
    send_json(
        &mut victim,
        json!({"type": "presence", "room": "doc:1", "state": {"who": "v"}}),
    )
    .await;
    state.realtime.presence.flush_once().await;
    let probe = tokio::time::timeout(Duration::from_secs(2), victim.next()).await;
    let first = match probe {
        Ok(Some(Ok(Message::Text(text)))) => {
            let v: Value = serde_json::from_str(&text).expect("frame json");
            v
        }
        other => panic!("unexpected victim frame after join: {other:?}"),
    };
    assert_eq!(
        first["type"],
        json!("presenceSnapshot"),
        "victim's join must produce its snapshot, got {first}"
    );
    assert_eq!(first["members"].as_array().map(|a| a.len()), Some(1));

    let mut watcher = ws_connect(addr).await;
    auth(&mut watcher, &token_w, &db).await;
    send_json(
        &mut watcher,
        json!({"type": "presence", "room": "doc:1", "state": {"who": "w"}}),
    )
    .await;
    state.realtime.presence.flush_once().await;
    drain_until_snapshot(&mut watcher, "doc:1", |n| n == 2).await;
    // The victim (already caught up) gets a delta for the watcher's join.
    let delta = drain_until_delta(&mut victim, "doc:1", |d| {
        d["joined"].as_array().is_some_and(|a| !a.is_empty())
    })
    .await;
    assert_eq!(delta["joined"].as_array().map(|a| a.len()), Some(1));

    // Revoke the victim's token.
    let resp = admin_post(
        addr,
        "/admin/revoke-token",
        json!({ "tokenId": token_id_v }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "revoke");

    // The victim's next presenceState publish must be refused (per-op
    // authorize re-check), while the connection is still open.
    send_json(
        &mut victim,
        json!({"type": "presenceState", "room": "doc:1", "state": {"who": "v2"}}),
    )
    .await;
    let reply = recv_json(&mut victim).await;
    assert!(
        reply["type"] == json!("presenceErr") || reply["type"] == json!("authErr"),
        "revoked token's presenceState must be refused, got {reply}"
    );
    assert_eq!(
        reply["error"]["code"],
        json!("UNAUTHORIZED"),
        "refusal must carry the revocation"
    );

    // The watcher's state change may still reach the victim during the
    // documented liveness-sweep window (SWEEP_INTERVAL_MS = 5 s: the Session
    // deliberately carries no credential, so the manager cannot re-validate
    // per push) — but the sweep must close the victim's socket with the auth
    // close code within that window, which evicts it from every room.
    send_json(
        &mut watcher,
        json!({"type": "presenceState", "room": "doc:1", "state": {"who": "w2"}}),
    )
    .await;
    state.realtime.presence.flush_once().await;
    let deadline = Duration::from_secs(15); // sweep (5 s) + flush cadence margin
    let start = std::time::Instant::now();
    loop {
        let remaining = deadline.saturating_sub(start.elapsed());
        assert!(remaining > Duration::ZERO, "victim was never evicted");
        match tokio::time::timeout(remaining, victim.next()).await {
            Ok(Some(Ok(Message::Close(frame)))) => {
                let code: u16 = frame.map(|f| u16::from(f.code)).unwrap_or(0);
                assert_eq!(code, 4401, "expected the auth close code, got {code}");
                break;
            }
            Ok(Some(Ok(_))) => continue, // in-window fan-out before the sweep
            Ok(Some(Err(_))) | Ok(None) => break, // stream torn down without a close frame
            Err(_) => panic!("timed out waiting for the victim's eviction close"),
        }
    }

    // And the watcher must see the victim leave the room (remove_conn →
    // eviction flush), within the normal flush cadence.
    let gone = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let msg = recv_json(&mut watcher).await;
            if msg["type"] == "presenceDelta" && msg["room"] == json!("doc:1") {
                let left: Vec<&Value> = msg["left"]
                    .as_array()
                    .map(|a| a.iter().collect())
                    .unwrap_or_default();
                if !left.is_empty() {
                    return true;
                }
                if msg["members"].as_array().is_some_and(|a| a.len() <= 1) {
                    return true;
                }
            }
            if msg["type"] == "presenceSnapshot" && msg["room"] == json!("doc:1") {
                let n = msg["members"].as_array().map(|a| a.len()).unwrap_or(99);
                if n <= 1 {
                    return true;
                }
            }
        }
    })
    .await;
    assert!(gone.is_ok(), "watcher never saw the victim evicted");
    Ok(())
}
