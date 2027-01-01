use super::driver::{Driver, backoff_delay, canonical_key, jitter_fraction, sync_url};
use super::server_msg::{apply_optimistic, apply_server_message, maybe_unsubscribe};
use super::state::Tuning;
use super::state::{
    ClientInner, ClientStatus, Cmd, Config, ConnectionState, Liveness, OptimisticState,
    PendingQueues, PresenceMaps, PresenceRoomState, PresenceSnapshot, ScheduleOutcome, Snapshot,
    SubMaps, SubState, WorkflowOutcome,
};
use crate::error::{ErrorCode, RtDbError};
use crate::feed::FeedMaps;
use crate::mutation::Transaction;
use crate::query::Query;
use crate::wire::{
    ClientMessage, ScheduleInfo, ScheduleKind, ScheduleStatus, ScheduleWhen, ServerMessage,
    WorkflowInfo, WorkflowSpec, WorkflowStatus,
};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::query::TableQuery;
use crate::wire::WorkflowStepSpec;
use serde_json::{Value, json};

fn q(table: &str) -> Query {
    TableQuery::new(table).collect()
}

#[test]
fn sync_url_flips_scheme() {
    assert_eq!(sync_url("http://h:8000"), "ws://h:8000");
    assert_eq!(sync_url("https://h"), "wss://h");
    assert_eq!(sync_url("https://h/"), "wss://h");
    assert_eq!(sync_url("https://h//"), "wss://h");
    assert_eq!(sync_url("wss://h"), "wss://h");
    assert_eq!(sync_url("ws://h/sync"), "ws://h/sync");
}

#[test]
fn canonical_key_dedups_same_shape() {
    let a = canonical_key(&q("items"));
    let b = canonical_key(&q("items"));
    let c = canonical_key(&TableQuery::new("items").take(5));
    assert_eq!(a, b, "same shape must share a key");
    assert_ne!(a, c, "different shape must differ");
}

#[test]
fn backoff_is_bounded_and_jittered() {
    let base = Duration::from_millis(100);
    let max = Duration::from_secs(1);
    for attempt in 0..8 {
        let d = backoff_delay(base, max, attempt);
        assert!(d <= max, "attempt {attempt} exceeded ceiling: {d:?}");
        assert!(d >= base / 2, "attempt {attempt} below half-base: {d:?}");
    }
    let d0 = backoff_delay(base, max, 0);
    assert!(d0 >= base / 2 && d0 <= base);
}

#[test]
fn jitter_fraction_in_unit_range() {
    for _ in 0..256 {
        let f = jitter_fraction();
        assert!((0.0..1.0).contains(&f), "out of range: {f}");
    }
}

// ── message (de)serialization round-trips ───────────────────────────────

#[test]
fn auth_frame_shape() {
    let v = serde_json::to_value(ClientMessage::Auth {
        token: Some("t".into()),
        db: "d".into(),
        protocol_version: None,
    })
    .unwrap();
    assert_eq!(v, json!({"type":"auth","token":"t","db":"d"}));
}

#[test]
fn empty_mutate_frame_shape() {
    let v = serde_json::to_value(ClientMessage::Mutate {
        mut_id: "mut-1".into(),
        idempotency_key: Some("k".into()),
        txn: Transaction { steps: vec![] },
    })
    .unwrap();
    assert_eq!(
        v,
        json!({"type":"mutate","mutId":"mut-1","idempotencyKey":"k","txn":{"steps":[]}})
    );
}

#[test]
fn schedule_client_frame_shapes() {
    let s = serde_json::to_value(ClientMessage::Schedule {
        schedule_id: "sch-1".into(),
        when: ScheduleWhen::Cron {
            expr: "*/5 * * * *".into(),
            tz: None,
        },
        txn: Transaction { steps: vec![] },
        external: None,
    })
    .unwrap();
    assert_eq!(
        s,
        json!({
            "type":"schedule",
            "scheduleId":"sch-1",
            "when":{"type":"cron","expr":"*/5 * * * *"},
            "txn":{"steps":[]}
        })
    );
    // `external: true` (external-claim mode) rides on the same frame;
    // `None` above is omitted entirely, never serialized as `null`.
    let ext = serde_json::to_value(ClientMessage::Schedule {
        schedule_id: "sch-1".into(),
        when: ScheduleWhen::AfterMs { ms: 100 },
        txn: Transaction { steps: vec![] },
        external: Some(true),
    })
    .unwrap();
    assert_eq!(
        ext,
        json!({
            "type":"schedule",
            "scheduleId":"sch-1",
            "when":{"type":"afterMs","ms":100},
            "txn":{"steps":[]},
            "external":true
        })
    );
    assert_eq!(
        serde_json::to_value(ClientMessage::CancelSchedule {
            schedule_id: "sch-1".into(),
            id: "job-1".into(),
        })
        .unwrap(),
        json!({"type":"cancelSchedule","scheduleId":"sch-1","id":"job-1"})
    );
    assert_eq!(
        serde_json::to_value(ClientMessage::ListSchedules {
            schedule_id: "sch-1".into()
        })
        .unwrap(),
        json!({"type":"listSchedules","scheduleId":"sch-1"})
    );
}

#[test]
fn workflow_client_frame_shapes() {
    let spec = WorkflowSpec {
        name: "drip".into(),
        steps: vec![WorkflowStepSpec {
            txn: Some(Transaction { steps: vec![] }),
            await_signal: None,
            retry: None,
            sleep_before_ms: None,
        }],
    };
    let s = serde_json::to_value(ClientMessage::StartWorkflow {
        workflow_id: "wf-1".into(),
        spec,
    })
    .unwrap();
    assert_eq!(
        s,
        json!({
            "type":"startWorkflow",
            "workflowId":"wf-1",
            "spec":{"name":"drip","steps":[{"txn":{"steps":[]}}]}
        })
    );
    assert_eq!(
        serde_json::to_value(ClientMessage::CancelWorkflow {
            workflow_id: "wf-2".into(),
            id: "wf-9".into(),
        })
        .unwrap(),
        json!({"type":"cancelWorkflow","workflowId":"wf-2","id":"wf-9"})
    );
    // signalWorkflow: payload included when Some, omitted when None.
    assert_eq!(
        serde_json::to_value(ClientMessage::SignalWorkflow {
            workflow_id: "wf-4".into(),
            id: "wf-9".into(),
            name: "approve".into(),
            payload: Some(json!({"ok": true})),
        })
        .unwrap(),
        json!({"type":"signalWorkflow","workflowId":"wf-4","id":"wf-9",
               "name":"approve","payload":{"ok":true}})
    );
    assert_eq!(
        serde_json::to_value(ClientMessage::SignalWorkflow {
            workflow_id: "wf-4".into(),
            id: "wf-9".into(),
            name: "approve".into(),
            payload: None,
        })
        .unwrap(),
        json!({"type":"signalWorkflow","workflowId":"wf-4","id":"wf-9","name":"approve"})
    );
    assert_eq!(
        serde_json::to_value(ClientMessage::ListWorkflows {
            workflow_id: "wf-3".into(),
            status: None,
        })
        .unwrap(),
        json!({"type":"listWorkflows","workflowId":"wf-3"})
    );
    assert_eq!(
        serde_json::to_value(ClientMessage::ListWorkflows {
            workflow_id: "wf-3".into(),
            status: Some(WorkflowStatus::Failed),
        })
        .unwrap(),
        json!({"type":"listWorkflows","workflowId":"wf-3","status":"failed"})
    );
}

#[test]
fn server_messages_round_trip() {
    let cases = vec![
        json!({"type":"queryUpdate","queryId":"sub-1","result":[{"_id":"a"}]}),
        json!({"type":"mutateOk","mutId":"mut-1","results":[]}),
        json!({"type":"mutateErr","mutId":"mut-2","error":{"code":"NOT_FOUND","message":"x"}}),
        json!({"type":"subscribeErr","queryId":"sub-1","error":{"code":"BAD_REQUEST","message":"bad index"}}),
        json!({"type":"scheduleOk","scheduleId":"sch-1","id":"job-9"}),
        json!({"type":"scheduleErr","scheduleId":"sch-1","error":{"code":"BAD_REQUEST","message":"bad cron"}}),
        json!({"type":"scheduleAck","scheduleId":"sch-1","ok":true}),
        json!({"type":"scheduleAck","scheduleId":"sch-1","ok":false,"error":{"code":"NOT_FOUND","message":"missing job"}}),
        json!({"type":"listSchedulesOk","scheduleId":"sch-1","schedules":[]}),
        json!({"type":"startWorkflowOk","workflowId":"wf-1","info":{"id":"wf1","name":"drip","status":"pending","currentStep":0,"stepCount":2,"attempts":0,"sleepUntil":123,"createdAt":1,"updatedAt":2}}),
        json!({"type":"startWorkflowErr","workflowId":"wf-2","error":{"code":"BAD_REQUEST","message":"bad spec"}}),
        json!({"type":"workflowAck","workflowId":"wf-3","ok":true}),
        json!({"type":"workflowAck","workflowId":"wf-4","ok":false,"error":{"code":"NOT_FOUND","message":"no such run"}}),
        json!({"type":"listWorkflowsOk","workflowId":"wf-5","workflows":[]}),
        json!({"type":"pong"}),
    ];
    for raw in cases {
        let msg: ServerMessage = serde_json::from_value(raw.clone()).unwrap();
        let back = serde_json::to_value(&msg).unwrap();
        assert_eq!(back, raw);
    }
}

// ── subscription-state / routing logic (no live server) ─────────────────
//
// `apply_server_message` operates on the shared sub maps and a local pending
// map; exercise it directly to cover QueryUpdate, SubscribeErr, MutateOk/Err.

fn rig_with_sub() -> (Arc<ClientInner>, watch::Receiver<Snapshot>) {
    rig_with_sub_and_config(Config::default())
}

fn rig_with_sub_and_config(config: Config) -> (Arc<ClientInner>, watch::Receiver<Snapshot>) {
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel::<Cmd>();
    let (status_tx, _status_rx) = watch::channel(ClientStatus::default());
    let inner = Arc::new(ClientInner {
        url: "ws://h".into(),
        db: "d".into(),
        config,
        tuning: Tuning::default(),
        get_token: Box::new(|| Box::pin(async { None })),
        cmd_tx,
        status_tx,
        subs: Mutex::new(SubMaps::default()),
        presence: Mutex::new(PresenceMaps::default()),
        feeds: Mutex::new(FeedMaps::default()),
        generation: Arc::new(AtomicU64::new(0)),
        closed: Arc::new(AtomicBool::new(false)),
        sub_counter: AtomicU64::new(1),
        feed_counter: AtomicU64::new(1),
        mut_counter: AtomicU64::new(1),
        sched_counter: AtomicU64::new(1),
        wf_counter: AtomicU64::new(1),
    });
    let query = q("items");
    let (tx, rx) = watch::channel(Snapshot::Pending);
    let sub = Arc::new(SubState {
        query_id: "sub-1".into(),
        query: query.clone(),
        tx,
        refcount: AtomicU64::new(1),
        optimistic: Mutex::new(OptimisticState::default()),
        retries: Default::default(),
    });
    {
        let mut maps = inner.subs.lock().unwrap();
        maps.by_key.insert(canonical_key(&query), sub);
        maps.by_id.insert("sub-1".into(), canonical_key(&query));
    }
    (inner, rx)
}

/// Lock the maps and grab the lone seeded sub's `Arc`. Helper for tests that
/// need to seed `optimistic` state before delivering a server message.
fn only_sub(maps: &SubMaps) -> Arc<SubState> {
    maps.by_key
        .values()
        .next()
        .expect("rig seeds one sub")
        .clone()
}

#[test]
fn query_update_delivers_value() {
    let (inner, rx) = rig_with_sub();
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::QueryUpdate {
            query_id: "sub-1".into(),
            result: json!([{"_id":"a"}]),
        },
        &mut queues,
    );
    assert!(matches!(rx.borrow().clone(), Snapshot::Value(_)));
}

#[test]
fn subscribe_err_routes_error_and_removes() {
    let (inner, rx) = rig_with_sub();
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::SubscribeErr {
            query_id: "sub-1".into(),
            error: RtDbError::new(ErrorCode::BadRequest, "bad index"),
        },
        &mut queues,
    );
    assert!(matches!(rx.borrow().clone(), Snapshot::Error(_)));
    let maps = inner.subs.lock().unwrap();
    assert!(maps.by_id.is_empty() && maps.by_key.is_empty());
    assert!(maps.overlays.is_empty());
}

#[tokio::test]
async fn mutate_ok_and_err_resolve_pending() {
    let (inner, _) = rig_with_sub();
    let mut queues = PendingQueues::default();
    let (tx_ok, rx_ok) = oneshot::channel();
    let (tx_err, rx_err) = oneshot::channel();
    queues.mutate.insert("mut-1".into(), tx_ok);
    queues.mutate.insert("mut-2".into(), tx_err);

    apply_server_message(
        &inner,
        ServerMessage::MutateOk {
            mut_id: "mut-1".into(),
            results: vec![json!({"id":"a"})],
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::MutateErr {
            mut_id: "mut-2".into(),
            error: RtDbError::new(ErrorCode::NotFound, "x"),
        },
        &mut queues,
    );
    let ok = rx_ok.await.unwrap().unwrap();
    assert_eq!(ok.len(), 1);
    let err = rx_err.await.unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    assert!(queues.mutate.is_empty());
}

// ── presence routing ───────────────────────────────────────────────────
//
// Mirror how queryUpdate/SubscribeErr route to a per-id handler, but for
// presence: a presenceSnapshot fans out to the room's watch sender, and a
// presenceErr sets the Error state (mirrors the TS client dropping listeners).

/// Helper: build an inner with one seeded presence room and return the receiver.
fn rig_with_presence(room: &str) -> (Arc<ClientInner>, watch::Receiver<PresenceSnapshot>) {
    let (inner, _) = rig_with_sub();
    let (tx, rx) = watch::channel(PresenceSnapshot::Pending);
    let state = Arc::new(PresenceRoomState {
        room: room.to_string(),
        state: Mutex::new(None),
        expires_at: Mutex::new(None),
        last_seq: Mutex::new(None),
        tx,
        confirmed: AtomicBool::new(false),
        refused: AtomicBool::new(false),
        updates: AtomicU64::new(0),
        update_error: Default::default(),
    });
    inner
        .presence
        .lock()
        .unwrap()
        .by_room
        .insert(room.to_string(), state);
    (inner, rx)
}

/// Same as [`rig_with_presence`] but keeps the command receiver, so a test
/// can observe the `Cmd::PresenceResync` the gap detector queues.
fn rig_with_presence_and_cmds(
    room: &str,
) -> (
    Arc<ClientInner>,
    watch::Receiver<PresenceSnapshot>,
    mpsc::UnboundedReceiver<Cmd>,
) {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<Cmd>();
    let (status_tx, _status_rx) = watch::channel(ClientStatus::default());
    let inner = Arc::new(ClientInner {
        url: "ws://h".into(),
        db: "d".into(),
        config: Config::default(),
        tuning: Tuning::default(),
        get_token: Box::new(|| Box::pin(async { None })),
        cmd_tx,
        status_tx,
        subs: Mutex::new(SubMaps::default()),
        presence: Mutex::new(PresenceMaps::default()),
        feeds: Mutex::new(FeedMaps::default()),
        generation: Arc::new(AtomicU64::new(0)),
        closed: Arc::new(AtomicBool::new(false)),
        sub_counter: AtomicU64::new(1),
        feed_counter: AtomicU64::new(1),
        mut_counter: AtomicU64::new(1),
        sched_counter: AtomicU64::new(1),
        wf_counter: AtomicU64::new(1),
    });
    let (tx, rx) = watch::channel(PresenceSnapshot::Pending);
    let state = Arc::new(PresenceRoomState {
        room: room.to_string(),
        state: Mutex::new(None),
        expires_at: Mutex::new(None),
        last_seq: Mutex::new(None),
        tx,
        confirmed: AtomicBool::new(false),
        refused: AtomicBool::new(false),
        updates: AtomicU64::new(0),
        update_error: Default::default(),
    });
    inner
        .presence
        .lock()
        .unwrap()
        .by_room
        .insert(room.to_string(), state);
    (inner, rx, cmd_rx)
}

fn presence_delta(
    room: &str,
    seq: u64,
    joined: Vec<crate::wire::PresenceMember>,
    left: Vec<String>,
    state_changed: Vec<crate::wire::PresenceMember>,
) -> ServerMessage {
    ServerMessage::PresenceDelta {
        room: room.to_string(),
        seq,
        joined,
        left,
        state_changed,
    }
}

fn presence_member(cid: &str) -> crate::wire::PresenceMember {
    crate::wire::PresenceMember {
        connection_id: cid.to_string(),
        user: crate::wire::AuthedUser {
            kind: crate::wire::UserKind::User,
            email: None,
            name: None,
            github_login: None,
            github_id: None,
            user_id: None,
            session_id: None,
        },
        state: json!({}),
    }
}

#[test]
fn presence_snapshot_routes_to_room() {
    let (inner, rx) = rig_with_presence("doc:1");
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::PresenceSnapshot {
            room: "doc:1".into(),
            members: vec![presence_member("c1"), presence_member("c2")],
        },
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Members(m) => {
            assert_eq!(m.len(), 2);
            assert_eq!(m[0].connection_id, "c1");
            assert_eq!(m[1].connection_id, "c2");
        }
        other => panic!("expected Members, got {other:?}"),
    }
}

#[test]
fn presence_snapshot_ignored_for_unknown_room() {
    let (inner, rx) = rig_with_presence("doc:1");
    let mut queues = PendingQueues::default();
    // A snapshot for a room we haven't joined should not affect our receiver.
    apply_server_message(
        &inner,
        ServerMessage::PresenceSnapshot {
            room: "doc:other".into(),
            members: vec![presence_member("c9")],
        },
        &mut queues,
    );
    assert!(matches!(rx.borrow().clone(), PresenceSnapshot::Pending));
}

#[test]
fn presence_err_routes_error_to_room() {
    let (inner, rx) = rig_with_presence("doc:1");
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::PresenceErr {
            room: "doc:1".into(),
            error: RtDbError::new(ErrorCode::Forbidden, "presence not enabled"),
        },
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Error(e) => {
            assert_eq!(e.code, ErrorCode::Forbidden);
        }
        other => panic!("expected Error, got {other:?}"),
    }
}

#[test]
fn presence_delta_folds_into_the_member_list() {
    let (inner, rx) = rig_with_presence("doc:1");
    let mut queues = PendingQueues::default();
    // Baseline snapshot (any seq may follow it — snapshots carry none).
    apply_server_message(
        &inner,
        ServerMessage::PresenceSnapshot {
            room: "doc:1".into(),
            members: vec![presence_member("c1"), presence_member("c2")],
        },
        &mut queues,
    );
    // c1's state changes, c2 leaves, c3 joins — one contiguous delta.
    let mut c1 = presence_member("c1");
    c1.state = json!({"cursor": 7});
    apply_server_message(
        &inner,
        presence_delta(
            "doc:1",
            4,
            vec![presence_member("c3")],
            vec!["c2".into()],
            vec![c1],
        ),
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Members(m) => {
            let ids: Vec<&str> = m.iter().map(|m| m.connection_id.as_str()).collect();
            assert_eq!(ids, vec!["c1", "c3"], "fold applied left/joined in order");
            assert_eq!(m[0].state, json!({"cursor": 7}), "stateChanged replaced");
        }
        other => panic!("expected folded Members, got {other:?}"),
    }
    // A following contiguous delta applies on the new cursor.
    apply_server_message(
        &inner,
        presence_delta("doc:1", 5, vec![presence_member("c4")], vec![], vec![]),
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Members(m) => assert_eq!(m.len(), 3),
        other => panic!("expected Members, got {other:?}"),
    }
}

#[test]
fn presence_delta_gap_discards_baseline_and_requests_resync() {
    let (inner, rx, mut cmd_rx) = rig_with_presence_and_cmds("doc:1");
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::PresenceSnapshot {
            room: "doc:1".into(),
            members: vec![presence_member("c1")],
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        presence_delta("doc:1", 2, vec![presence_member("c2")], vec![], vec![]),
        &mut queues,
    );
    // seq jumps 2 → 9: a delta was missed. The stale delta must NOT be
    // applied, and the client must queue a resync (re-join).
    apply_server_message(
        &inner,
        presence_delta("doc:1", 9, vec![presence_member("c9")], vec![], vec![]),
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Members(m) => {
            let ids: Vec<&str> = m.iter().map(|m| m.connection_id.as_str()).collect();
            assert_eq!(
                ids,
                vec!["c1", "c2"],
                "stale-baseline delta must not be applied"
            );
        }
        other => panic!("expected untouched Members, got {other:?}"),
    }
    match cmd_rx.try_recv().expect("resync cmd queued") {
        Cmd::PresenceResync { room } => assert_eq!(room, "doc:1"),
        _ => panic!("expected PresenceResync"),
    }
    // The re-join forces a fresh snapshot; the cursor restarts blank so
    // the next delta (any seq) applies on the recovered baseline.
    apply_server_message(
        &inner,
        ServerMessage::PresenceSnapshot {
            room: "doc:1".into(),
            members: vec![presence_member("c1"), presence_member("c2")],
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        presence_delta("doc:1", 12, vec![], vec!["c2".into()], vec![]),
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Members(m) => {
            let ids: Vec<&str> = m.iter().map(|m| m.connection_id.as_str()).collect();
            assert_eq!(ids, vec!["c1"], "post-resync delta applied");
        }
        other => panic!("expected recovered Members, got {other:?}"),
    }
}

#[test]
fn presence_delta_stale_duplicate_is_ignored() {
    let (inner, rx, mut cmd_rx) = rig_with_presence_and_cmds("doc:1");
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::PresenceSnapshot {
            room: "doc:1".into(),
            members: vec![presence_member("c1")],
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        presence_delta("doc:1", 3, vec![presence_member("c2")], vec![], vec![]),
        &mut queues,
    );
    // A redelivered seq 3 (and an older 2) must change nothing.
    apply_server_message(
        &inner,
        presence_delta("doc:1", 3, vec![presence_member("c2")], vec![], vec![]),
        &mut queues,
    );
    apply_server_message(
        &inner,
        presence_delta("doc:1", 2, vec![presence_member("c0")], vec![], vec![]),
        &mut queues,
    );
    match rx.borrow().clone() {
        PresenceSnapshot::Members(m) => {
            let ids: Vec<&str> = m.iter().map(|m| m.connection_id.as_str()).collect();
            assert_eq!(ids, vec!["c1", "c2"], "duplicates never re-applied");
        }
        other => panic!("expected Members, got {other:?}"),
    }
    assert!(
        cmd_rx.try_recv().is_err(),
        "no resync should be queued for stale deltas"
    );
}

#[test]
fn presence_delta_without_a_baseline_is_ignored() {
    let (inner, rx) = rig_with_presence("doc:1");
    let mut queues = PendingQueues::default();
    // Pending room: nothing to diff against — no apply, no resync, no panic.
    apply_server_message(
        &inner,
        presence_delta("doc:1", 1, vec![presence_member("c1")], vec![], vec![]),
        &mut queues,
    );
    assert!(matches!(rx.borrow().clone(), PresenceSnapshot::Pending));
    // Unknown room: same — silently dropped.
    apply_server_message(
        &inner,
        presence_delta("doc:other", 1, vec![presence_member("c1")], vec![], vec![]),
        &mut queues,
    );
    assert!(matches!(rx.borrow().clone(), PresenceSnapshot::Pending));
}

// ── optimistic-update wiring ───────────────────────────────────────────
//
// With `optimistic_updates` off (the default) every preceding test is
// unchanged. The three tests below exercise the apply/reconcile/rollback
// hooks that light up only with the flag on.

/// Apply hook: an insert transaction overlays the projected insert on the
/// receiver immediately and records the reverse-index entry.
#[test]
fn apply_optimistic_pushes_overlay_when_enabled() {
    let (inner, rx) = rig_with_sub_and_config(Config {
        optimistic_updates: true,
        ..Config::default()
    });
    // Seed the projection base (normally set by the first QueryUpdate).
    {
        let maps = inner.subs.lock().unwrap();
        let sub = only_sub(&maps);
        let mut opt = sub.optimistic.lock().unwrap();
        opt.server_last = Some(json!([{"_id":"a","_creationTime":1,"_version":1,"n":1}]));
    }
    let txn = crate::mutation::Mutation::new()
        .insert("items", json!({ "n": 2 }))
        .build();
    apply_optimistic(&inner, "mut-7", &txn);

    match rx.borrow().clone() {
        Snapshot::Value(v) => {
            let arr = v.as_array().expect("overlaid is array");
            assert_eq!(arr.len(), 2);
            assert_eq!(arr[1]["n"], 2);
            assert!(
                arr[1]["_id"]
                    .as_str()
                    .unwrap()
                    .starts_with("__optimistic__")
            );
        }
        other => panic!("expected overlaid Value, got {other:?}"),
    }
    let maps = inner.subs.lock().unwrap();
    let qids = maps
        .overlays
        .get("mut-7")
        .expect("overlay reverse-index entry recorded");
    assert_eq!(qids.len(), 1);
    let sub = only_sub(&maps);
    let opt = sub.optimistic.lock().unwrap();
    assert!(opt.active, "overlay marked active");
}

/// A second overlay adds to the first, and one `MutateErr` or `QueryUpdate`
/// drops both.
#[tokio::test]
async fn a_second_overlay_adds_to_the_first() {
    for by_error in [true, false] {
        let (inner, rx) = rig_with_sub_and_config(Config {
            optimistic_updates: true,
            ..Config::default()
        });
        let server = json!([{"_id":"a","n":1}]);
        let mut queues = PendingQueues::default();
        let update = || ServerMessage::QueryUpdate {
            query_id: "sub-1".into(),
            result: server.clone(),
        };
        apply_server_message(&inner, update(), &mut queues);
        for (mut_id, n) in [("mut-1", 2), ("mut-2", 3)] {
            let txn = crate::mutation::Mutation::new()
                .insert("items", json!({ "n": n }))
                .build();
            apply_optimistic(&inner, mut_id, &txn);
        }
        let shown = |snapshot: Snapshot| match snapshot {
            Snapshot::Value(v) => v
                .as_array()
                .expect("array")
                .iter()
                .map(|d| d["n"].as_i64())
                .collect::<Vec<_>>(),
            other => panic!("expected Value, got {other:?}"),
        };
        assert_eq!(shown(rx.borrow().clone()), [Some(1), Some(2), Some(3)]);

        let end = if by_error {
            ServerMessage::MutateErr {
                mut_id: "mut-1".into(),
                error: RtDbError::new(ErrorCode::Internal, "boom"),
            }
        } else {
            update()
        };
        apply_server_message(&inner, end, &mut queues);
        assert_eq!(shown(rx.borrow().clone()), [Some(1)], "by_error={by_error}");
    }
}

/// Reconcile hook: a `QueryUpdate` clears an active overlay, pushes the
/// authoritative value, and records it as the new projection base.
#[test]
fn query_update_reconcile_clears_active_and_records_base() {
    let (inner, rx) = rig_with_sub();
    // Seed an active overlay with a stale base.
    {
        let maps = inner.subs.lock().unwrap();
        let sub = only_sub(&maps);
        let mut opt = sub.optimistic.lock().unwrap();
        opt.active = true;
        opt.server_last = Some(json!([{"_id":"old"}]));
    }
    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::QueryUpdate {
            query_id: "sub-1".into(),
            result: json!([{"_id":"a"},{"_id":"b"}]),
        },
        &mut queues,
    );
    match rx.borrow().clone() {
        Snapshot::Value(v) => {
            assert_eq!(v.as_array().unwrap().len(), 2);
        }
        other => panic!("expected reconciled Value, got {other:?}"),
    }
    let maps = inner.subs.lock().unwrap();
    let sub = only_sub(&maps);
    let opt = sub.optimistic.lock().unwrap();
    assert!(!opt.active, "reconcile cleared active");
    assert_eq!(
        opt.server_last,
        Some(json!([{"_id":"a"},{"_id":"b"}])),
        "server_last updated to authoritative base"
    );
}

/// Rollback hook: a `MutateErr` reverts every overlay indexed under its
/// `mut_id` back to `server_last` and drops the reverse-index entry.
#[tokio::test]
async fn mutate_err_rolls_back_overlay() {
    let (inner, rx) = rig_with_sub();
    let base = json!([{"_id":"a","_creationTime":1,"_version":1,"n":1}]);
    // Seed: an overlay is active, server_last holds the pre-overlay base,
    // and the overlay is reverse-indexed under mut-1.
    {
        let mut maps = inner.subs.lock().unwrap();
        let sub = only_sub(&maps);
        {
            let mut opt = sub.optimistic.lock().unwrap();
            opt.active = true;
            opt.server_last = Some(base.clone());
        }
        // Simulate the in-flight overlaid value the receiver currently sees.
        let _ = sub
            .tx
            .send(Snapshot::Value(Box::new(json!([{"_id":"a","n":2}]))));
        let mut set = HashSet::new();
        set.insert("sub-1".to_string());
        maps.overlays.insert("mut-1".into(), set);
    }
    match rx.borrow().clone() {
        Snapshot::Value(v) => assert_eq!(v[0]["n"], 2, "receiver shows overlaid value"),
        other => panic!("expected overlaid Value pre-rollback, got {other:?}"),
    }

    let mut queues = PendingQueues::default();
    apply_server_message(
        &inner,
        ServerMessage::MutateErr {
            mut_id: "mut-1".into(),
            error: RtDbError::new(ErrorCode::Internal, "boom"),
        },
        &mut queues,
    );

    match rx.borrow().clone() {
        Snapshot::Value(v) => assert_eq!(*v, base, "receiver reverted to base"),
        other => panic!("expected reverted base, got {other:?}"),
    }
    let maps = inner.subs.lock().unwrap();
    assert!(maps.overlays.is_empty(), "reverse-index entry dropped");
    let sub = only_sub(&maps);
    let opt = sub.optimistic.lock().unwrap();
    assert!(!opt.active, "overlay inactive after rollback");
    assert_eq!(
        opt.server_last,
        Some(base),
        "server_last preserved for next projection"
    );
}

/// Sends `MutateOk` for `mut_id`, whose overlay covers `sub-1`.
fn ack_overlaid_mutation(inner: &Arc<ClientInner>, mut_id: &str) {
    let mut queues = PendingQueues::default();
    let (reply_tx, _reply_rx) = oneshot::channel();
    queues.mutate.insert(mut_id.into(), reply_tx);
    apply_server_message(
        inner,
        ServerMessage::MutateOk {
            mut_id: mut_id.into(),
            results: vec![json!({"id":"a"})],
        },
        &mut queues,
    );
}

/// Overlays `sub-1` with `overlaid` over `base` on behalf of `mut_id`.
fn seed_overlay(inner: &Arc<ClientInner>, mut_id: &str, base: Value, overlaid: Value) {
    let mut maps = inner.subs.lock().unwrap();
    let sub = only_sub(&maps);
    {
        let mut opt = sub.optimistic.lock().unwrap();
        opt.active = true;
        opt.server_last = Some(base);
    }
    let _ = sub.tx.send(Snapshot::Value(Box::new(overlaid)));
    maps.overlays
        .entry(mut_id.into())
        .or_default()
        .insert("sub-1".to_string());
}

/// A server replies after its push, so an overlay still active at `MutateOk`
/// will not be reconciled by that write.
#[tokio::test]
async fn mutate_ok_without_query_update_restores_server_value() {
    let (inner, rx) = rig_with_sub();
    let base = json!([{"_id":"a","n":1}]);
    seed_overlay(&inner, "mut-1", base.clone(), json!([{"_id":"a","n":2}]));

    ack_overlaid_mutation(&inner, "mut-1");

    match rx.borrow().clone() {
        Snapshot::Value(v) => assert_eq!(*v, base),
        other => panic!("expected the server value, got {other:?}"),
    }
    assert!(inner.subs.lock().unwrap().overlays.is_empty());
}

#[tokio::test]
async fn reconciled_mutate_ok_keeps_a_later_overlay() {
    let (inner, mut rx) = rig_with_sub();
    let pushed = json!([{"_id":"a","n":2}]);
    let later = json!([{"_id":"a","n":3}]);
    seed_overlay(&inner, "mut-1", json!([{"_id":"a","n":1}]), pushed.clone());
    apply_server_message(
        &inner,
        ServerMessage::QueryUpdate {
            query_id: "sub-1".into(),
            result: pushed.clone(),
        },
        &mut PendingQueues::default(),
    );
    seed_overlay(&inner, "mut-2", pushed.clone(), later.clone());
    rx.borrow_and_update();

    ack_overlaid_mutation(&inner, "mut-1");

    assert!(!rx.has_changed().unwrap(), "no extra value");
    match rx.borrow().clone() {
        Snapshot::Value(v) => assert_eq!(*v, later),
        other => panic!("expected the later overlay, got {other:?}"),
    }

    ack_overlaid_mutation(&inner, "mut-2");

    match rx.borrow().clone() {
        Snapshot::Value(v) => assert_eq!(*v, pushed, "no push covered mut-2"),
        other => panic!("expected the pushed value, got {other:?}"),
    }
}

// Mirror of `mutate_ok_and_err_resolve_pending` for the schedule track:
// `scheduleOk`/`scheduleErr` resolve the pending reply; a `scheduleAck`
// with `ok:false` surfaces the server's error envelope, while a BARE
// `ok:false` (no envelope) is the no-op signal — resolves Ack(false).
#[tokio::test]
async fn schedule_replies_resolve_pending() {
    let (inner, _) = rig_with_sub();
    let mut queues = PendingQueues::default();
    let (tx_ok, rx_ok) = oneshot::channel();
    let (tx_err, rx_err) = oneshot::channel();
    let (tx_ack_ok, rx_ack_ok) = oneshot::channel();
    let (tx_ack_err, rx_ack_err) = oneshot::channel();
    let (tx_list, rx_list) = oneshot::channel();
    let (tx_ack_noop, rx_ack_noop) = oneshot::channel();
    queues.schedule.insert("sch-1".into(), tx_ok);
    queues.schedule.insert("sch-2".into(), tx_err);
    queues.schedule.insert("sch-3".into(), tx_ack_ok);
    queues.schedule.insert("sch-4".into(), tx_ack_err);
    queues.schedule.insert("sch-5".into(), tx_list);
    queues.schedule.insert("sch-6".into(), tx_ack_noop);

    apply_server_message(
        &inner,
        ServerMessage::ScheduleOk {
            schedule_id: "sch-1".into(),
            id: "job-9".into(),
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::ScheduleErr {
            schedule_id: "sch-2".into(),
            error: RtDbError::new(ErrorCode::BadRequest, "bad cron"),
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::ScheduleAck {
            schedule_id: "sch-3".into(),
            ok: true,
            error: None,
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::ScheduleAck {
            schedule_id: "sch-4".into(),
            ok: false,
            error: Some(RtDbError::new(ErrorCode::NotFound, "missing job")),
        },
        &mut queues,
    );
    // Bare ok:false (no error envelope) = unknown/terminal job no-op:
    // resolves Ack(false), it must not reject (workflow-ack parity).
    apply_server_message(
        &inner,
        ServerMessage::ScheduleAck {
            schedule_id: "sch-6".into(),
            ok: false,
            error: None,
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::ListSchedulesOk {
            schedule_id: "sch-5".into(),
            schedules: vec![ScheduleInfo {
                id: "job-1".into(),
                kind: ScheduleKind::Cron,
                due_at: 9000,
                cron: Some("*/5 * * * *".into()),
                tz: None,
                every_ms: None,
                status: ScheduleStatus::Pending,
                last_error: None,
                created_at: 1000,
                fired_count: 0,
                external: false,
                missed_count: 0,
                last_missed_at: None,
            }],
        },
        &mut queues,
    );

    match rx_ok.await.unwrap().unwrap() {
        ScheduleOutcome::Id(id) => assert_eq!(id, "job-9"),
        other => panic!("expected Id, got {other:?}"),
    }
    let err = rx_err.await.unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(matches!(
        rx_ack_ok.await.unwrap().unwrap(),
        ScheduleOutcome::Ack(true)
    ));
    let ack_err = rx_ack_err.await.unwrap().unwrap_err();
    assert_eq!(ack_err.code, ErrorCode::NotFound);
    assert!(matches!(
        rx_ack_noop.await.unwrap().unwrap(),
        ScheduleOutcome::Ack(false)
    ));
    match rx_list.await.unwrap().unwrap() {
        ScheduleOutcome::List(list) => {
            assert_eq!(list.len(), 1);
            assert_eq!(list[0].id, "job-1");
        }
        other => panic!("expected List, got {other:?}"),
    }
    assert!(queues.schedule.is_empty());
}

// Mirror of `schedule_replies_resolve_pending` for the workflow track
// (FM-29): `startWorkflowOk`/`startWorkflowErr`/`workflowAck`/
// `listWorkflowsOk` resolve the pending reply. Note the error routing: the
// frame vocabulary has no listWorkflowsErr — a failed `listWorkflows`
// arrives as `startWorkflowErr` carrying the LIST call's correlation id
// (mirrors listSchedules → scheduleErr).
#[tokio::test]
async fn workflow_replies_resolve_pending() {
    let (inner, _) = rig_with_sub();
    let mut queues = PendingQueues::default();
    let (tx_ok, rx_ok) = oneshot::channel();
    let (tx_err, rx_err) = oneshot::channel();
    let (tx_ack_ok, rx_ack_ok) = oneshot::channel();
    let (tx_ack_err, rx_ack_err) = oneshot::channel();
    let (tx_list, rx_list) = oneshot::channel();
    let (tx_list_err, rx_list_err) = oneshot::channel();
    let (tx_ack_noop, rx_ack_noop) = oneshot::channel();
    queues.workflow.insert("wf-1".into(), tx_ok);
    queues.workflow.insert("wf-2".into(), tx_err);
    queues.workflow.insert("wf-3".into(), tx_ack_ok);
    queues.workflow.insert("wf-4".into(), tx_ack_err);
    queues.workflow.insert("wf-5".into(), tx_list);
    queues.workflow.insert("wf-6".into(), tx_list_err);
    queues.workflow.insert("wf-7".into(), tx_ack_noop);

    let info = WorkflowInfo {
        id: "wf1".into(),
        name: "drip".into(),
        status: WorkflowStatus::Pending,
        current_step: 0,
        step_count: 2,
        attempts: 0,
        sleep_until: None,
        last_error: None,
        waiting_for: None,
        waited_since: None,
        created_at: 1,
        updated_at: 2,
        started_at: None,
        finished_at: None,
    };
    apply_server_message(
        &inner,
        ServerMessage::StartWorkflowOk {
            workflow_id: "wf-1".into(),
            info: info.clone(),
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::StartWorkflowErr {
            workflow_id: "wf-2".into(),
            error: RtDbError::new(ErrorCode::BadRequest, "bad spec"),
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::WorkflowAck {
            workflow_id: "wf-3".into(),
            ok: true,
            error: None,
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::WorkflowAck {
            workflow_id: "wf-4".into(),
            ok: false,
            error: Some(RtDbError::new(ErrorCode::NotFound, "no such run")),
        },
        &mut queues,
    );
    apply_server_message(
        &inner,
        ServerMessage::ListWorkflowsOk {
            workflow_id: "wf-5".into(),
            workflows: vec![info],
        },
        &mut queues,
    );
    // The binding ruling: a failed list arrives as startWorkflowErr with
    // the list call's correlation id.
    apply_server_message(
        &inner,
        ServerMessage::StartWorkflowErr {
            workflow_id: "wf-6".into(),
            error: RtDbError::new(ErrorCode::Internal, "list failed"),
        },
        &mut queues,
    );
    // Bare ok:false (no error envelope) = unknown/terminal run no-op:
    // resolves Ack(false), it must not reject.
    apply_server_message(
        &inner,
        ServerMessage::WorkflowAck {
            workflow_id: "wf-7".into(),
            ok: false,
            error: None,
        },
        &mut queues,
    );

    match rx_ok.await.unwrap().unwrap() {
        WorkflowOutcome::Info(info) => assert_eq!(info.id, "wf1"),
        other => panic!("expected Info, got {other:?}"),
    }
    let err = rx_err.await.unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(matches!(
        rx_ack_ok.await.unwrap().unwrap(),
        WorkflowOutcome::Ack(true)
    ));
    assert!(matches!(
        rx_ack_noop.await.unwrap().unwrap(),
        WorkflowOutcome::Ack(false)
    ));
    let ack_err = rx_ack_err.await.unwrap().unwrap_err();
    assert_eq!(ack_err.code, ErrorCode::NotFound);
    match rx_list.await.unwrap().unwrap() {
        WorkflowOutcome::List(list) => {
            assert_eq!(list.len(), 1);
            assert_eq!(list[0].id, "wf1");
        }
        other => panic!("expected List, got {other:?}"),
    }
    let list_err = rx_list_err.await.unwrap().unwrap_err();
    assert_eq!(list_err.code, ErrorCode::Internal);
    assert!(queues.workflow.is_empty());
}

#[test]
fn maybe_unsubscribe_removes_at_zero() {
    let (inner, _) = rig_with_sub();
    // refcount starts at 1; one decrement → zero → removed.
    maybe_unsubscribe(&inner, "sub-1");
    let maps = inner.subs.lock().unwrap();
    assert!(maps.by_id.is_empty() && maps.by_key.is_empty());
}

#[test]
fn liveness_times_out_after_window_without_pong() {
    let mut l = Liveness::new(Duration::from_millis(10));
    assert!(!l.timed_out());
    l.last_pong = Instant::now() - Duration::from_millis(100);
    assert!(l.timed_out());
    l.note_pong();
    assert!(!l.timed_out());
}

#[test]
fn set_user_after_close_publishes_nothing() {
    let (inner, _rx) = rig_with_sub();
    inner
        .closed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    inner.status_tx.send_replace(ClientStatus {
        state: ConnectionState::Closed,
        user: None,
    });
    let (_cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let driver = Driver {
        inner: Arc::clone(&inner),
        cmd_rx,
    };
    let user = serde_json::from_value(json!({"kind":"user","email":null,"name":null})).unwrap();
    driver.set_user(Some(user));
    let status = inner.status_tx.borrow().clone();
    assert_eq!(status.state, ConnectionState::Closed);
    assert!(status.user.is_none(), "a user was published after close");
}

// ── Scripted sessions with shrunk timings ────────────────────────────────────

use super::client::{RtDbClient, Subscription};
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{WebSocketStream, accept_async};

type ServerWs = WebSocketStream<TcpStream>;

const WAIT: Duration = Duration::from_secs(60);

async fn tuned_client(config: Config, tuning: Tuning) -> (TcpListener, RtDbClient) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let client = RtDbClient::with_tuning(
        &url,
        "db",
        || async { Some("t".to_string()) },
        config,
        tuning,
    );
    (listener, client)
}

/// The next text frame, or `None` once the socket is gone.
async fn next_frame(ws: &mut ServerWs) -> Option<serde_json::Value> {
    loop {
        match timeout(WAIT, ws.next()).await.expect("no client frame")? {
            Ok(WsMessage::Text(t)) => return serde_json::from_str(t.as_str()).ok(),
            Ok(WsMessage::Close(_)) | Err(_) => return None,
            Ok(_) => {}
        }
    }
}

async fn send_json(ws: &mut ServerWs, frame: serde_json::Value) {
    ws.send(WsMessage::Text(frame.to_string().into()))
        .await
        .unwrap();
}

/// Accept the next dial and consume its auth frame.
async fn accept_dial(listener: &TcpListener) -> ServerWs {
    let (stream, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "auth");
    ws
}

async fn auth_ok(ws: &mut ServerWs) {
    let user = json!({"kind":"user","email":null,"name":null});
    send_json(ws, json!({"type":"authOk","user":user})).await;
}

#[tokio::test]
async fn a_session_dropped_right_after_auth_ok_keeps_backing_off() {
    let config = Config {
        backoff_base: Duration::from_millis(100),
        backoff_max: Duration::from_secs(10),
        ..Config::default()
    };
    let (listener, client) = tuned_client(config, Tuning::default()).await;
    let started = Instant::now();
    for _ in 0..5 {
        let mut ws = accept_dial(&listener).await;
        auth_ok(&mut ws).await;
        ws.close(None).await.unwrap();
    }
    // Growing delays sum to at least 750ms; four base delays to at most 400ms.
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(700),
        "redialed after {took:?}"
    );
    client.close();
}

#[tokio::test]
async fn a_stable_session_resets_the_backoff() {
    let config = Config {
        backoff_base: Duration::from_millis(20),
        backoff_max: Duration::from_secs(60),
        ..Config::default()
    };
    let tuning = Tuning {
        stable_uptime: Duration::from_millis(50),
        ..Tuning::default()
    };
    let (listener, client) = tuned_client(config, tuning).await;
    // Without a reset the first nine delays sum to at least 5.1s.
    timeout(Duration::from_secs(4), async {
        for _ in 0..10 {
            let mut ws = accept_dial(&listener).await;
            auth_ok(&mut ws).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            ws.close(None).await.unwrap();
        }
    })
    .await
    .expect("the delay kept growing across stable sessions");
    client.close();
}

// ── Paced replay ─────────────────────────────────────────────────────────────

fn paced(pace_max: usize, window_ms: u64) -> Tuning {
    Tuning {
        pace_max,
        pace_window: Duration::from_millis(window_ms),
        ..Tuning::default()
    }
}

#[tokio::test]
async fn a_replay_over_the_server_rate_limit_is_paced() {
    let (listener, client) = tuned_client(Config::default(), paced(150, 1500)).await;
    let mut ws = accept_dial(&listener).await;
    let _subs: Vec<_> = (0..250)
        .map(|n| client.subscribe(TableQuery::new(&format!("t{n}")).collect()))
        .collect();
    auth_ok(&mut ws).await;

    // The server's limiter, scaled: the 201st frame in a window closes 4400.
    let mut arrivals: std::collections::VecDeque<Instant> = Default::default();
    let mut tables = HashSet::new();
    while tables.len() < 250 {
        let frame = next_frame(&mut ws).await.expect("session ended");
        let now = Instant::now();
        arrivals.retain(|at| now - *at < Duration::from_secs(1));
        arrivals.push_back(now);
        assert!(arrivals.len() <= 200, "rate limit exceeded");
        tables.insert(frame["query"]["table"].to_string());
    }
    client.close();
}

#[tokio::test]
async fn calls_keep_their_order_and_pings_flow_through_a_paced_replay() {
    let config = Config {
        heartbeat: Duration::from_millis(100),
        ..Config::default()
    };
    let (listener, client) = tuned_client(config, paced(5, 300)).await;
    let mut ws = accept_dial(&listener).await;
    let _subs: Vec<_> = (0..12)
        .map(|n| client.subscribe(TableQuery::new(&format!("t{n}")).collect()))
        .collect();
    let call = |key: &'static str| {
        let c = client.clone();
        tokio::spawn(async move {
            let txn = crate::mutation::Mutation::new()
                .delete("items", "a")
                .build();
            c.mutate(&txn, Some(key)).await
        })
    };
    let _first = [call("k1"), call("k2")];
    tokio::time::sleep(Duration::from_millis(50)).await;
    auth_ok(&mut ws).await;

    let (mut seen, mut pings, mut late) = (Vec::new(), 0, None);
    let started = Instant::now();
    while seen.len() < 15 {
        let frame = next_frame(&mut ws).await.expect("session ended");
        match frame["type"].as_str().unwrap() {
            "ping" => {
                pings += 1;
                send_json(&mut ws, json!({"type":"pong"})).await;
            }
            "subscribe" => seen.push("sub".to_string()),
            _ => seen.push(frame["idempotencyKey"].as_str().unwrap().to_string()),
        }
        // A live call made while the replay is waiting for its window.
        if seen.len() == 5 && late.is_none() {
            late = Some(call("k3"));
        }
    }
    let took = started.elapsed();
    assert_eq!(seen[12..], ["k1", "k2", "k3"], "{seen:?}");
    assert!(took >= Duration::from_millis(500), "not paced: {took:?}");
    assert!(pings >= 2, "the heartbeat stopped during the replay");
    client.close();
}

#[tokio::test]
async fn close_interrupts_a_waiting_replay() {
    let (listener, client) = tuned_client(Config::default(), paced(3, 60_000)).await;
    let mut ws = accept_dial(&listener).await;
    let _subs: Vec<_> = (0..10)
        .map(|n| client.subscribe(TableQuery::new(&format!("t{n}")).collect()))
        .collect();
    auth_ok(&mut ws).await;
    // The auth frame takes one of the three slots.
    for _ in 0..2 {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "subscribe");
    }
    assert!(
        timeout(Duration::from_millis(200), ws.next())
            .await
            .is_err(),
        "sent past the limit"
    );
    client.close();
    assert!(next_frame(&mut ws).await.is_none(), "sent after close");
}

#[tokio::test]
async fn superseded_presence_updates_do_not_hold_up_a_paced_session() {
    let (listener, client) = tuned_client(Config::default(), paced(5, 300)).await;
    let mut ws = accept_dial(&listener).await;
    let _room = client.presence("lobby", None);
    let _subs: Vec<_> = (0..8)
        .map(|n| client.subscribe(TableQuery::new(&format!("t{n}")).collect()))
        .collect();
    auth_ok(&mut ws).await;
    // The first frame shows the session is up and the rest is still to go.
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "subscribe");
    for n in 0..200 {
        client.update_presence("lobby", json!(n), None);
    }

    let mut updates = 0;
    loop {
        let frame = next_frame(&mut ws).await.expect("session ended");
        if frame["type"] == "presenceState" {
            updates += 1;
            assert!(updates < 20, "every superseded update was sent");
            if frame["state"] == 199 {
                break;
            }
        }
    }
    client.close();
}

#[tokio::test]
async fn commands_that_send_nothing_use_no_replay_slot() {
    let (listener, client) = tuned_client(Config::default(), paced(30, 60_000)).await;
    let mut ws = accept_dial(&listener).await;
    // Each leaves a command behind that the replay already covers.
    let _subs: Vec<_> = (0..20)
        .map(|n| client.subscribe(TableQuery::new(&format!("t{n}")).collect()))
        .collect();
    let _last = client.subscribe(TableQuery::new("last").collect());
    let _room = client.presence("lobby", None);
    let _feed = client.watch_changes(Default::default());
    let c = client.clone();
    let _call = tokio::spawn(async move {
        let txn = crate::mutation::Mutation::new()
            .delete("items", "a")
            .build();
        c.mutate(&txn, None).await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    auth_ok(&mut ws).await;
    while next_frame(&mut ws).await.unwrap()["type"] != "mutate" {}
    client.close();
}

#[tokio::test]
async fn a_burst_right_after_the_replay_is_still_paced() {
    let (listener, client) = tuned_client(Config::default(), paced(10, 800)).await;
    let mut ws = accept_dial(&listener).await;
    let subscribe = |prefix: &'static str| -> Vec<_> {
        (0..8)
            .map(|n| client.subscribe(TableQuery::new(&format!("{prefix}{n}")).collect()))
            .collect()
    };
    let _replayed = subscribe("a");
    auth_ok(&mut ws).await;
    for _ in 0..8 {
        next_frame(&mut ws).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _burst = subscribe("b");
    // Auth and the replay took nine of the ten slots.
    next_frame(&mut ws).await.unwrap();
    assert!(
        timeout(Duration::from_millis(200), ws.next())
            .await
            .is_err(),
        "the burst went past the limit"
    );
    for _ in 0..7 {
        next_frame(&mut ws).await.unwrap();
    }
    client.close();
}

// ── Paced live frames ────────────────────────────────────────────────────────

/// Wait until the session is up and has had time to go idle, so what follows is
/// sent live rather than as part of the replay.
async fn idle_session(client: &RtDbClient, ws: &mut ServerWs) {
    auth_ok(ws).await;
    let mut status = client.status_receiver();
    timeout(
        WAIT,
        status.wait_for(|s| s.state == ConnectionState::Connected),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
}

async fn assert_silent(ws: &mut ServerWs, why: &str) {
    assert!(
        timeout(Duration::from_millis(200), ws.next())
            .await
            .is_err(),
        "{why}"
    );
}

fn subscribe_tables(client: &RtDbClient, prefix: &str, n: usize) -> Vec<Subscription> {
    (0..n)
        .map(|i| client.subscribe(TableQuery::new(&format!("{prefix}{i}")).collect()))
        .collect()
}

type Call = tokio::task::JoinHandle<Result<(), RtDbError>>;

fn spawn_mutate(client: &RtDbClient, key: &'static str) -> Call {
    let c = client.clone();
    tokio::spawn(async move {
        let txn = crate::mutation::Mutation::new()
            .delete("items", "a")
            .build();
        c.mutate(&txn, Some(key)).await.map(|_| ())
    })
}

/// Let spawned calls reach the command channel in spawn order.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(20)).await;
}

#[tokio::test]
async fn a_live_burst_on_an_idle_session_is_paced_in_call_order() {
    let (listener, client) = tuned_client(Config::default(), paced(6, 800)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;

    let _subs = subscribe_tables(&client, "a", 5); // with auth, the window is full
    let _call = spawn_mutate(&client, "k1");
    settle().await;
    let c = client.clone();
    let _list = tokio::spawn(async move { c.list_schedules().await });
    settle().await;
    let c = client.clone();
    let _flows = tokio::spawn(async move { c.list_workflows(None).await });
    settle().await;
    let _last = subscribe_tables(&client, "b", 1);

    for _ in 0..5 {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "subscribe");
    }
    assert_silent(&mut ws, "a live call went past the limit").await;
    let mut kinds = Vec::new();
    for _ in 0..4 {
        let frame = next_frame(&mut ws).await.unwrap();
        kinds.push(frame["type"].as_str().unwrap().to_string());
    }
    assert_eq!(
        kinds,
        ["mutate", "listSchedules", "listWorkflows", "subscribe"]
    );
    client.close();
}

#[tokio::test]
async fn pings_and_replies_flow_while_live_frames_wait() {
    let config = Config {
        heartbeat: Duration::from_millis(100),
        ..Config::default()
    };
    let (listener, client) = tuned_client(config, paced(4, 1500)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let subs = subscribe_tables(&client, "a", 10);

    let (mut sent, mut pings) = (0, 0);
    // Stop well inside the first window.
    let until = Instant::now() + Duration::from_millis(700);
    while Instant::now() < until {
        let frame = next_frame(&mut ws).await.expect("session ended");
        if frame["type"] == "ping" {
            pings += 1;
            send_json(&mut ws, json!({"type":"pong"})).await;
        } else {
            sent += 1;
            if sent == 1 {
                let update = json!({"type":"queryUpdate","queryId":frame["queryId"],"result":[1]});
                send_json(&mut ws, update).await;
            }
        }
    }
    assert!(sent < 4, "sent past the limit: {sent}");
    assert!(pings >= 4, "a heartbeat ping was held back: {pings}");
    assert!(matches!(subs[0].snapshot(), Snapshot::Value(v) if *v == json!([1])));
    client.close();
}

#[tokio::test]
async fn a_drop_while_live_calls_wait_rejects_only_the_sent_ones() {
    let (listener, client) = tuned_client(Config::default(), paced(3, 600)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let first = spawn_mutate(&client, "k1");
    settle().await;
    let second = spawn_mutate(&client, "k2");
    settle().await;
    let waiting = spawn_mutate(&client, "k3");
    for key in ["k1", "k2"] {
        assert_eq!(next_frame(&mut ws).await.unwrap()["idempotencyKey"], key);
    }
    assert_silent(&mut ws, "sent past the limit").await;
    ws.close(None).await.unwrap();
    for sent in [first, second] {
        assert!(timeout(WAIT, sent).await.unwrap().unwrap().is_err());
    }

    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let frame = next_frame(&mut ws).await.unwrap();
    assert_eq!(frame["idempotencyKey"], "k3");
    send_json(
        &mut ws,
        json!({"type":"mutateOk","mutId":frame["mutId"],"results":[]}),
    )
    .await;
    timeout(WAIT, waiting).await.unwrap().unwrap().unwrap();
    client.close();
}

#[tokio::test]
async fn close_rejects_the_live_calls_still_waiting() {
    let (listener, client) = tuned_client(Config::default(), paced(3, 60_000)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let _subs = subscribe_tables(&client, "a", 2);
    let waiting = spawn_mutate(&client, "k1");
    for _ in 0..2 {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "subscribe");
    }
    assert_silent(&mut ws, "sent past the limit").await;
    client.close();
    assert!(timeout(WAIT, waiting).await.unwrap().unwrap().is_err());
    assert!(next_frame(&mut ws).await.is_none(), "sent after close");
}

#[tokio::test]
async fn waiting_unsubscribe_leave_and_feed_close_are_sent() {
    let (listener, client) = tuned_client(Config::default(), paced(4, 600)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let sub = subscribe_tables(&client, "a", 1);
    let _room = client.presence("lobby", None);
    let feed = client.watch_changes(Default::default());
    for _ in 0..3 {
        next_frame(&mut ws).await.unwrap();
    }
    drop(sub);
    client.leave_presence("lobby");
    drop(feed);
    assert_silent(&mut ws, "sent past the limit").await;
    for kind in ["unsubscribe", "leavePresence", "feedUnsubscribe"] {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], kind);
    }
    client.close();
}

#[tokio::test]
async fn presence_updates_under_the_limit_are_all_sent() {
    let (listener, client) = tuned_client(Config::default(), paced(150, 60_000)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let _room = client.presence("lobby", None);
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presence");
    for n in 0..20 {
        client.update_presence("lobby", json!(n), None);
    }
    for n in 0..20 {
        assert_eq!(next_frame(&mut ws).await.unwrap()["state"], n);
    }
    client.close();
}

#[tokio::test]
async fn a_second_join_does_not_withdraw_a_waiting_update() {
    let (listener, client) = tuned_client(Config::default(), paced(3, 500)).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let _room = client.presence("lobby", None);
    let _subs = subscribe_tables(&client, "a", 1);
    client.update_presence("lobby", json!("a"), None);
    // Changes the state a reconnect would join with, and sends nothing.
    let _again = client.presence("lobby", Some(json!("b")));
    for kind in ["presence", "subscribe"] {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], kind);
    }
    let frame = next_frame(&mut ws).await.unwrap();
    assert_eq!(frame["state"], "a", "{frame}");
    client.close();
}

async fn refused_join(client: &RtDbClient, ws: &mut ServerWs) -> super::client::Presence {
    let mut room = client.presence("lobby", None);
    assert_eq!(next_frame(ws).await.unwrap()["type"], "presence");
    let error = json!({"code":"FORBIDDEN","message":"no"});
    send_json(
        ws,
        json!({"type":"presenceErr","room":"lobby","error":error}),
    )
    .await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    assert!(room.error().is_some());
    room
}

/// The join frame goes out again, and its snapshot reaches the new handle.
async fn joins_afresh(ws: &mut ServerWs, room: &mut super::client::Presence) {
    assert!(room.error().is_none(), "the refusal was inherited");
    assert_eq!(next_frame(ws).await.unwrap()["type"], "presence");
    send_json(
        ws,
        json!({"type":"presenceSnapshot","room":"lobby","members":[]}),
    )
    .await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    assert!(room.members().unwrap().is_some_and(|m| m.is_empty()));
}

#[tokio::test]
async fn a_join_after_a_refused_one_is_sent_and_outlives_the_old_handle() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let refused = refused_join(&client, &mut ws).await;
    let mut later = client.presence("lobby", None);
    joins_afresh(&mut ws, &mut later).await;
    drop(refused);
    client.update_presence("lobby", json!(1), None);
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presenceState");
    client.close();
}

#[tokio::test]
async fn leaving_after_a_refused_join_does_not_release_the_next_one() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let _refused = refused_join(&client, &mut ws).await;
    client.leave_presence("lobby");
    let mut later = client.presence("lobby", None);
    // The wire is ordered, so this leave cannot release the join behind it.
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "leavePresence");
    joins_afresh(&mut ws, &mut later).await;
    client.update_presence("lobby", json!(1), None);
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presenceState");
    client.close();
}

/// The join can succeed and a following update be refused before the first
/// snapshot, which only goes out on the server's next flush.
#[tokio::test]
async fn an_update_refused_before_the_first_snapshot_keeps_the_membership() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let mut room = client.presence("lobby", None);
    client.update_presence("lobby", json!(1), Some(u64::MAX));
    for kind in ["presence", "presenceState"] {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], kind);
    }
    let error = json!({"code":"BAD_REQUEST","message":"ttl exceeds maximum"});
    send_json(
        &mut ws,
        json!({"type":"presenceErr","room":"lobby","error":error}),
    )
    .await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    send_json(
        &mut ws,
        json!({"type":"presenceSnapshot","room":"lobby","members":[]}),
    )
    .await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    assert!(room.members().unwrap().is_some_and(|m| m.is_empty()));
    client.leave_presence("lobby");
    assert_eq!(
        next_frame(&mut ws).await.unwrap()["type"],
        "leavePresence",
        "the membership was forgotten"
    );
    client.close();
}

#[tokio::test]
async fn a_refused_room_is_not_replayed() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let _refused = refused_join(&client, &mut ws).await;
    ws.close(None).await.unwrap();
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let _sub = client.subscribe(TableQuery::new("t").collect());
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "subscribe");
    client.close();
}

/// The server cuts the room name a `presenceErr` echoes to its cap, so a
/// join refused for an oversize name is echoed under a shorter one.
#[tokio::test]
async fn a_cut_echo_refuses_the_longer_join_and_it_is_not_replayed() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let echo = "r".repeat(256);
    let oversize = "r".repeat(300);
    // The shorter room joins first, so routing by exact name would refuse it instead.
    let mut control = client.presence(&echo, None);
    let mut room = client.presence(&oversize, None);
    for _ in 0..2 {
        assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presence");
    }
    let error = json!({"code":"BAD_REQUEST","message":"invalid room name"});
    send_json(
        &mut ws,
        json!({"type":"presenceErr","room":echo,"error":error}),
    )
    .await;
    timeout(WAIT, room.changed())
        .await
        .expect("the longer join never hears its refusal")
        .unwrap();
    let refusal = room.error().expect("the room is not refused");
    assert_eq!(
        (refusal.code, refusal.message.as_str()),
        (ErrorCode::BadRequest, "invalid room name")
    );
    assert!(
        control.error().is_none(),
        "the shorter room was refused too"
    );
    // The shorter room keeps its membership: its snapshot still reaches it.
    send_json(
        &mut ws,
        json!({"type":"presenceSnapshot","room":echo,"members":[]}),
    )
    .await;
    timeout(WAIT, control.changed()).await.unwrap().unwrap();
    assert!(control.members().unwrap().is_some_and(|m| m.is_empty()));
    ws.close(None).await.unwrap();
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    // The shorter room is replayed. A refused room is not: nothing follows its
    // join before the subscribe sent now, which marks the end of the replay.
    let join = next_frame(&mut ws).await.unwrap();
    assert_eq!(
        (join["type"].as_str(), join["room"].as_str()),
        (Some("presence"), Some(echo.as_str())),
        "{join}"
    );
    let _sub = client.subscribe(TableQuery::new("t").collect());
    let mut after = Vec::new();
    loop {
        let frame = next_frame(&mut ws).await.unwrap();
        match frame["type"].as_str().unwrap() {
            "presence" => after.push(frame["room"].as_str().unwrap().to_string()),
            "subscribe" => break,
            other => panic!("unexpected {other} frame"),
        }
    }
    assert!(
        after.is_empty(),
        "replayed after the shorter room: {after:?}"
    );
    client.close();
}

async fn refuse(ws: &mut ServerWs, room: &mut super::client::Presence) {
    let error = json!({"code":"FORBIDDEN","message":"no"});
    send_json(
        ws,
        json!({"type":"presenceErr","room":"lobby","error":error}),
    )
    .await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    assert!(room.error().is_some());
}

#[tokio::test]
async fn an_earlier_handle_shares_the_join_that_follows_a_refusal() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let mut first = refused_join(&client, &mut ws).await;
    let mut second = client.presence("lobby", None);
    joins_afresh(&mut ws, &mut second).await;
    timeout(WAIT, first.changed()).await.unwrap().unwrap();
    assert!(first.error().is_none(), "the error outlived the snapshot");
    assert!(first.members().unwrap().is_some_and(|m| m.is_empty()));
    // Dropping a handle releases nothing; one leave ends the room for all.
    drop(second);
    client.update_presence("lobby", json!(1), None);
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presenceState");
    client.leave_presence("lobby");
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "leavePresence");
    assert!(timeout(WAIT, first.changed()).await.unwrap().is_err());
    client.close();
}

#[tokio::test]
async fn a_join_after_a_refusal_keeps_the_published_state_unless_given_one() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let mut first = client.presence("lobby", Some(json!("x")));
    assert_eq!(next_frame(&mut ws).await.unwrap()["state"], "x");
    refuse(&mut ws, &mut first).await;
    let _second = client.presence("lobby", None);
    assert_eq!(next_frame(&mut ws).await.unwrap()["state"], "x");
    refuse(&mut ws, &mut first).await;
    let _third = client.presence("lobby", Some(json!("y")));
    assert_eq!(next_frame(&mut ws).await.unwrap()["state"], "y");
    client.close();
}

#[tokio::test]
async fn a_transient_subscribe_err_is_retried_on_the_same_session() {
    let config = Config {
        backoff_base: Duration::from_millis(20),
        backoff_max: Duration::from_millis(100),
        heartbeat: Duration::ZERO,
        ..Config::default()
    };
    let (listener, client) = tuned_client(config, Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let first = next_frame(&mut ws).await.unwrap();
    let id = first["queryId"].clone();
    for code in ["RATE_LIMITED", "INTERNAL", "OVERLOADED"] {
        let error = json!({"code": code, "message": "x"});
        send_json(
            &mut ws,
            json!({"type": "subscribeErr", "queryId": id, "error": error}),
        )
        .await;
        assert_eq!(next_frame(&mut ws).await.unwrap(), first, "{code}");
    }
    send_json(
        &mut ws,
        json!({"type": "queryUpdate", "queryId": id, "result": []}),
    )
    .await;
    timeout(WAIT, sub.changed()).await.unwrap().unwrap();
    assert!(matches!(sub.snapshot(), Snapshot::Value(_)));
    // Any other code still ends the query.
    let error = json!({"code": "FORBIDDEN", "message": "no"});
    send_json(
        &mut ws,
        json!({"type": "subscribeErr", "queryId": id, "error": error}),
    )
    .await;
    timeout(WAIT, sub.changed()).await.unwrap().unwrap();
    assert!(matches!(sub.snapshot(), Snapshot::Error(_)));
}

#[tokio::test]
async fn unsubscribe_cancels_a_pending_subscribe_retry() {
    let config = Config {
        backoff_base: Duration::from_millis(200),
        backoff_max: Duration::from_secs(1),
        heartbeat: Duration::ZERO,
        ..Config::default()
    };
    let (listener, client) = tuned_client(config, Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let refuse = |id: &serde_json::Value| {
        let error = json!({"code": "RATE_LIMITED", "message": "x"});
        json!({"type": "subscribeErr", "queryId": id, "error": error})
    };
    let first = client.subscribe(TableQuery::new("a").collect());
    let a = next_frame(&mut ws).await.unwrap()["queryId"].clone();
    let mut other = client.subscribe(TableQuery::new("b").collect());
    let b = next_frame(&mut ws).await.unwrap()["queryId"].clone();
    send_json(&mut ws, refuse(&a)).await;
    // A value for `b` proves the client has read `a`'s refusal.
    send_json(
        &mut ws,
        json!({"type": "queryUpdate", "queryId": b, "result": []}),
    )
    .await;
    timeout(WAIT, other.changed()).await.unwrap().unwrap();
    drop(first);
    // `a`'s retry may have left before the drop, on a stalled machine.
    loop {
        let frame = next_frame(&mut ws).await.unwrap();
        assert_eq!(frame["queryId"], a, "{frame}");
        if frame["type"] == "unsubscribe" {
            break;
        }
        assert_eq!(frame["type"], "subscribe", "{frame}");
    }
    // `b`'s second retry is due well after `a`'s would have been.
    for _ in 0..2 {
        send_json(&mut ws, refuse(&b)).await;
        let next = next_frame(&mut ws).await.unwrap();
        assert_eq!((&next["type"], &next["queryId"]), (&json!("subscribe"), &b));
    }
}

#[tokio::test]
async fn a_reply_that_cannot_be_decoded_fails_its_call_and_ends_its_subscription() {
    let config = Config {
        heartbeat: Duration::ZERO,
        ..Config::default()
    };
    let (listener, client) = tuned_client(config, Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    idle_session(&client, &mut ws).await;
    let mut sub = client.subscribe(TableQuery::new("items").collect());
    let qid = next_frame(&mut ws).await.unwrap()["queryId"].clone();
    let error = json!({"code": "BRAND_NEW_CODE", "message": "why"});
    let cases = [
        (
            "k1",
            json!({"type": "mutateOk", "results": [], "newField": 1}),
            "may have been applied",
        ),
        (
            "k2",
            json!({"type": "mutateErr", "error": error}),
            "BRAND_NEW_CODE: why",
        ),
    ];
    for (key, mut reply, want) in cases {
        let call = spawn_mutate(&client, key);
        let id = next_frame(&mut ws).await.unwrap()["mutId"].clone();
        send_json(&mut ws, json!({"type": "brandNewFrame", "mutId": id})).await;
        reply["mutId"] = id;
        send_json(&mut ws, reply).await;
        let err = timeout(WAIT, call).await.unwrap().unwrap().unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(err.message.contains(want), "{}", err.message);
    }
    send_json(
        &mut ws,
        json!({"type": "subscribeErr", "queryId": qid, "error": error}),
    )
    .await;
    timeout(WAIT, sub.changed()).await.unwrap().unwrap();
    assert!(matches!(sub.snapshot(), Snapshot::Error(e) if e.message == "BRAND_NEW_CODE: why"));
}

#[tokio::test]
async fn a_refused_call_names_the_rejection_code() {
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    // (answered the auth frame with authOk, authErr code, close code, expected)
    for (authed, frame, close, want) in [
        (true, Some("FORBIDDEN"), Some(4401), ErrorCode::Forbidden),
        (
            true,
            Some("UNAUTHORIZED"),
            Some(4401),
            ErrorCode::Unauthorized,
        ),
        (true, None, Some(4401), ErrorCode::Unauthorized),
        (true, None, Some(1000), ErrorCode::Internal),
        (false, Some("FORBIDDEN"), None, ErrorCode::Forbidden),
        (false, None, Some(4401), ErrorCode::Unauthorized),
    ] {
        let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
        let mut ws = accept_dial(&listener).await;
        if authed {
            auth_ok(&mut ws).await;
        }
        let call = spawn_mutate(&client, "k");
        if authed {
            assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "mutate");
        } else {
            // Current-thread runtime: the spawned call enqueues before we resume.
            tokio::task::yield_now().await;
        }
        if let Some(code) = frame {
            let error = json!({"code":code,"message":"no"});
            send_json(&mut ws, json!({"type":"authErr","error":error})).await;
        }
        if let Some(code) = close {
            let frame = CloseFrame {
                code: u16::into(code),
                reason: "".into(),
            };
            ws.close(Some(frame)).await.unwrap();
        }
        let refused = timeout(WAIT, call).await.unwrap().unwrap().unwrap_err();
        assert_eq!(refused.code, want, "{authed} {frame:?} {close:?}");
        client.close();
    }
}

/// The `(type, state)` pairs a re-join sends, and the ttl of its state frame.
async fn rejoin_frames(ttl_ms: Option<u64>, expire: bool, gap: bool) -> Vec<Value> {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let _room = client.presence("r", Some(json!("start")));
    assert_eq!(next_frame(&mut ws).await.unwrap()["state"], "start");
    send_json(
        &mut ws,
        json!({"type":"presenceSnapshot","room":"r","members":[]}),
    )
    .await;
    client.update_presence("r", json!("typing"), ttl_ms);
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presenceState");
    if expire {
        // Longer than the ttl; a slow machine only makes it longer.
        tokio::time::sleep(Duration::from_millis(ttl_ms.unwrap_or(0) + 20)).await;
    }
    if gap {
        for seq in [1, 3] {
            let delta = json!({"type":"presenceDelta","room":"r","seq":seq,
                "joined":[],"left":[],"stateChanged":[]});
            send_json(&mut ws, delta).await;
        }
    } else {
        ws.close(None).await.unwrap();
        ws = accept_dial(&listener).await;
        auth_ok(&mut ws).await;
    }
    let mut frames = vec![next_frame(&mut ws).await.unwrap()];
    // Leaving drops a state frame that is still queued, so take it first.
    if ttl_ms.is_some() && !expire {
        frames.push(next_frame(&mut ws).await.unwrap());
    }
    // A later call marks the end of the re-join.
    client.leave_presence("r");
    loop {
        let frame = next_frame(&mut ws).await.unwrap();
        if frame["type"] == "leavePresence" {
            break;
        }
        frames.push(frame);
    }
    client.close();
    frames
}

/// The server refuses a zero ttl on every call, and one that reached the
/// cache would be replayed as a null join that drops the accepted state.
#[tokio::test]
async fn a_zero_ttl_update_is_refused_before_the_cache() {
    let (listener, client) = tuned_client(Config::default(), Tuning::default()).await;
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let mut room = client.presence("r", Some(json!("start")));
    assert_eq!(next_frame(&mut ws).await.unwrap()["state"], "start");
    send_json(
        &mut ws,
        json!({"type":"presenceSnapshot","room":"r","members":[]}),
    )
    .await;
    timeout(WAIT, room.changed()).await.unwrap().unwrap();
    client.update_presence("r", json!("typing"), Some(300_000));
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presenceState");
    client.update_presence("r", json!("stale"), Some(0));
    timeout(WAIT, room.changed())
        .await
        .expect("the room never reports the refusal")
        .unwrap();
    let refusal = room.error().expect("the room does not report the refusal");
    assert_eq!(
        (refusal.code, refusal.message.as_str()),
        (ErrorCode::BadRequest, "ttl must be positive")
    );
    // The next frame is the resync, not the refused update.
    assert_eq!(next_frame(&mut ws).await.unwrap()["type"], "presence");
    assert_eq!(next_frame(&mut ws).await.unwrap()["state"], "typing");
    // The cache is as it was: the next session re-joins with the typing state
    // and the time left of its ttl. Leaving marks the end of the re-join.
    ws.close(None).await.unwrap();
    let mut ws = accept_dial(&listener).await;
    auth_ok(&mut ws).await;
    let mut frames = Vec::new();
    for _ in 0..2 {
        frames.push(next_frame(&mut ws).await.unwrap());
    }
    client.leave_presence("r");
    loop {
        let frame = next_frame(&mut ws).await.unwrap();
        if frame["type"] == "leavePresence" {
            break;
        }
        frames.push(frame);
    }
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert_eq!(frames[0]["type"], "presence", "{frames:?}");
    assert!(frames[0]["state"].is_null(), "{frames:?}");
    assert_eq!(
        (frames[1]["type"].as_str(), frames[1]["state"].as_str()),
        (Some("presenceState"), Some("typing")),
        "{frames:?}"
    );
    let ttl = frames[1]["ttlMs"].as_u64().expect("ttlMs");
    assert!((1..=300_000).contains(&ttl), "{frames:?}");
    client.close();
}

#[tokio::test]
async fn a_rejoin_keeps_what_is_left_of_a_ttl() {
    for gap in [false, true] {
        let frames = rejoin_frames(Some(600_000), false, gap).await;
        assert_eq!(frames.len(), 2, "gap={gap}: {frames:?}");
        assert_eq!(frames[0]["type"], "presence");
        assert_eq!(frames[0]["state"], Value::Null);
        assert_eq!(frames[1]["type"], "presenceState");
        assert_eq!(frames[1]["state"], "typing");
        let left = frames[1]["ttlMs"].as_u64().unwrap();
        assert!((1..=600_000).contains(&left), "{left}");
    }
    let expired = rejoin_frames(Some(50), true, false).await;
    assert_eq!(expired.len(), 1, "{expired:?}");
    assert_eq!(expired[0]["state"], Value::Null);
    let kept = rejoin_frames(None, false, false).await;
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(kept[0]["state"], "typing");
}
