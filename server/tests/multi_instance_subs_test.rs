//! ENH-029 step 4: the five multi-instance subscription scenarios from
//! `docs/fable/ENH-029-multi-instance-test-harness.md`, all on the shared
//! `common::cluster` harness (`Cluster::two`) rather than inline replica
//! setup. Each replica binds a real HTTP/WS listener, so subscriptions ride
//! the actual `/sync` websocket and writes go through the actual HTTP edge —
//! exactly the paths a load balancer would exercise:
//!
//! 1. subscribe on B, mutate on A via HTTP — B's `queryUpdate` (ARC-001);
//! 2. subscribe on B, schedule a job on A that writes — B's push;
//! 3. a 20 KB forwarded mutate plus a spool-sized forwarded reply (ARC-002);
//! 4. `drop_replies(A)` then mutate on B — exactly one row after
//!    takeover/dedup (ARC-003's server-minted idempotency key);
//! 5. `Cluster::kill(owner)` mid-stream — B's open subscription keeps
//!    receiving after takeover.

use std::time::{Duration, Instant};

use crate::common::cluster::{Cluster, ReplicaId, WsClient, insert_item};
use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::{ClientMessage, ScheduleWhen, ServerMessage};
use rtdb_server::query::Query;
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::WriteSet;
use sqlx::PgPool;

/// Bounded wait for the first subscription snapshot. Generous relative to the
/// harness's listener startup but far below any test deadline.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(60);
/// Bounded wait for a push triggered by a remote write (owner commit →
/// write-set NOTIFY → peer invalidation → subscription re-run).
const PUSH_WAIT: Duration = Duration::from_secs(10);
/// Bounded wait covering the forward timeout (2 s) plus a takeover.
const FORWARD_WAIT: Duration = Duration::from_secs(15);
/// Deadline that only catches a hang.
const HANG_WAIT: Duration = Duration::from_secs(60);
/// Bounded wait for the ≤2 s scheduler poll to claim and fire a due job.
const SCHEDULER_WAIT: Duration = Duration::from_secs(15);

/// The items schema the harness pushes on cluster startup (mirrors
/// `multi_instance_stage4_test::items_schema(false)`).
fn items_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": { "items": {
            "fields": { "title": { "type": "string" } },
            "indexes": [{ "name": "by_title", "fields": ["title"] }]
        }}
    }))
    .expect("valid schema")
}

fn items_query() -> Query {
    serde_json::from_value(serde_json::json!({ "table": "items" })).expect("parse query")
}

fn docs_len(value: &serde_json::Value) -> usize {
    value.as_array().expect("docs array").len()
}

/// Read the next server frame matching `pred` within `within`, skipping
/// unrelated frames (acks, pongs, pushes for other queries). `None` on
/// timeout or socket close — callers assert on it with context.
async fn ws_next<F>(ws: &mut WsClient, within: Duration, mut pred: F) -> Option<ServerMessage>
where
    F: FnMut(&ServerMessage) -> bool,
{
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match ws.recv_timeout(remaining).await {
            Some(msg) if pred(&msg) => return Some(msg),
            Some(_) => continue,
            None => return None,
        }
    }
    None
}

/// The next `QueryUpdate` for `query_id`, or `None` if it never arrives.
async fn ws_query_update(
    ws: &mut WsClient,
    query_id: &str,
    within: Duration,
) -> Option<serde_json::Value> {
    match ws_next(
        ws,
        within,
        |m| matches!(m, ServerMessage::QueryUpdate { query_id: id, .. } if id == query_id),
    )
    .await
    {
        Some(ServerMessage::QueryUpdate { result, .. }) => Some(result),
        _ => None,
    }
}

/// The next `MutateOk`/`MutateErr` for `mut_id`, panicking with context if
/// neither arrives within `within`.
#[cfg(feature = "test-support")]
async fn ws_mutate_reply(ws: &mut WsClient, mut_id: &str, within: Duration) -> ServerMessage {
    ws_next(ws, within, |m| {
        matches!(
            m,
            ServerMessage::MutateOk { mut_id: id, .. } | ServerMessage::MutateErr { mut_id: id, .. }
                if id == mut_id
        )
    })
    .await
    .unwrap_or_else(|| panic!("no MutateOk/MutateErr for {mut_id} within {within:?}"))
}

async fn items_count(pool: &PgPool, db: &str) -> anyhow::Result<i64> {
    let (n,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"db_{db}\".\"t_items\""
    )))
    .fetch_one(pool)
    .await?;
    Ok(n)
}

/// Subscribe `ws` to the items table and consume the initial snapshot,
/// asserting it currently holds `expected` rows. Returns the snapshot.
async fn subscribe_and_snapshot(
    ws: &mut WsClient,
    query_id: &str,
    expected: usize,
) -> serde_json::Value {
    ws.send(&ClientMessage::Subscribe {
        query_id: query_id.to_string(),
        query: Box::new(items_query()),
    })
    .await;
    let snapshot = ws_query_update(ws, query_id, SNAPSHOT_WAIT)
        .await
        .unwrap_or_else(|| panic!("initial QueryUpdate for {query_id}"));
    assert_eq!(docs_len(&snapshot), expected, "unexpected initial snapshot");
    snapshot
}

/// (1, ARC-001) A write submitted through the OWNER's HTTP edge reaches a
/// client subscribed through the non-owner's websocket: the owner's commit
/// fans out via the write-set NOTIFY, B invalidates the subscription and
/// re-runs it, and B's client gets its `queryUpdate`.
#[tokio::test]
async fn owner_http_mutate_pushes_query_update_to_b_subscriber() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    assert_eq!(cluster.owner().await, ReplicaId::A, "A owns after push");

    // The subscription lives on B, which owns nothing.
    let mut ws_b = cluster.ws(ReplicaId::B).await;
    subscribe_and_snapshot(&mut ws_b, "q-http", 0).await;

    // The write goes through A's HTTP edge — straight to the owner, so the
    // only path that can reach B's subscriber is the cross-replica fan-out.
    let outcome = cluster
        .mutate_http(ReplicaId::A, insert_item("owner-http-write"))
        .await;
    assert!(!outcome.results.is_empty(), "HTTP mutate returned results");

    let pushed = ws_query_update(&mut ws_b, "q-http", PUSH_WAIT)
        .await
        .expect("B's subscription re-ran for the owner's HTTP write");
    assert_eq!(docs_len(&pushed), 1, "B sees the owner's insert");
    assert_eq!(
        pushed[0].get("title").and_then(|t| t.as_str()),
        Some("owner-http-write")
    );
    cluster.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn multi_instance_quiesce_requires_coordination_and_does_not_fence_locally()
-> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    let db = cluster.db.as_str();

    for replica in [ReplicaId::A, ReplicaId::B] {
        let response = crate::common::admin_post(
            cluster.replica(replica).addr,
            &format!("/admin/db/{db}/quiesce"),
            serde_json::json!({}),
        )
        .await;
        assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
        let body: serde_json::Value = response.json().await?;
        assert_eq!(body["code"], serde_json::json!("CONFLICT"));
    }

    let outcome = cluster
        .mutate_http(ReplicaId::B, insert_item("multi-instance-still-open"))
        .await;
    assert_eq!(outcome.results.len(), 1);
    assert_eq!(
        items_count(&cluster.replica(ReplicaId::B).state.pool, db).await?,
        1
    );
    cluster.shutdown().await;
    Ok(())
}

/// (2) A scheduled job submitted through A fires on the owner's scheduler,
/// and the resulting write pushes B's subscriber — the scheduled-write path
/// inherits the same cross-replica invalidation as a direct mutate.
#[tokio::test]
async fn owner_scheduled_write_pushes_b_subscriber() -> anyhow::Result<()> {
    const SCHED_ID: &str = "s-subs-1";

    let mut cluster = Cluster::two(items_schema()).await;
    let mut ws_b = cluster.ws(ReplicaId::B).await;
    subscribe_and_snapshot(&mut ws_b, "q-sched", 0).await;

    // Schedule through A's websocket: give the listener tasks time to settle
    // before the owner's scheduler claims and fires the job.
    let mut ws_a = cluster.ws(ReplicaId::A).await;
    ws_a.send(&ClientMessage::Schedule {
        schedule_id: SCHED_ID.to_string(),
        when: ScheduleWhen::AfterMs { ms: 1_000 },
        txn: insert_item("from-scheduler"),
        external: None,
    })
    .await;
    let ack = ws_next(&mut ws_a, SCHEDULER_WAIT, |m| {
        matches!(
            m,
            ServerMessage::ScheduleOk { schedule_id: s, .. }
                | ServerMessage::ScheduleErr { schedule_id: s, .. }
                if s == SCHED_ID
        )
    })
    .await
    .expect("schedule ack");
    let job_id = match ack {
        ServerMessage::ScheduleOk { id, .. } => id,
        other => panic!("schedule rejected: {other:?}"),
    };

    let pushed = match ws_query_update(&mut ws_b, "q-sched", SCHEDULER_WAIT).await {
        Some(result) => result,
        None => {
            let schedules = rtdb_server::scheduler::list(
                &cluster.replica(ReplicaId::B).state.pool,
                &cluster.db,
            )
            .await;
            let items = items_count(&cluster.replica(ReplicaId::B).state.pool, &cluster.db).await;
            let owner = cluster.owner().await;
            #[cfg(feature = "test-support")]
            let trace = rtdb_server::scheduler::test_scheduler_trace(&cluster.db);
            #[cfg(not(feature = "test-support"))]
            let trace: Vec<String> = Vec::new();
            panic!(
                "B's subscription re-ran for the scheduled write: job_id={job_id}, owner={owner:?}, schedules={schedules:?}, items={items:?}, scheduler_trace={trace:?}"
            );
        }
    };
    assert_eq!(docs_len(&pushed), 1, "B sees the scheduled insert");
    assert_eq!(
        pushed[0].get("title").and_then(|t| t.as_str()),
        Some("from-scheduler")
    );
    cluster.shutdown().await;
    Ok(())
}

/// (3, ARC-002) Both spool directions round-trip through a real cluster:
/// a 20 KB document mutated through B's HTTP edge is forwarded to owner A
/// past the 8000-byte `pg_notify` cap, and a forwarded `RunPushSchema`
/// returns an 81-table schema — a reply far past the cap — intact.
#[tokio::test]
async fn large_forwarded_mutate_and_reply_round_trip() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    let b = cluster.replica(ReplicaId::B).state.clone();
    let pool = b.pool.clone();
    let db = cluster.db.as_str().to_string();

    // Leg 1 — large forwarded MUTATE: 20 KB of title through B's HTTP edge
    // (B owns nothing, so the write is forwarded to A and spooled).
    let big_title = "x".repeat(20 * 1024);
    let txn = insert_item(&big_title);
    assert!(
        serde_json::to_string(&txn)?.len() > 8000,
        "the fixture must exceed the pg_notify cap to be a regression test"
    );
    let outcome = cluster.mutate_http(ReplicaId::B, txn).await;
    assert!(
        !outcome.results.is_empty(),
        "forwarded 20 KB mutate succeeded"
    );

    let (stored,): (String,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT doc->>'title' FROM \"db_{db}\".\"t_items\""
    )))
    .fetch_one(&pool)
    .await?;
    assert_eq!(stored.len(), big_title.len(), "the whole body forwarded");

    // Leg 2 — large forwarded REPLY: keep `items` and add 80 more tables;
    // B's push_schema forwards to A, and the owner's full-schema reply
    // (well past the cap) comes back through the reply spool. Retry while
    // the lease is contested: CONFLICT (the owner's forward listener may
    // still be connecting) or the lease OVERLOADED (the forward of a slow push
    // timed out and B could not take over). The latter leaves the outcome
    // unknown, and pushing the same schema twice gives the same result.
    let mut tables = serde_json::Map::new();
    tables.insert(
        "items".to_string(),
        serde_json::json!({
            "fields": { "title": { "type": "string" } },
            "indexes": [{ "name": "by_title", "fields": ["title"] }]
        }),
    );
    for i in 0..80 {
        tables.insert(
            format!("wide_table_number_{i}"),
            serde_json::json!({
                "fields": {
                    "alpha": { "type": "string" },
                    "bravo": { "type": "number" },
                    "charlie": { "type": "boolean" },
                    "delta": { "type": "string" }
                },
                "indexes": [
                    { "name": "by_alpha", "fields": ["alpha"] },
                    { "name": "by_bravo_delta", "fields": ["bravo", "delta"] }
                ]
            }),
        );
    }
    let big_schema: SchemaDef = serde_json::from_value(serde_json::json!({ "tables": tables }))?;
    assert!(
        serde_json::to_string(&big_schema)?.len() > 8000,
        "the fixture must exceed the pg_notify cap to be a regression test"
    );

    let deadline = Instant::now() + HANG_WAIT;
    let pushed = loop {
        match b
            .realtime
            .committers
            .push_schema(&db, big_schema.clone())
            .await
        {
            Ok(schema) => break schema,
            Err(err)
                if err.code == ErrorCode::Conflict
                    || (err.code == ErrorCode::Overloaded
                        && err.message.contains("single-writer lease")) =>
            {
                assert!(
                    Instant::now() < deadline,
                    "forwarded push kept meeting a contested lease: {err}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => return Err(err.into()),
        }
    };
    assert_eq!(
        pushed.tables.len(),
        81,
        "the owner's full schema came back through the reply spool"
    );
    cluster.shutdown().await;
    Ok(())
}

/// (4, ARC-003) With the owner swallowing forward replies, an unkeyed mutate
/// on B is committed by A but its reply never returns. Killing A while that
/// original request is still pending forces B's takeover path to replay the
/// server-minted dedup key, without a second client submission.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn dropped_replies_commit_once_and_replay_after_takeover() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    assert_eq!(cluster.owner().await, ReplicaId::A, "A owns after push");
    let pool = cluster.replica(ReplicaId::B).state.pool.clone();
    let db = cluster.db.as_str().to_string();
    let mut ws_b = cluster.ws(ReplicaId::B).await;

    cluster.drop_replies(ReplicaId::A, true).await;
    ws_b.send(&ClientMessage::Mutate {
        mut_id: "m-drop".to_string(),
        idempotency_key: None,
        txn: insert_item("dropped-reply"),
    })
    .await;

    let landed = crate::common::wait_until(PUSH_WAIT, || async {
        matches!(items_count(&pool, &db).await, Ok(1))
    })
    .await;
    assert!(
        landed,
        "owner committed the forwarded write despite the dropped reply"
    );

    // Kill A before B's original forward request reaches its timeout. The
    // request then takes over on B and replays A's server-minted dedup key.
    cluster.kill(ReplicaId::A).await;
    cluster.wait_takeover(ReplicaId::B).await;
    let reply = ws_mutate_reply(&mut ws_b, "m-drop", FORWARD_WAIT).await;
    assert!(
        matches!(reply, ServerMessage::MutateOk { .. }),
        "the in-flight mutate replay succeeded: {reply:?}"
    );

    assert_eq!(
        items_count(&pool, &db).await?,
        1,
        "reply loss + takeover + server-minted replay must net exactly one row"
    );
    cluster.shutdown().await;
    Ok(())
}

/// (5) Killing the lease owner mid-stream does not break a subscriber held
/// through the OTHER replica: pushes keep flowing across the kill, the next
/// write drives B's takeover, and B's still-open subscription receives the
/// post-takeover write. Exactly-once throughout.
#[tokio::test]
async fn owner_kill_midstream_subscription_survives_takeover() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    assert_eq!(cluster.owner().await, ReplicaId::A, "A owns after push");
    let pool = cluster.replica(ReplicaId::B).state.pool.clone();
    let db = cluster.db.as_str().to_string();

    // The subscription lives on B for the whole test — across the kill.
    let mut ws_b = cluster.ws(ReplicaId::B).await;
    subscribe_and_snapshot(&mut ws_b, "q-live", 0).await;

    // Establish the stream: two owner-side writes through A's HTTP edge,
    // each pushed to B's subscriber.
    for (i, title) in ["pre-kill-1", "pre-kill-2"].iter().enumerate() {
        cluster.mutate_http(ReplicaId::A, insert_item(title)).await;
        let pushed = ws_query_update(&mut ws_b, "q-live", PUSH_WAIT)
            .await
            .unwrap_or_else(|| panic!("push {i} before the kill"));
        assert_eq!(docs_len(&pushed), i + 1, "stream is flowing pre-kill");
    }

    // Kill the owner mid-stream: lease released, HTTP server stopped,
    // background listeners shut down — process death to Postgres.
    cluster.kill(ReplicaId::A).await;

    // The next write lands on B: no owner answers the forward, B times out,
    // takes the lease itself, and commits locally.
    ws_b.send(&ClientMessage::Mutate {
        mut_id: "m-takeover".to_string(),
        idempotency_key: None,
        txn: insert_item("post-kill"),
    })
    .await;
    let deadline = Instant::now() + FORWARD_WAIT;
    let mut reply = None;
    let mut pushed = None;
    while Instant::now() < deadline && (reply.is_none() || pushed.is_none()) {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match ws_b.recv_timeout(remaining).await {
            Some(ServerMessage::MutateOk {
                mut_id, results, ..
            }) if mut_id == "m-takeover" => {
                reply = Some(ServerMessage::MutateOk { mut_id, results });
            }
            Some(ServerMessage::QueryUpdate {
                query_id, result, ..
            }) if query_id == "q-live" => {
                pushed = Some(result);
            }
            Some(_) => {}
            None => break,
        }
    }
    let reply = reply.expect("B committed after takeover");
    assert!(
        matches!(reply, ServerMessage::MutateOk { .. }),
        "B committed after takeover: {reply:?}"
    );
    cluster.wait_takeover(ReplicaId::B).await;

    // The SAME open subscription receives the post-takeover write.
    let pushed = pushed.expect("the pre-kill subscription survives the takeover");
    assert_eq!(docs_len(&pushed), 3, "B's subscriber saw every write");
    assert_eq!(
        pushed[2].get("title").and_then(|t| t.as_str()),
        Some("post-kill")
    );

    assert_eq!(
        items_count(&pool, &db).await?,
        3,
        "two owner writes + one post-takeover write, no duplicates"
    );
    cluster.shutdown().await;
    Ok(())
}

/// Card criterion 3, multi-instance form: a quiesce fence persisted out-of-
/// band (as from a single-instance era) stays authoritative across every
/// replica. A write forwarded from the shadow carrying a pre-quiesce
/// admission epoch is rejected by the executing owner while quiesced, stays
/// rejected after release (the fence never rolls back), and a fresh-epoch
/// write from the same replica lands normally.
#[tokio::test]
async fn forwarded_stale_epoch_is_rejected_by_the_owner_across_release() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    assert_eq!(cluster.owner().await, ReplicaId::A, "A owns after push");
    let pool_b = cluster.replica(ReplicaId::B).state.pool.clone();
    let db = cluster.db.as_str().to_string();

    let stale_epoch = rtdb_server::db::admission_epoch(&pool_b).await?;
    let generation = rtdb_server::db::quiesce_database(&pool_b, &db)
        .await?
        .expect("database registered");

    async fn forward_stale(
        cluster: &Cluster,
        db: &str,
        stale_epoch: i64,
    ) -> Result<rtdb_server::txn::TxnOutcome, rtdb_server::error::RtDbError> {
        cluster
            .replica(ReplicaId::B)
            .state
            .realtime
            .committers
            .mutate_with_admission(
                db,
                None,
                insert_item("stale-forward"),
                rtdb_server::auth::PrincipalCtx::bypass(),
                Some(stale_epoch),
            )
            .await
    }

    let rejected = forward_stale(&cluster, &db, stale_epoch)
        .await
        .expect_err("stale forwarded write must be rejected while quiesced");
    assert_eq!(rejected.code, ErrorCode::ReadOnly);

    assert!(rtdb_server::db::clear_quiesce(&pool_b, &db, generation).await?);
    let still = forward_stale(&cluster, &db, stale_epoch)
        .await
        .expect_err("the fence outlives release for the stale epoch");
    assert_eq!(still.code, ErrorCode::ReadOnly);

    cluster
        .mutate_http(ReplicaId::B, insert_item("fresh-after-release"))
        .await;
    assert_eq!(
        items_count(&pool_b, &db).await?,
        1,
        "fresh-epoch write from the same replica lands after release"
    );
    cluster.shutdown().await;
    Ok(())
}

/// A write set that arrives between a shadow replica's initial query and the
/// registration must still reach the new subscriber. `earlier` gives B a shard
/// before the paused subscribe.
#[cfg(feature = "test-support")]
async fn write_inside_the_register_gap(earlier: bool) {
    let cluster = Cluster::two(items_schema()).await;
    assert_eq!(cluster.owner().await, ReplicaId::A, "A owns after push");
    let subs = cluster.replica(ReplicaId::B).state.realtime.subs.clone();
    let db = cluster.db.0.clone();
    let mut ws_first = cluster.ws(ReplicaId::B).await;
    if earlier {
        subscribe_and_snapshot(&mut ws_first, "q-first", 0).await;
    }

    // A socket reads and writes nothing while its subscribe is paused, so the
    // earlier subscription lives on its own connection.
    let mut ws_b = cluster.ws(ReplicaId::B).await;
    let (reached, release) = subs.pause_next_register();
    ws_b.send(&ClientMessage::Subscribe {
        query_id: "q-gap".to_string(),
        query: Box::new(items_query()),
    })
    .await;
    tokio::time::timeout(HANG_WAIT, reached)
        .await
        .expect("subscribe reached the pause")
        .expect("pause sender alive");

    let before = subs.invalidations(&db);
    cluster
        .mutate_http(ReplicaId::A, insert_item("in-the-gap"))
        .await;
    assert!(
        crate::common::wait_until(HANG_WAIT, || async { subs.invalidations(&db) != before }).await,
        "B never handled the write set"
    );
    if earlier {
        let pushed = ws_query_update(&mut ws_first, "q-first", HANG_WAIT)
            .await
            .expect("push for the earlier subscription");
        assert_eq!(docs_len(&pushed), 1);
    }
    release.send(()).expect("release the paused subscribe");

    let initial = ws_query_update(&mut ws_b, "q-gap", SNAPSHOT_WAIT)
        .await
        .expect("initial QueryUpdate for q-gap");
    assert_eq!(docs_len(&initial), 0);

    let pushed = ws_query_update(&mut ws_b, "q-gap", HANG_WAIT)
        .await
        .expect("the write handled during the subscribe never reached it");
    assert_eq!(docs_len(&pushed), 1);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn write_during_first_subscribe_on_a_shadow_is_pushed() {
    write_inside_the_register_gap(false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn write_during_a_later_subscribe_on_a_shadow_is_pushed() {
    write_inside_the_register_gap(true).await;
}

/// A field rename on the owner keeps a non-owner subscriber's indexed query
/// live: its read set is rebuilt under the migrated schema.
#[tokio::test]
async fn rename_of_an_indexed_field_keeps_a_shadow_subscriber_pushing() -> anyhow::Result<()> {
    let cluster = Cluster::two(items_schema()).await;
    assert_eq!(cluster.owner().await, ReplicaId::A, "A owns after push");
    cluster.mutate_http(ReplicaId::A, insert_item("same")).await;

    let mut ws_b = cluster.ws(ReplicaId::B).await;
    ws_b.send(&ClientMessage::Subscribe {
        query_id: "q".to_string(),
        query: Box::new(serde_json::from_value(serde_json::json!({
            "table": "items", "index": "by_title", "eq": ["same"]
        }))?),
    })
    .await;
    let initial = ws_query_update(&mut ws_b, "q", SNAPSHOT_WAIT)
        .await
        .expect("initial result");
    assert_eq!(docs_len(&initial), 1);

    let request = serde_json::from_value(serde_json::json!({"directives": [
        { "op": "renameField", "table": "items", "from": "title", "to": "name" }
    ]}))?;
    let owner = &cluster.replica(ReplicaId::A).state.realtime.committers;
    owner.migrate(&cluster.db, request).await?;
    let renamed = ws_query_update(&mut ws_b, "q", HANG_WAIT)
        .await
        .expect("push for the migration");
    assert_eq!(renamed[0]["name"], "same");

    let txn = serde_json::from_value(serde_json::json!({"steps": [
        { "op": "insert", "table": "items", "doc": { "name": "same" } }
    ]}))?;
    cluster.mutate_http(ReplicaId::A, txn).await;
    let pushed = ws_query_update(&mut ws_b, "q", HANG_WAIT)
        .await
        .expect("push for the insert after the rename");
    assert_eq!(docs_len(&pushed), 2);
    Ok(())
}

/// A rule pushed on the owner re-runs a live query held by the other replica,
/// under the new schema rather than the one that replica had cached.
#[tokio::test]
async fn owner_pushed_owner_field_change_reruns_b_subscription() -> anyhow::Result<()> {
    let schema = |owner: &str| -> SchemaDef {
        serde_json::from_value(serde_json::json!({ "tables": { "t": {
            "ownerField": owner,
            "fields": { "a": { "type": "string" }, "b": { "type": "string" } }
        }}}))
        .expect("schema")
    };
    let mut cluster = Cluster::two(schema("a")).await;
    let steps = ["u1", "u2"]
        .map(|b| rtdb_server::txn::Step::Insert {
            table: "t".to_string(),
            doc: serde_json::json!({ "a": "u1", "b": b })
                .as_object()
                .expect("doc")
                .clone(),
        })
        .to_vec();
    cluster
        .mutate_http(ReplicaId::A, rtdb_server::txn::Transaction { steps })
        .await;

    let addr = cluster.replica(ReplicaId::B).addr;
    let minted: serde_json::Value = crate::common::admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({ "db": cluster.db.as_str(), "name": "u1", "owner": "u1" }),
    )
    .await
    .json()
    .await?;
    let token = minted["token"].as_str().expect("token");
    let mut ws_b = WsClient::connect(addr, &cluster.db, token).await;
    ws_b.send(&ClientMessage::Subscribe {
        query_id: "q".to_string(),
        query: Box::new(serde_json::from_value(serde_json::json!({ "table": "t" }))?),
    })
    .await;
    let snapshot = ws_query_update(&mut ws_b, "q", SNAPSHOT_WAIT)
        .await
        .expect("initial result");
    assert_eq!(docs_len(&snapshot), 2);

    cluster
        .replica(ReplicaId::A)
        .state
        .realtime
        .committers
        .push_schema(&cluster.db, schema("b"))
        .await?;
    let pushed = ws_query_update(&mut ws_b, "q", HANG_WAIT)
        .await
        .expect("B re-ran the live query for the pushed rule");
    assert_eq!(docs_len(&pushed), 1, "B applies the new ownerField");
    cluster.shutdown().await;
    Ok(())
}

/// A second database on the cluster, owned by A, with the items schema.
async fn second_db(cluster: &Cluster) -> (crate::common::TestDb, String) {
    let a = cluster.replica(ReplicaId::A);
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&a.state.pool, &name)
        .await
        .expect("create second database");
    let db = crate::common::wrap_test_db(name.clone());
    crate::common::cluster::push_schema(a, &name, items_schema()).await;
    let resp = crate::common::admin_post(
        a.addr,
        "/admin/mint-token",
        serde_json::json!({ "db": name, "name": "second" }),
    )
    .await;
    let body: serde_json::Value = resp.json().await.expect("mint-token body");
    let token = body["token"].as_str().expect("token").to_string();
    (db, token)
}

/// A shadow's re-run of one database that cannot finish must not hold back the
/// live queries of another one.
#[tokio::test]
async fn a_held_fan_out_of_one_database_does_not_delay_another() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    let (other, other_token) = second_db(&cluster).await;
    let a = cluster.replica(ReplicaId::A);
    let b = cluster.replica(ReplicaId::B);
    let pool = a.state.pool.clone();
    let busy = cluster.db.0.clone();

    let mut ws_busy = cluster.ws(ReplicaId::B).await;
    subscribe_and_snapshot(&mut ws_busy, "q-busy", 0).await;
    let mut ws_other = WsClient::connect(b.addr, &other, &other_token).await;
    subscribe_and_snapshot(&mut ws_other, "q-other", 0).await;

    let table = format!("\"db_{busy}\".\"t_items\"");
    let mut held = pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(&mut *held)
    .await?;
    let write_set = WriteSet {
        tables: ["items".to_string()].into(),
        ..WriteSet::default()
    };
    rtdb_server::notify::publish_write_set(&pool, "a-third-replica", &busy, &write_set).await;
    assert!(
        crate::common::wait_until(HANG_WAIT, || async {
            let (waiting,): (i64,) = sqlx::query_as(
                "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = $1::regclass",
            )
            .bind(&table)
            .fetch_one(&pool)
            .await
            .expect("read pg_locks");
            waiting > 0
        })
        .await,
        "B's re-run never reached the held table"
    );

    a.state
        .realtime
        .committers
        .mutate_with_admission(
            &other,
            None,
            insert_item("elsewhere"),
            rtdb_server::auth::PrincipalCtx::bypass(),
            None,
        )
        .await?;
    let pushed = ws_query_update(&mut ws_other, "q-other", HANG_WAIT)
        .await
        .expect("push for the other database while one re-run is held");
    assert_eq!(docs_len(&pushed), 1);

    held.rollback().await?;
    cluster.shutdown().await;
    Ok(())
}

/// Subscribing a query id again with another query: a pass that runs while the
/// new one registers must not push the old query's result after the new one.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn resubscribing_a_query_id_on_a_shadow_never_ends_on_the_old_query() {
    let only_b: Query = serde_json::from_value(serde_json::json!({
        "table": "items",
        "index": "by_title",
        "eq": ["only-b"]
    }))
    .expect("parse query");
    let cluster = Cluster::two(items_schema()).await;
    let subs = cluster.replica(ReplicaId::B).state.realtime.subs.clone();

    // Its push marks the end of the pass: a paused socket writes nothing.
    let mut witness = cluster.ws(ReplicaId::B).await;
    subscribe_and_snapshot(&mut witness, "witness", 0).await;
    let mut ws = cluster.ws(ReplicaId::B).await;
    subscribe_and_snapshot(&mut ws, "k", 0).await;

    let (reached, release) = subs.pause_next_register();
    ws.send(&ClientMessage::Subscribe {
        query_id: "k".to_string(),
        query: Box::new(only_b),
    })
    .await;
    tokio::time::timeout(HANG_WAIT, reached)
        .await
        .expect("subscribe reached the pause")
        .expect("pause sender alive");
    cluster
        .mutate_http(ReplicaId::A, insert_item("in-the-gap"))
        .await;
    ws_query_update(&mut witness, "witness", HANG_WAIT)
        .await
        .expect("B handled the write");
    release.send(()).expect("release the paused subscribe");

    let first = ws_query_update(&mut ws, "k", HANG_WAIT)
        .await
        .expect("first result of the new query");
    assert_eq!(docs_len(&first), 0);
    cluster
        .mutate_http(ReplicaId::A, insert_item("only-b"))
        .await;
    let result = ws_query_update(&mut ws, "k", HANG_WAIT)
        .await
        .expect("push of the new query");
    let titles: Vec<&str> = result
        .as_array()
        .expect("docs array")
        .iter()
        .filter_map(|doc| doc["title"].as_str())
        .collect();
    assert_eq!(titles, ["only-b"], "a result of the old query followed");
}
