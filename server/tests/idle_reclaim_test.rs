//! Idle-database reclamation (ARC-102 step 4).
//!
//! A database whose committer was spawned is retired by `reclaim_idle_once`
//! once it has had no client activity for `RTDB_DB_IDLE_RECLAIM_SECS` AND has no
//! live subscriptions AND no pending or running job or workflow run AND no
//! expired row of a `ttl` table. These cover the gates plus the respawn
//! contract:
//!
//! 1. a genuinely-idle db is reclaimed (its committer exits) and the next
//!    request respawns a fresh committer cleanly;
//! 2. a db with a live subscription is NOT reclaimed (the audit's load-bearing
//!    guard — a db with listeners is never idle);
//! 3. a db with a pending (future-due) scheduled job is NOT reclaimed (the cron
//!    / one-shot still needs to fire).
//!
//! The sweep is driven directly via `Committers::reclaim_idle_once` for
//! determinism; the background sweep loop spawned by `test_state_with_idle_reclaim`
//! is also running but is a no-op for the protected cases and reaches the same
//! outcome for the idle case, so the assertions are robust either way.

use std::time::{Duration, Instant};

use crate::common::{
    connect_and_bootstrap_pooled, fresh_db, test_config, test_hot, test_state_with_idle_reclaim,
    wait_until, wrap_test_db,
};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db::now_ms;
use rtdb_server::query::Query;
use rtdb_server::scheduler;
use rtdb_server::subs::next_conn_id;
use rtdb_server::txn::{Step, Transaction};

/// `RTDB_DB_IDLE_RECLAIM_SECS` for these tests: 1s so a db goes idle inside the
/// test window. `idle()` sleeps just past this before driving `reclaim_idle_once`.
const IDLE_SECS: u64 = 1;

fn insert_work_item() -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: "workItems".to_string(),
            doc: serde_json::json!({
                "projectId": "0123456789abcdef0123456789abcdef",
                "title": "item",
                "status": "backlog",
                "order": 1.0,
                "completedAt": null,
            })
            .as_object()
            .expect("json object")
            .clone(),
        }],
    }
}

fn count_work_items() -> Query {
    serde_json::from_value(serde_json::json!({
        "table": "workItems",
        "index": "by_status",
        "eq": ["backlog"],
        "count": true
    }))
    .expect("parse query")
}

/// Sleeps just past the reclaim threshold so a db last touched before this is
/// stale from the sweep's point of view.
async fn idle() {
    tokio::time::sleep(Duration::from_secs(IDLE_SECS) + Duration::from_millis(500)).await;
}

/// Polls until `db`'s committer is no longer spawned (the draining task has
/// exited and the supervisor cleared its entry). The drain is fast for a
/// genuinely-idle db (no queued work), so this resolves well inside `timeout`.
async fn await_not_spawned(state: &rtdb_server::AppState, db: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if !state.realtime.committers.is_spawned(db).await {
            return;
        }
        if Instant::now() >= deadline {
            panic!("db {db} still spawned after {:?}", timeout);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A genuinely-idle db (no subs, no pending jobs) is reclaimed, and the next
/// request respawns its committer cleanly — reclamation loses nothing.
#[tokio::test]
async fn idle_db_is_reclaimed_and_respawns() -> anyhow::Result<()> {
    let state = test_state_with_idle_reclaim(IDLE_SECS).await;
    let db = fresh_db(&state).await;

    // A mutate spawns the committer (+ the four pollers).
    state
        .realtime
        .committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    assert!(
        state.realtime.committers.is_spawned(&db).await,
        "db is spawned after a mutate"
    );

    idle().await;
    // Drive one sweep pass directly. The background loop may also have run;
    // either way the outcome is the same, so assert the outcome, not the count.
    let _ = state.realtime.committers.reclaim_idle_once().await;
    await_not_spawned(&state, &db, Duration::from_secs(2)).await;

    // The next request respawns the committer — channel_for waits out the drain
    // (if still in progress) then spawns a fresh task, so the single-writer
    // invariant holds and the write succeeds.
    state
        .realtime
        .committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    assert!(
        state.realtime.committers.is_spawned(&db).await,
        "db respawns on the next request"
    );

    Ok(())
}

/// A db with a live subscription is NOT reclaimed regardless of idle time — the
/// audit's load-bearing guard (a db with listeners is never idle).
#[tokio::test]
async fn live_subscription_protects_db() -> anyhow::Result<()> {
    let state = test_state_with_idle_reclaim(IDLE_SECS).await;
    let db = fresh_db(&state).await;

    state
        .realtime
        .committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    // Register a live subscription. The receiver is held for the test's scope so
    // the sub stays registered (count_for_db > 0).
    let (tx, _rx) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q".to_string(),
            count_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;

    idle().await;
    let reclaimed = state.realtime.committers.reclaim_idle_once().await;
    assert_eq!(
        reclaimed, 0,
        "a db with a live subscription must not be reclaimed"
    );
    assert!(
        state.realtime.committers.is_spawned(&db).await,
        "sub-protected db stays spawned"
    );

    Ok(())
}

/// A db with a pending (future-due) scheduled job is NOT reclaimed — the cron /
/// one-shot still needs to fire, and reclaiming would stall it until the next
/// client request.
#[tokio::test]
async fn pending_scheduled_job_protects_db() -> anyhow::Result<()> {
    let state = test_state_with_idle_reclaim(IDLE_SECS).await;
    let db = fresh_db(&state).await;

    state
        .realtime
        .committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    // Ensure the scheduled_txns side table exists (the scheduler task ensures it
    // too, but do it explicitly to avoid a startup race), then insert a
    // future-due one-shot so next_due reports pending work.
    scheduler::ensure_table(&state.pool, &db).await?;
    scheduler::insert(
        &state.pool,
        &db,
        "oneshot",
        now_ms() + 3_600_000,
        &insert_work_item(),
        None,
        None,
        None,
        false,
        None,
        None,
    )
    .await?;

    idle().await;
    let reclaimed = state.realtime.committers.reclaim_idle_once().await;
    assert_eq!(
        reclaimed, 0,
        "a db with a pending scheduled job must not be reclaimed"
    );
    assert!(
        state.realtime.committers.is_spawned(&db).await,
        "job-protected db stays spawned"
    );

    Ok(())
}

/// A caller whose committer sender outlived its task (the task exited after
/// the sender was taken, the multi-instance lease-loss window) no longer sees
/// `Internal: committer task is no longer running`: the send meets the closed
/// receiver, the entry is evicted, and the write lands through the respawned
/// committer.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn a_write_through_a_stale_sender_lands_via_the_respawned_committer() -> anyhow::Result<()> {
    let state = test_state_with_idle_reclaim(0).await;
    let db = fresh_db(&state).await;

    state
        .realtime
        .committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;

    state
        .realtime
        .committers
        .mutate_through_stale_sender(&db, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    assert!(
        state.realtime.committers.is_spawned(&db).await,
        "the resubmit respawned the committer"
    );

    state
        .realtime
        .committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    let schema = rtdb_server::ddl::pg_schema(db.as_str());
    let table = rtdb_server::ddl::pg_table("workItems");
    let landed: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{schema}\".\"{table}\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(landed, 3, "all three writes landed exactly once");
    Ok(())
}

/// A reclaim that meets a full committer queue cannot deliver `Shutdown`, so it
/// must leave the entry live instead of draining forever.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn a_full_queue_does_not_leave_an_idle_db_draining() -> anyhow::Result<()> {
    // A roomy pool: the blocker, the blocked turn and the sweep's own reads
    // each need a connection, or the sweep skips the db for the wrong reason.
    let mut config = test_config();
    config.db_idle_reclaim_secs = IDLE_SECS;
    let pool = connect_and_bootstrap_pooled(&config.database_url, 8).await?;
    let state = rtdb_server::AppState::new(pool, config, test_hot());
    let db = fresh_db(&state).await;
    let committers = &state.realtime.committers;
    committers
        .mutate(&db, None, insert_work_item(), PrincipalCtx::bypass())
        .await?;
    scheduler::ensure_table(&state.pool, &db).await?;
    rtdb_server::workflows::ensure_table(&state.pool, &db).await?;
    // Holds the committer inside one turn so its queue can be filled.
    let mut blocker = state.pool.begin().await?;
    let table = format!(
        "\"{}\".\"{}\"",
        rtdb_server::ddl::pg_schema(&db),
        rtdb_server::ddl::pg_table("workItems")
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(&mut *blocker)
    .await?;
    let _first = committers.fill_queue(&db, insert_work_item()).await;
    // Once a turn waits on the lock nothing leaves the queue, so the top-up
    // leaves it full.
    let stuck = wait_until(Duration::from_secs(60), || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = $1::regclass",
        )
        .bind(&table)
        .fetch_one(&state.pool)
        .await
        .is_ok_and(|waiting| waiting > 0)
    })
    .await;
    assert!(stuck, "no committer turn reached the locked table");
    let _rest = committers.fill_queue(&db, insert_work_item()).await;
    idle().await;
    let reclaimed = committers.reclaim_idle_once().await;
    blocker.rollback().await?;
    assert_eq!(reclaimed, 0, "no Shutdown was delivered");
    tokio::time::timeout(
        Duration::from_secs(60),
        committers.mutate(&db, None, insert_work_item(), PrincipalCtx::bypass()),
    )
    .await??;
    Ok(())
}

/// A `running` job or workflow is work in progress: `next_due` does not report
/// it, and the database must stay spawned.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn a_running_job_or_workflow_protects_db() -> anyhow::Result<()> {
    const TABLES: [&str; 2] = ["scheduled_txns", "workflows"];
    let state = test_state_with_idle_reclaim(IDLE_SECS).await;
    for table in TABLES {
        let db = fresh_db(&state).await;
        let committers = &state.realtime.committers;
        // A subscription keeps the server's own sweep off the db during setup.
        let conn = next_conn_id();
        let (tx, _rx) = rtdb_server::ws::Outbound::channel(64);
        committers
            .subscribe(
                &db,
                conn,
                "q".to_string(),
                count_work_items(),
                tx,
                PrincipalCtx::bypass(),
            )
            .await?;
        // The scheduler's start resets `running` rows, so let it finish first.
        assert!(scheduler::wait_scheduler_ready(&db, Duration::from_secs(60)).await);
        rtdb_server::workflows::ensure_table(&state.pool, &db).await?;
        let schema = rtdb_server::ddl::pg_schema(&db);
        let insert = if table == "scheduled_txns" {
            scheduler::insert(
                &state.pool,
                &db,
                "oneshot",
                now_ms() + 3_600_000,
                &insert_work_item(),
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .await?;
            format!("UPDATE \"{schema}\".scheduled_txns SET status = 'running'")
        } else {
            let spec = serde_json::from_value(serde_json::json!({
                "name": "w",
                "steps": [{"sleepBeforeMs": 3_600_000, "txn": {"steps": []}}]
            }))?;
            rtdb_server::workflows::insert(&state.pool, &db, &spec, None).await?;
            format!("UPDATE \"{schema}\".workflows SET status = 'running'")
        };
        sqlx::query(sqlx::AssertSqlSafe(insert))
            .execute(&state.pool)
            .await?;
        state.realtime.subs.remove_conn(&db, conn).await;
        idle().await;
        // Both checks: a drain still in progress reads as spawned, and the
        // server's own sweep may have got there before this call.
        let reclaimed = committers.reclaim_idle_once().await;
        assert!(
            reclaimed == 0 && committers.is_spawned(&db).await,
            "a running row in {table} must keep the db spawned"
        );
    }
    Ok(())
}

/// Drives the sweep until `db` is no longer spawned. The server's own sweep
/// may get there first, so this looks at the outcome.
async fn await_reclaimed(state: &rtdb_server::AppState, db: &str) {
    let reclaimed = wait_until(Duration::from_secs(60), || async {
        state.realtime.committers.reclaim_idle_once().await;
        !state.realtime.committers.is_spawned(db).await
    })
    .await;
    assert!(reclaimed, "db {db} without work was not reclaimed");
}

async fn run_step(state: &rtdb_server::AppState, db: &str, step: Step) -> String {
    let outcome = state
        .realtime
        .committers
        .mutate(
            db,
            None,
            Transaction { steps: vec![step] },
            PrincipalCtx::bypass(),
        )
        .await
        .expect("mutate");
    outcome.results[0]["id"].as_str().unwrap_or("").to_string()
}

/// r4-lifecycle-01: only the spawned reaper deletes an expired row of a `ttl`
/// table, so idle reclaim leaves that database alone until the row is gone. A
/// `ttl` table without an expired row does not keep it. The sweep interval of
/// this state is the default (60s), so no reaper sweep runs here.
#[tokio::test]
async fn an_expired_ttl_row_keeps_an_idle_database_spawned() -> anyhow::Result<()> {
    let state = test_state_with_idle_reclaim(IDLE_SECS).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema: rtdb_server::schema::SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "sessions": {
                "fields": {
                    "expiresAt": { "type": "number" },
                    "userId": { "type": "string" }
                },
                "indexes": [{ "name": "by_expiresAt", "fields": ["expiresAt"] }],
                "ttl": { "field": "expiresAt" }
            }
        }
    }))
    .expect("parse schema");
    rtdb_server::ddl::push_schema(&state.pool, &db, schema).await?;
    let committers = &state.realtime.committers;
    let insert = |expires_at: i64| Step::Insert {
        table: "sessions".to_string(),
        doc: serde_json::json!({ "userId": "u1", "expiresAt": expires_at })
            .as_object()
            .expect("object")
            .clone(),
    };
    let live = now_ms() + 3_600_000;

    // A `ttl` table whose only row is live is not work.
    run_step(&state, &db, insert(live)).await;
    assert!(
        committers.is_spawned(&db).await,
        "the insert spawned the db"
    );
    idle().await;
    await_reclaimed(&state, &db).await;

    // A subscription keeps the server's own sweep off the db while the row is
    // expired and the sweep below is driven by hand.
    let id = run_step(&state, &db, insert(live)).await;
    assert!(committers.is_spawned(&db).await, "the db respawned");
    let conn = next_conn_id();
    let (tx, _rx) = rtdb_server::ws::Outbound::channel(64);
    let count: Query =
        serde_json::from_value(serde_json::json!({ "table": "sessions", "count": true }))
            .expect("parse query");
    committers
        .subscribe(
            &db,
            conn,
            "q".to_string(),
            count,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    run_step(
        &state,
        &db,
        Step::Patch {
            table: "sessions".to_string(),
            id: id.clone(),
            fields: serde_json::json!({ "expiresAt": now_ms() - 1_000_000 })
                .as_object()
                .expect("object")
                .clone(),
        },
    )
    .await;
    idle().await;
    state.realtime.subs.remove_conn(&db, conn).await;
    let reclaimed = committers.reclaim_idle_once().await;
    assert!(
        reclaimed == 0 && committers.is_spawned(&db).await,
        "a db with an expired TTL row must not be reclaimed"
    );

    // Once the row is gone the db is idle again.
    run_step(
        &state,
        &db,
        Step::Delete {
            table: "sessions".to_string(),
            id,
        },
    )
    .await;
    idle().await;
    await_reclaimed(&state, &db).await;

    Ok(())
}
