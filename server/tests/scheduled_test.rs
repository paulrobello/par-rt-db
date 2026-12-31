//! Integration tests for the `scheduled_txns` side table and its accessors
//! (Task 2 of the scheduled/cron transactions feature). The harness mirrors
//! `tests/txn_test.rs`: the shared `common` module bootstraps `rtdb_auth` and
//! hands out a pool; each test creates a uniquely-named `t<uuid>` database via
//! `db::create_database` (which now also creates the `scheduled_txns` table).
//! `ensure_table` is still called per test to exercise the idempotent
//! pre-feature migration path.

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use sqlx::PgPool;

use rtdb_server::auth::PrincipalCtx;
use rtdb_server::committer::{CommitterConfig, Committers};
use rtdb_server::db::{self, SchemaCache};
use rtdb_server::ddl;
use rtdb_server::error::ErrorCode;
use rtdb_server::metrics::Metrics;
use rtdb_server::op_feed::OpFeed;
use rtdb_server::protocol::{ScheduleKind, ScheduleStatus};
use rtdb_server::query::{Query, QueryResult, execute_query};
use rtdb_server::quota;
use rtdb_server::scheduler;
use rtdb_server::schema::SchemaDef;
use rtdb_server::subs::SubscriptionManager;
use rtdb_server::txn::{Step, Transaction};

/// Mirrors `crate::common::test_state()`'s pool setup: connect to the shared dev
/// Postgres and bootstrap `rtdb_auth`. Each test gets its own connection so
/// they don't share a `PgPool`'s lifetime.
async fn test_pool() -> PgPool {
    let state = crate::common::test_state().await;
    state.pool.clone()
}

/// Mirrors `crate::common::fresh_db()`'s naming + creation path, minus the schema
/// push (these tests never query user tables, so no schema is needed).
async fn unique_db(pool: &PgPool) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(pool, &name)
        .await
        .expect("create fresh database");
    crate::common::wrap_test_db(name)
}

fn empty_txn() -> Transaction {
    Transaction { steps: vec![] }
}

#[tokio::test]
async fn insert_list_cancel_roundtrip() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();

    let txn = empty_txn();
    let id = scheduler::insert(
        &pool, &db, "oneshot", 123, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();
    let listed = scheduler::list(&pool, &db).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
    assert_eq!(listed[0].kind, ScheduleKind::Oneshot);
    assert_eq!(listed[0].status, ScheduleStatus::Pending);
    assert_eq!(listed[0].due_at, 123);

    assert!(scheduler::cancel(&pool, &db, &id).await.unwrap());
    assert!(scheduler::list(&pool, &db).await.unwrap().is_empty());
    assert!(!scheduler::cancel(&pool, &db, &id).await.unwrap()); // already gone
}

#[tokio::test]
async fn pause_resume_cron_recomputes_due() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let id = scheduler::insert(
        &pool,
        &db,
        "cron",
        1,
        &txn,
        Some("*/5 * * * *"),
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    assert!(scheduler::set_paused(&pool, &db, &id, true).await.unwrap());
    let info = &scheduler::list(&pool, &db).await.unwrap()[0];
    assert_eq!(info.status, ScheduleStatus::Paused);
    // A paused job must not be claimed even if due_at is in the past.
    let claimed = scheduler::claim_due(&pool, &db, i64::MAX, scheduler::CLAIM_BATCH)
        .await
        .unwrap();
    assert!(claimed.is_empty());

    assert!(scheduler::set_paused(&pool, &db, &id, false).await.unwrap());
    let info = &scheduler::list(&pool, &db).await.unwrap()[0];
    assert_eq!(info.status, ScheduleStatus::Pending);
    assert!(info.due_at > 1); // recomputed forward from now
}

#[tokio::test]
async fn claim_due_and_finalize() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let one = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();
    let cron = scheduler::insert(
        &pool,
        &db,
        "cron",
        1,
        &txn,
        Some("*/5 * * * *"),
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let claimed = scheduler::claim_due(&pool, &db, i64::MAX, scheduler::CLAIM_BATCH)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);

    scheduler::cancel(&pool, &db, &one).await.unwrap();
    let next = scheduler::next_fire("*/5 * * * *", rtdb_server::db::now_ms(), None).unwrap();
    scheduler::finalize_recurring_next(&pool, &db, &cron, next, 0)
        .await
        .unwrap();

    let listed = scheduler::list(&pool, &db).await.unwrap();
    assert_eq!(listed.len(), 1); // one-shot deleted, cron remains
    assert_eq!(listed[0].id, cron);
    assert_eq!(listed[0].fired_count, 1);
    assert_eq!(listed[0].status, ScheduleStatus::Pending);
}

#[tokio::test]
async fn stale_and_equal_fence_epochs_cannot_claim_schedule() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    scheduler::insert(
        &pool,
        &db,
        "oneshot",
        1,
        &empty_txn(),
        None,
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let stale_epoch = db::admission_epoch(&pool).await.unwrap();
    let generation = db::quiesce_database(&pool, &db)
        .await
        .unwrap()
        .expect("fresh database quiesced");
    let equal_fence_epoch = db::admission_epoch(&pool).await.unwrap();

    let stale = scheduler::claim_due_with_epoch(&pool, &db, i64::MAX, 1, stale_epoch)
        .await
        .unwrap_err();
    assert_eq!(stale.code, ErrorCode::ReadOnly);
    let equal = scheduler::claim_due_with_epoch(&pool, &db, i64::MAX, 1, equal_fence_epoch)
        .await
        .unwrap_err();
    assert_eq!(equal.code, ErrorCode::ReadOnly);
    assert_eq!(
        scheduler::list(&pool, &db).await.unwrap()[0].status,
        ScheduleStatus::Pending
    );

    assert!(db::clear_quiesce(&pool, &db, generation).await.unwrap());
    let current_epoch = db::admission_epoch(&pool).await.unwrap();
    let claimed = scheduler::claim_due_with_epoch(&pool, &db, i64::MAX, 1, current_epoch)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
}

#[tokio::test]
async fn concurrent_internal_claims_never_exceed_the_batch() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    for _ in 0..5 {
        scheduler::insert(
            &pool, &db, "oneshot", 1, &txn, None, None, None, false, None, None,
        )
        .await
        .unwrap();
    }

    let now = rtdb_server::db::now_ms();
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let db_name = db.to_string();
    let mut claimers = Vec::new();
    for _ in 0..4 {
        let pool = pool.clone();
        let db = db_name.clone();
        let barrier = Arc::clone(&barrier);
        claimers.push(tokio::spawn(async move {
            barrier.wait().await;
            scheduler::claim_due(&pool, &db, now, 1).await.unwrap()
        }));
    }

    let mut claimed_ids = std::collections::HashSet::new();
    for claimer in claimers {
        let claimed = claimer.await.unwrap();
        assert_eq!(claimed.len(), 1, "each sweep is limited to one job");
        for job in claimed {
            assert!(claimed_ids.insert(job.id), "jobs must be disjoint");
        }
    }

    assert_eq!(claimed_ids.len(), 4);
    let listed = scheduler::list(&pool, &db).await.unwrap();
    assert_eq!(listed.len(), 5);
    assert_eq!(
        listed
            .iter()
            .filter(|job| job.status == ScheduleStatus::Running)
            .count(),
        4
    );
    assert_eq!(
        listed
            .iter()
            .filter(|job| job.status == ScheduleStatus::Pending)
            .count(),
        1,
        "one due job remains pending after four batch-one claims"
    );
}

#[tokio::test]
async fn reset_running_recovers_orphans() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let _id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();
    // Simulate a crash mid-fire: the committer claimed but never finalized.
    scheduler::claim_due(&pool, &db, i64::MAX, scheduler::CLAIM_BATCH)
        .await
        .unwrap();
    let n = scheduler::reset_running(&pool, &db).await.unwrap();
    assert_eq!(n, 1);
    assert_eq!(
        scheduler::list(&pool, &db).await.unwrap()[0].status,
        ScheduleStatus::Pending
    );
}

#[tokio::test]
async fn next_due_and_mark_error() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();

    // Empty table → nothing due.
    assert!(scheduler::next_due(&pool, &db).await.unwrap().is_none());

    let _a = scheduler::insert(
        &pool, &db, "oneshot", 50, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();
    let b = scheduler::insert(
        &pool, &db, "oneshot", 10, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();
    let _c = scheduler::insert(
        &pool, &db, "oneshot", 90, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();

    // Min due_at among pending rows is 10.
    assert_eq!(scheduler::next_due(&pool, &db).await.unwrap(), Some(10));

    // Marking an error removes the row from the pending pool, bumping next_due.
    // Only a claimed row takes the mark.
    let claimed = scheduler::claim_due(&pool, &db, 10, 1).await.unwrap();
    assert_eq!(claimed.len(), 1);
    scheduler::mark_error(&pool, &db, &b, "boom").await.unwrap();
    let info = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.id == b)
        .unwrap();
    assert_eq!(info.status, ScheduleStatus::Error);
    assert_eq!(info.last_error.as_deref(), Some("boom"));
    assert_eq!(scheduler::next_due(&pool, &db).await.unwrap(), Some(50));
}

#[tokio::test]
async fn pause_resume_one_shot_keeps_due_at() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let id = scheduler::insert(
        &pool, &db, "oneshot", 42, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();

    assert!(scheduler::set_paused(&pool, &db, &id, true).await.unwrap());
    assert!(scheduler::set_paused(&pool, &db, &id, false).await.unwrap());
    let info = &scheduler::list(&pool, &db).await.unwrap()[0];
    assert_eq!(info.status, ScheduleStatus::Pending);
    assert_eq!(info.due_at, 42); // unchanged by resume

    // Resuming a non-paused job is a no-op (returns false).
    assert!(!scheduler::set_paused(&pool, &db, &id, false).await.unwrap());
}

// --- Task 3: end-to-end firing tests -------------------------------------
//
// These exercise the full scheduler→committer path: the per-db scheduler timer
// claims a due row and enqueues a fire-and-forget `RunScheduled`, the committer
// runs the txn through `execute_txn` + `fan_out`, then finalizes the row. The
// committer (and thus the scheduler) are lazily spawned on the first request to
// a db, so each test warms the committer up with a no-op mutate before relying
// on the scheduler having started.

/// Pushes a one-table schema (`items` with an indexed number field `n`) so a
/// firing job has an observable effect. Mirrors `crate::common::fresh_db`'s push path.
async fn push_simple_schema(pool: &PgPool, db: &str) -> SchemaDef {
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables":{
        "items":{
            "fields":{"n":{"type":"number"}},
            "indexes":[{"name":"by_n","fields":["n"]}]}
    }}))
    .expect("parse items schema");
    let (applied, _) = ddl::push_schema(pool, db, schema)
        .await
        .expect("push items schema");
    applied
}

/// Triggers lazy spawn of `db`'s committer + scheduler tasks by submitting a
/// no-op mutate. Both spawn inside `channel_for` on first use.
async fn warm_up_committer(committers: &Committers, db: &str) {
    committers
        .mutate(
            db,
            None,
            Transaction { steps: vec![] },
            PrincipalCtx::bypass(),
        )
        .await
        .expect("warm-up mutate");
}

/// Polls `items` by `n` until a doc with that value appears or `timeout`
/// elapses. Returns true if observed. Used instead of a fixed sleep so the
/// test is not timing-sensitive: due_at is already in the past, so the
/// scheduler claims on its first wake (within MAX_SLEEP) and the committer
/// executes immediately; 5s is far above the real latency.
async fn poll_for_n(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    n: i64,
    timeout: Duration,
) -> bool {
    let query = Query {
        lookups: Vec::new(),
        table: "items".to_string(),
        get: None,
        index: Some("by_n".to_string()),
        eq: vec![serde_json::json!(n)],
        gt: None,
        gte: None,
        lt: None,
        lte: None,
        order: None,
        take: None,
        unique: false,
        first: false,
        count: false,
        distinct: false,
        paginate: None,
        filter: None,
        search: None,
        vector_search: None,
        hybrid_search: None,
        fields: None,
        aggregate: None,
    };
    crate::common::wait_until(timeout, || async {
        matches!(
            execute_query(pool, db, schema, &query, &PrincipalCtx::bypass(), false).await,
            Ok(QueryResult::Docs(docs)) if !docs.is_empty()
        )
    })
    .await
}

/// Polls `scheduler::list` until `pred` returns `Some`, or `timeout`
/// elapses. Used to wait for a job's finalized row state (deleted for a
/// one-shot; pending+fired_count for a cron): finalize runs after `fan_out`,
/// so observing the doc via `poll_for_n` then immediately reading the row
/// would race the finalize step.
async fn poll_list<T, F>(pool: &PgPool, db: &str, timeout: Duration, pred: F) -> Option<T>
where
    F: Fn(&[scheduler::ScheduleInfo]) -> Option<T>,
{
    let found: std::cell::RefCell<Option<T>> = std::cell::RefCell::new(None);
    crate::common::wait_until(timeout, || async {
        if let Ok(listed) = scheduler::list(pool, db).await
            && let Some(t) = pred(&listed)
        {
            *found.borrow_mut() = Some(t);
            true
        } else {
            false
        }
    })
    .await;
    found.borrow_mut().take()
}

#[tokio::test]
async fn one_shot_fires_and_writes() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // Schedule a one-shot due in the past so it fires on the scheduler's first
    // wake. The txn inserts a doc the test can observe.
    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 42 }).as_object().unwrap().clone(),
        }],
    };
    let _id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();

    // Spawn the committer + scheduler for this db.
    warm_up_committer(&committers, &db).await;

    // The doc appears once the scheduler claims and the committer executes.
    let appeared = poll_for_n(&pool, &db, &schema, 42, Duration::from_secs(15)).await;
    assert!(appeared, "scheduled one-shot never wrote its doc");

    // A one-shot row is deleted after a successful fire. Poll for the delete:
    // finalize (the DELETE) runs after `fan_out`, so reading the row the
    // instant the doc appears would race it.
    let deleted = poll_list(&pool, &db, Duration::from_secs(8), |l| {
        if l.is_empty() { Some(()) } else { None }
    })
    .await;
    assert!(
        deleted.is_some(),
        "one-shot row should be gone after firing"
    );
}

#[tokio::test]
async fn cron_fires_and_stays_pending() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // `* * * * *` = every minute. Scheduled due in the past, so it fires once
    // immediately, then `handle_scheduled` recomputes the next fire and sets
    // the row back to pending with fired_count = 1.
    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 7 }).as_object().unwrap().clone(),
        }],
    };
    let _id = scheduler::insert(
        &pool,
        &db,
        "cron",
        1,
        &txn,
        Some("* * * * *"),
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    warm_up_committer(&committers, &db).await;

    let appeared = poll_for_n(&pool, &db, &schema, 7, Duration::from_secs(15)).await;
    assert!(appeared, "scheduled cron never wrote its doc");

    // After firing, the cron row returns to pending with fired_count >= 1.
    // Poll for that finalized state: finalize (status→pending, fired_count++)
    // runs after `fan_out`, so reading the row the instant the doc appears
    // would observe the intermediate 'running' row instead.
    let info = poll_list(&pool, &db, Duration::from_secs(8), |l| {
        l.iter()
            .find(|i| {
                i.kind == ScheduleKind::Cron
                    && i.status == ScheduleStatus::Pending
                    && i.fired_count >= 1
            })
            .cloned()
    })
    .await
    .expect("cron row should be pending with fired_count >= 1");
    assert_eq!(info.kind, ScheduleKind::Cron);
    assert_eq!(info.status, ScheduleStatus::Pending);
}

#[tokio::test]
async fn cron_with_tz_recomputes_local_next_fire_on_rearm() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // 09:00 daily in India Standard Time (+05:30, no DST transitions) — a
    // fixed half-hour offset that a bug which only shifts whole hours, or
    // silently drops `tz` and evaluates in UTC, would not reproduce.
    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 99 }).as_object().unwrap().clone(),
        }],
    };
    let _id = scheduler::insert(
        &pool,
        &db,
        "cron",
        1, // due in the past: fires on the scheduler's first wake
        &txn,
        Some("0 9 * * *"),
        None,
        Some("Asia/Kolkata"),
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let before_claim = rtdb_server::db::now_ms();
    warm_up_committer(&committers, &db).await;

    let appeared = poll_for_n(&pool, &db, &schema, 99, Duration::from_secs(15)).await;
    assert!(appeared, "tz cron never wrote its doc");

    // After firing, the row returns to pending with `tz` intact and `due_at`
    // recomputed through the real claim -> execute -> finalize machinery
    // (`committer::arms::scheduled::handle_scheduled` -> `next_fire`), not
    // just the create-time validation.
    let info = poll_list(&pool, &db, Duration::from_secs(8), |l| {
        l.iter()
            .find(|i| {
                i.kind == ScheduleKind::Cron
                    && i.status == ScheduleStatus::Pending
                    && i.fired_count >= 1
            })
            .cloned()
    })
    .await
    .expect("tz cron row should be pending with fired_count >= 1");

    assert_eq!(info.tz.as_deref(), Some("Asia/Kolkata"));

    // The recomputed due_at must be the zone-local 09:00 instant, not the
    // UTC one — this is the assertion that actually distinguishes "tz was
    // threaded through the fire path" from "tz was accepted and ignored".
    let expected_tz =
        scheduler::next_fire("0 9 * * *", before_claim, Some("Asia/Kolkata")).unwrap();
    let expected_utc = scheduler::next_fire("0 9 * * *", before_claim, None).unwrap();
    assert_ne!(
        expected_tz, expected_utc,
        "the chosen zone must differ from UTC for this assertion to be meaningful"
    );
    assert_eq!(
        info.due_at, expected_tz,
        "recomputed due_at should be the zone-local 09:00 instant, not the UTC one"
    );
}

#[tokio::test]
async fn failing_cron_reschedules_anyway() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let _schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // A cron whose txn FAILS every fire: `ExpectVersion` against a document
    // that does not exist returns NotFound, so `execute_txn` rejects the job.
    // Per spec, a failing cron must log the error and reschedule (keep firing)
    // rather than stick in `status='error'`. `fired_count` counts successful
    // fires only, so it must stay 0.
    let txn = Transaction {
        steps: vec![Step::ExpectVersion {
            table: "items".to_string(),
            id: "no-such-doc".to_string(),
            version: 999,
        }],
    };
    let _id = scheduler::insert(
        &pool,
        &db,
        "cron",
        1,
        &txn,
        Some("* * * * *"),
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let before = rtdb_server::db::now_ms();
    warm_up_committer(&committers, &db).await;

    // The scheduler claims the due row and the committer runs the txn, which
    // fails; `handle_scheduled`'s failure branch must reschedule rather than
    // mark_error. Poll for the rescheduled state: status='pending' (NOT
    // 'error'), last_error set, fired_count 0, due_at advanced beyond now.
    let info = poll_list(&pool, &db, Duration::from_secs(15), |l| {
        l.iter()
            .find(|i| {
                i.kind == ScheduleKind::Cron
                    && i.status == ScheduleStatus::Pending
                    && i.last_error.is_some()
            })
            .cloned()
    })
    .await
    .expect("failing cron should be rescheduled (pending with last_error)");

    assert_eq!(
        info.status,
        ScheduleStatus::Pending,
        "failing cron must keep firing"
    );
    assert!(
        info.last_error.is_some(),
        "failure must be recorded in last_error"
    );
    assert_eq!(
        info.fired_count, 0,
        "fired_count counts successful fires only"
    );
    assert!(
        info.due_at > before,
        "due_at must advance to the next fire, not stay in the past"
    );
}

// --- Task 7: scheduler catch-up / no-backfill / one-shot failure semantics --

#[tokio::test]
async fn one_shot_catches_up_after_being_past_due() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // Warm the committer+scheduler up FIRST so the per-db scheduler loop is
    // already running, THEN insert a one-shot whose due_at is ~1 hour in the
    // past. The running scheduler must catch the newly-past-due row on its
    // next sweep (within MAX_SLEEP=2s) and fire it, not drop it. This is a
    // distinct timing path from `one_shot_fires_and_writes`, which inserts
    // before warming up (testing startup discovery of stale rows); this test
    // catches the bug class where a running scheduler fails to re-read
    // `next_due` and misses rows inserted after it started.
    warm_up_committer(&committers, &db).await;

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 5 }).as_object().unwrap().clone(),
        }],
    };
    let one_hour_ago = rtdb_server::db::now_ms() - 3_600_000;
    let _id = scheduler::insert(
        &pool,
        &db,
        "oneshot",
        one_hour_ago,
        &txn,
        None,
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let appeared = poll_for_n(&pool, &db, &schema, 5, Duration::from_secs(15)).await;
    assert!(
        appeared,
        "running scheduler must catch up a newly-inserted past-due one-shot"
    );
}

#[tokio::test]
async fn cron_skips_missed_windows() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // `* * * * *` (every minute) with due_at ~1 hour in the past. A naive
    // backfilling scheduler would fire ~60 times for the missed hour; the spec
    // requires exactly ONE fire on the next sweep, after which `due_at` jumps
    // to the next minute boundary after now (because `handle_scheduled`
    // computes `next_fire(expr, now_ms())`, not `next_fire(prev_due_at)`).
    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 77 }).as_object().unwrap().clone(),
        }],
    };
    let one_hour_ago = rtdb_server::db::now_ms() - 3_600_000;
    let _id = scheduler::insert(
        &pool,
        &db,
        "cron",
        one_hour_ago,
        &txn,
        Some("* * * * *"),
        None,
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let before = rtdb_server::db::now_ms();
    warm_up_committer(&committers, &db).await;

    // Poll for the finalized state after exactly one fire: status back to
    // pending with fired_count == 1. If the scheduler were backfilling the
    // missed hour, fired_count would jump past 1 within milliseconds and this
    // predicate would never match (test times out -> fails).
    let info = poll_list(&pool, &db, Duration::from_secs(10), |l| {
        l.iter()
            .find(|i| {
                i.kind == ScheduleKind::Cron
                    && i.status == ScheduleStatus::Pending
                    && i.fired_count == 1
            })
            .cloned()
    })
    .await
    .expect("cron should fire exactly once and return to pending");

    assert_eq!(
        info.fired_count, 1,
        "cron must not backfill the ~60 missed minutes"
    );
    assert!(
        info.due_at > before,
        "due_at must advance past now (next minute boundary), not stay in the past"
    );
    // For `* * * * *`, next_fire(now) is at most 60s in the future. `before`
    // was captured just before warmup, so allow margin for warmup + scheduler
    // wake + fire latency.
    assert!(
        info.due_at - before < 75_000,
        "due_at must be the next minute boundary after now, not far in the future"
    );

    // The doc was written exactly once (one fire, one insert).
    let appeared = poll_for_n(&pool, &db, &schema, 77, Duration::from_secs(8)).await;
    assert!(
        appeared,
        "cron should have written its doc on the single fire"
    );
}

/// ENH: elapsed windows are counted and surfaced, not just skipped silently.
/// An interval job whose `due_at` is far in the past (the restart-equivalent
/// shape `cron_skips_missed_windows` already uses — a stale `due_at` is
/// observationally identical to process downtime) must record a nonzero
/// `missed_count` and `last_missed_at` on the fire that catches it up.
#[tokio::test]
async fn interval_records_missed_windows_after_downtime() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // Interval job due every 10s, but its due_at is ~1 minute in the past —
    // several windows have elapsed before the scheduler ever gets to claim it.
    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 88 }).as_object().unwrap().clone(),
        }],
    };
    let every_ms: i64 = 10_000;
    let stale_due = rtdb_server::db::now_ms() - 60_000;
    let _id = scheduler::insert(
        &pool,
        &db,
        "interval",
        stale_due,
        &txn,
        None,
        Some(every_ms),
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    warm_up_committer(&committers, &db).await;

    let info = poll_list(&pool, &db, Duration::from_secs(10), |l| {
        l.iter()
            .find(|i| i.kind == ScheduleKind::Interval && i.fired_count == 1)
            .cloned()
    })
    .await
    .expect("interval job should fire once and catch up");

    assert!(
        info.missed_count > 0,
        "an interval job firing ~60s late on a 10s cadence must report missed windows, got {}",
        info.missed_count
    );
    assert!(
        info.last_missed_at.is_some(),
        "last_missed_at must be set when missed_count is nonzero"
    );

    let appeared = poll_for_n(&pool, &db, &schema, 88, Duration::from_secs(8)).await;
    assert!(appeared, "interval job should have written its doc");
}

/// Negative control for the missed-window counter: a job firing on normal
/// poll cadence (due_at at/just before now) must never report a missed
/// window. Without this, `interval_records_missed_windows_after_downtime`
/// alone can't distinguish "counts real misses" from "always reports > 0".
#[tokio::test]
async fn interval_on_time_reports_zero_missed_windows() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "n": 89 }).as_object().unwrap().clone(),
        }],
    };
    // Long interval, due_at just barely past — routine poll-cadence latency,
    // never several windows' worth of downtime.
    let every_ms: i64 = 3_600_000;
    let now = rtdb_server::db::now_ms();
    let _id = scheduler::insert(
        &pool,
        &db,
        "interval",
        now,
        &txn,
        None,
        Some(every_ms),
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    warm_up_committer(&committers, &db).await;

    let info = poll_list(&pool, &db, Duration::from_secs(10), |l| {
        l.iter()
            .find(|i| i.kind == ScheduleKind::Interval && i.fired_count == 1)
            .cloned()
    })
    .await
    .expect("interval job should fire once");

    assert_eq!(
        info.missed_count, 0,
        "a job firing on normal poll cadence must not report a missed window"
    );
    assert!(info.last_missed_at.is_none());

    let appeared = poll_for_n(&pool, &db, &schema, 89, Duration::from_secs(8)).await;
    assert!(appeared, "interval job should have written its doc");
}

#[tokio::test]
async fn failing_txn_marks_error_one_shot() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    // A one-shot whose txn is set up to FAIL: step 1 inserts a doc, step 2 is
    // an ExpectVersion against a nonexistent row (NotFound). Because
    // `execute_txn` runs all steps in one Postgres transaction, step 1's
    // insert is rolled back when step 2 fails. Per spec, a failing one-shot
    // records the error and STOPS — status='error', row kept (not deleted like
    // a successful one-shot, not rescheduled like a failing cron). This is the
    // one-shot counterpart of `failing_cron_reschedules_anyway`.
    let txn = Transaction {
        steps: vec![
            Step::Insert {
                table: "items".to_string(),
                doc: serde_json::json!({ "n": 123 }).as_object().unwrap().clone(),
            },
            Step::ExpectVersion {
                table: "items".to_string(),
                id: "no-such-doc".to_string(),
                version: 999,
            },
        ],
    };
    let _id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();

    warm_up_committer(&committers, &db).await;

    // Poll for the error state: status='error' with last_error set (NOT
    // deleted like a successful one-shot, NOT pending like a rescheduled
    // cron). `mark_error` runs after `execute_txn` fails, so observing this
    // state means the txn has already been attempted and rolled back.
    let info = poll_list(&pool, &db, Duration::from_secs(15), |l| {
        l.iter()
            .find(|i| i.kind == ScheduleKind::Oneshot && i.status == ScheduleStatus::Error)
            .cloned()
    })
    .await
    .expect("failing one-shot should be marked error, not deleted or pending");

    assert_eq!(info.status, ScheduleStatus::Error);
    assert!(
        info.last_error.is_some(),
        "failure must be recorded in last_error"
    );
    assert_eq!(
        info.fired_count, 0,
        "fired_count counts successful fires only"
    );

    // The (failing) write did NOT occur: `execute_txn`'s atomicity rolled back
    // step 1's insert when step 2 failed. By the time we observe status
    // ='error' the txn has already been attempted and failed, so the doc will
    // never appear; the short poll confirms non-existence rather than asserting
    // it instantaneously (which would race the mark_error UPDATE).
    let appeared = poll_for_n(&pool, &db, &schema, 123, Duration::from_millis(300)).await;
    assert!(
        !appeared,
        "failing txn's write must be rolled back — no doc with n=123 should exist"
    );
}

/// Unit-level: resuming a paused interval job shifts `due_at` to
/// `now + every_ms` — windows elapsed while paused are skipped, never
/// backfilled (a resume that kept the stale `due_at` would fire immediately
/// for every missed window).
#[tokio::test]
async fn pause_resume_interval_shifts_due_from_resume() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let id = scheduler::insert(
        &pool,
        &db,
        "interval",
        1,
        &txn,
        None,
        Some(60_000),
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    let info = &scheduler::list(&pool, &db).await.unwrap()[0];
    assert_eq!(info.kind, ScheduleKind::Interval);
    assert_eq!(info.every_ms, Some(60_000));

    assert!(scheduler::set_paused(&pool, &db, &id, true).await.unwrap());
    assert!(scheduler::set_paused(&pool, &db, &id, false).await.unwrap());
    let info = &scheduler::list(&pool, &db).await.unwrap()[0];
    assert_eq!(info.status, ScheduleStatus::Pending);
    let now = rtdb_server::db::now_ms();
    // One full interval out from the resume instant — not the stale due_at
    // (1), not a catch-up burst.
    assert!(
        info.due_at >= now + 59_000 && info.due_at <= now + 60_000,
        "resume must shift due_at to now + everyMs, got {} vs now {}",
        info.due_at,
        now
    );
}

/// E2E (decision-pinning): an interval job fires repeatedly, re-arming from
/// each fire; pause stops fires outright; resume shifts the next fire one
/// full interval from the resume instant instead of backfilling the windows
/// that elapsed while paused.
#[tokio::test]
async fn interval_fires_repeatedly_and_skips_paused_windows() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let _schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );

    const EVERY_MS: i64 = 400;
    // Due in the past so the first fire is immediate (catch-up path); every
    // later fire re-arms one interval out from its fire time.
    let txn = empty_txn();
    let id = scheduler::insert(
        &pool,
        &db,
        "interval",
        1,
        &txn,
        None,
        Some(EVERY_MS),
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();

    warm_up_committer(&committers, &db).await;

    // Fires repeatedly: fired_count reaches >= 2 (two fires one interval
    // apart) and the row stays pending — the recurring shape.
    let info = poll_list(&pool, &db, Duration::from_secs(15), |l| {
        l.iter()
            .find(|i| {
                i.id == id
                    && i.kind == ScheduleKind::Interval
                    && i.status == ScheduleStatus::Pending
                    && i.fired_count >= 2
            })
            .cloned()
    })
    .await
    .expect("interval job should fire repeatedly and stay pending");
    assert_eq!(info.every_ms, Some(EVERY_MS));

    // Pause. set_paused only transitions pending→paused, so a fire claimed
    // just before the call makes it return false (the row is 'running') —
    // retry until it lands. Once it returns true the row is quiescent: any
    // earlier claim would have made the UPDATE miss, and later claims only
    // take pending rows.
    let paused_landed = crate::common::wait_until(Duration::from_secs(8), || async {
        scheduler::set_paused(&pool, &db, &id, true).await.unwrap()
    })
    .await;
    assert!(paused_landed, "failed to pause the interval job");
    let f1 = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.id == id)
        .map(|i| i.fired_count)
        .expect("paused row must still be listed");

    // Let >= 3 windows elapse while paused — no fires.
    tokio::time::sleep(Duration::from_millis(1_400)).await;
    let f_still = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.id == id)
        .unwrap();
    assert_eq!(
        f_still.fired_count, f1,
        "a paused interval job must not fire"
    );
    assert_eq!(f_still.status, ScheduleStatus::Paused);

    // Resume: the next fire shifts one full interval from the resume instant
    // — it must NOT be immediately due (that would be backfill).
    let resume_started_at = rtdb_server::db::now_ms();
    assert!(scheduler::set_paused(&pool, &db, &id, false).await.unwrap());
    let info = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.id == id)
        .unwrap();
    assert_eq!(info.status, ScheduleStatus::Pending);
    assert!(
        info.due_at >= resume_started_at + EVERY_MS,
        "resume must shift due_at at least one interval from the resume request ({}ms), got due_at {} vs resume_started_at {}",
        EVERY_MS,
        info.due_at,
        resume_started_at
    );

    // And it fires exactly once more from the shifted due — observed as
    // fired_count reaching f1 + 1 (no burst of missed windows).
    let f2 = poll_list(&pool, &db, Duration::from_secs(10), |l| {
        l.iter()
            .find(|i| i.id == id && i.fired_count > f1)
            .map(|i| i.fired_count)
    })
    .await;
    assert!(f2.is_some(), "interval job should fire again after resume");
}

// --- External job claims with fencing tokens (2026-09-09 spec) ------------
//
// External jobs (`external = true` on insert) are never executed by the
// internal scheduler: `next_due`/`claim_due`/`reset_running` all exclude them,
// and application workers claim them through `claim_external`, which assigns a
// monotonic per-job `claim_generation` (fencing token) plus a lease deadline.
// The complete/retry/fail transitions (`finalize_external`) reject anything
// but the current generation — a stale token is a 409, never a silent no-op.

/// Reads `(status, claim_generation, lease_deadline_ms)` straight off the row.
/// `list` (the `ScheduleInfo` wire view) does not surface the fencing columns,
/// so the lease-level assertions below go through the table directly.
async fn fence_row(pool: &PgPool, db: &str, id: &str) -> (String, i64, Option<i64>) {
    let schema = rtdb_server::ddl::pg_schema(db);
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT status, claim_generation, lease_deadline_ms
         FROM \"{schema}\".scheduled_txns WHERE id = $1"
    )))
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read scheduled_txns fence row")
}

#[tokio::test]
async fn external_jobs_are_never_internally_claimed() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let _id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
    )
    .await
    .unwrap();

    // The internal wake target ignores external rows entirely — an external
    // job due in the past must not even register as "due".
    assert_eq!(scheduler::next_due(&pool, &db).await.unwrap(), None);

    // ...and the internal claim sweep must never pick one up, even at now =
    // i64::MAX (every internal job would be due at that instant).
    let claimed = scheduler::claim_due(&pool, &db, i64::MAX, scheduler::CLAIM_BATCH)
        .await
        .unwrap();
    assert!(claimed.is_empty());

    // The row itself is untouched: still pending and still listed, flagged
    // external so only the worker claim surface can take it.
    let listed = scheduler::list(&pool, &db).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].external);
    assert_eq!(listed[0].status, ScheduleStatus::Pending);
}

#[tokio::test]
async fn external_claim_assigns_monotonic_generation() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
    )
    .await
    .unwrap();

    // First claim: exactly one job, generation 1, lease stamped now + leaseMs.
    let now = rtdb_server::db::now_ms();
    let claimed = scheduler::claim_external(&pool, &db, now, 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, id);
    assert_eq!(claimed[0].lease_generation, 1);
    assert_eq!(claimed[0].lease_deadline_ms, now + 60_000);

    // A live lease is not re-claimable.
    let live = scheduler::claim_external(&pool, &db, now + 1000, 8, 60_000, None)
        .await
        .unwrap();
    assert!(live.is_empty());

    // Once the lease expires the job is re-claimable, and the claim bumps the
    // generation — the fencing token only ever increases.
    let deadline = claimed[0].lease_deadline_ms;
    let reclaimed = scheduler::claim_external(&pool, &db, deadline + 1, 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].lease_generation, 2);

    // The former owner's generation-1 token is now stale: its finalize is a
    // 409, not a silent no-op against the new holder's lease.
    let err = scheduler::finalize_external(
        &pool,
        &db,
        &id,
        1,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
    .expect_err("stale generation-1 token must be rejected");
    assert_eq!(err.code, ErrorCode::Conflict);
}

#[tokio::test]
async fn concurrent_external_claims_never_exceed_the_limit() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    for _ in 0..5 {
        scheduler::insert(
            &pool, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
        )
        .await
        .unwrap();
    }

    let now = rtdb_server::db::now_ms();
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let db_name = db.to_string();
    let mut claimers = Vec::new();
    for _ in 0..4 {
        let pool = pool.clone();
        let db = db_name.clone();
        let barrier = Arc::clone(&barrier);
        claimers.push(tokio::spawn(async move {
            barrier.wait().await;
            scheduler::claim_external(&pool, &db, now, 1, 60_000, None)
                .await
                .unwrap()
        }));
    }

    let mut claimed_ids = std::collections::HashSet::new();
    for claimer in claimers {
        let claimed = claimer.await.unwrap();
        assert_eq!(claimed.len(), 1, "each worker is limited to one job");
        for job in claimed {
            assert!(claimed_ids.insert(job.id.clone()), "jobs must be disjoint");
            assert_eq!(job.lease_generation, 1);
            assert_eq!(job.lease_deadline_ms, now + 60_000);
            let (status, generation, deadline) = fence_row(&pool, &db, &job.id).await;
            assert_eq!(status, "running");
            assert_eq!(generation, 1);
            assert_eq!(deadline, Some(now + 60_000));
        }
    }

    assert_eq!(claimed_ids.len(), 4);
    let listed = scheduler::list(&pool, &db).await.unwrap();
    assert_eq!(listed.len(), 5);
    assert_eq!(
        listed
            .iter()
            .filter(|job| job.status == ScheduleStatus::Pending)
            .count(),
        1,
        "one due job remains pending after four limit-one claims"
    );
}

#[tokio::test]
async fn external_finalize_rejects_stale_and_unknown() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();

    // An unknown id is a 404, not a conflict — the fence never had a row to
    // guard.
    let err = scheduler::finalize_external(
        &pool,
        &db,
        "no-such-job",
        1,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
    .expect_err("unknown id must be NotFound");
    assert_eq!(err.code, ErrorCode::NotFound);

    let id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
    )
    .await
    .unwrap();
    let claimed = scheduler::claim_external(&pool, &db, rtdb_server::db::now_ms(), 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    let lease = claimed[0].lease_generation;

    // Completing with the CURRENT lease on a one-shot deletes the row — the
    // same terminal as an internal one-shot's success.
    scheduler::finalize_external(
        &pool,
        &db,
        &id,
        lease,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
    .unwrap();
    assert!(scheduler::list(&pool, &db).await.unwrap().is_empty());

    // Finalizing again on the now-gone row is NotFound (not Conflict): the
    // 404 disambiguation wins when the row no longer exists.
    let err = scheduler::finalize_external(
        &pool,
        &db,
        &id,
        lease,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
    .expect_err("finalizing a deleted row must be NotFound");
    assert_eq!(err.code, ErrorCode::NotFound);
}

#[tokio::test]
async fn external_finalize_complete_advance_retry_fail() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();

    // --- Complete on an external cron advances it to its next due instant.
    let cron_id = scheduler::insert(
        &pool,
        &db,
        "cron",
        1,
        &txn,
        Some("*/5 * * * *"),
        None,
        None,
        true,
        None,
        None,
    )
    .await
    .unwrap();
    let claimed = scheduler::claim_external(&pool, &db, rtdb_server::db::now_ms(), 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, cron_id);

    let before = rtdb_server::db::now_ms();
    scheduler::finalize_external(
        &pool,
        &db,
        &cron_id,
        claimed[0].lease_generation,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
    .unwrap();
    let info = &scheduler::list(&pool, &db).await.unwrap()[0];
    assert_eq!(info.status, ScheduleStatus::Pending);
    assert_eq!(info.fired_count, 1);
    assert!(
        info.due_at > before,
        "complete must advance a cron's due_at to its next fire"
    );
    // Finalize releases the lease: the deadline NULLs out and the generation
    // is preserved (both invisible to `list`, hence the direct row read).
    let (_, claim_gen, lease_deadline) = fence_row(&pool, &db, &cron_id).await;
    assert_eq!(claim_gen, 1);
    assert_eq!(lease_deadline, None);
    // The advanced due lands within 5 minutes, so an immediate re-claim
    // finds nothing due.
    let claimed = scheduler::claim_external(&pool, &db, rtdb_server::db::now_ms(), 8, 60_000, None)
        .await
        .unwrap();
    assert!(claimed.is_empty());

    // Out of the way so the claim assertions below see only the retry job.
    assert!(scheduler::cancel(&pool, &db, &cron_id).await.unwrap());

    // --- Retry re-arms a one-shot at now + delayMs, keeping the generation.
    let one_id = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
    )
    .await
    .unwrap();
    let claimed = scheduler::claim_external(&pool, &db, rtdb_server::db::now_ms(), 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, one_id);

    let t_before = rtdb_server::db::now_ms();
    scheduler::finalize_external(
        &pool,
        &db,
        &one_id,
        claimed[0].lease_generation,
        scheduler::ExternalOutcome::Retry { delay_ms: 1000 },
        Some("boom"),
    )
    .await
    .unwrap();
    let t_after = rtdb_server::db::now_ms();
    let info = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.id == one_id)
        .unwrap();
    assert_eq!(info.status, ScheduleStatus::Pending);
    assert!(
        info.due_at >= t_before + 1000 && info.due_at <= t_after + 1000,
        "retry must re-arm at now + delayMs, got {} vs [{}, {}]",
        info.due_at,
        t_before + 1000,
        t_after + 1000
    );
    assert_eq!(info.last_error.as_deref(), Some("boom"));
    // Retry preserves the generation history — no bump on a same-lease
    // transition.
    let (_, claim_gen, lease_deadline) = fence_row(&pool, &db, &one_id).await;
    assert_eq!(claim_gen, 1);
    assert_eq!(lease_deadline, None);

    // Re-claiming after the retry delay bumps the token to 2.
    let reclaimed = scheduler::claim_external(&pool, &db, t_after + 1100, 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].lease_generation, 2);

    // Fail with the current lease is terminal: error status + last_error.
    scheduler::finalize_external(
        &pool,
        &db,
        &one_id,
        reclaimed[0].lease_generation,
        scheduler::ExternalOutcome::Fail,
        Some("boom"),
    )
    .await
    .unwrap();
    let info = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.id == one_id)
        .unwrap();
    assert_eq!(info.status, ScheduleStatus::Error);
    assert_eq!(info.last_error.as_deref(), Some("boom"));
    // An errored row is terminal for the claim surface too — no one can
    // re-claim it, at any time. (Far-future `now` minus the max lease so the
    // claim's `now + lease_ms` stays in range.)
    let claimed = scheduler::claim_external(
        &pool,
        &db,
        i64::MAX - scheduler::LEASE_MAX_MS,
        8,
        60_000,
        None,
    )
    .await
    .unwrap();
    assert!(claimed.is_empty());
}

#[tokio::test]
async fn reset_running_preserves_external_leases() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let txn = empty_txn();
    let internal = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, false, None, None,
    )
    .await
    .unwrap();
    let external = scheduler::insert(
        &pool, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
    )
    .await
    .unwrap();

    // Claim each through its own surface: the internal one via the scheduler's
    // sweep, the external one via a worker claim with a 60s lease.
    let now = rtdb_server::db::now_ms();
    let claimed_internal = scheduler::claim_due(&pool, &db, now, scheduler::CLAIM_BATCH)
        .await
        .unwrap();
    assert_eq!(claimed_internal.len(), 1);
    let claimed_external = scheduler::claim_external(&pool, &db, now, 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(claimed_external.len(), 1);
    assert_eq!(claimed_external[0].id, external);
    let deadline = claimed_external[0].lease_deadline_ms;

    // Crash recovery resets only the internal orphan: the external lease is
    // not recovery's to cancel — a live lease survives a restart.
    let n = scheduler::reset_running(&pool, &db).await.unwrap();
    assert_eq!(n, 1);

    let listed = scheduler::list(&pool, &db).await.unwrap();
    let internal_info = listed.iter().find(|s| s.id == internal).unwrap();
    assert_eq!(internal_info.status, ScheduleStatus::Pending);
    let external_info = listed.iter().find(|s| s.id == external).unwrap();
    assert_eq!(external_info.status, ScheduleStatus::Running);

    // (a) Direct row read: the external row kept its generation AND its lease
    // deadline — reset_running left it byte-for-byte alone.
    let (status, claim_gen, lease_deadline) = fence_row(&pool, &db, &external).await;
    assert_eq!(status, "running");
    assert_eq!(claim_gen, 1);
    assert_eq!(lease_deadline, Some(deadline));

    // And with the lease still live, a claim takes NOTHING — the row is
    // untouched by recovery, so the worker's token is still current.
    let live = scheduler::claim_external(&pool, &db, now + 1000, 8, 60_000, None)
        .await
        .unwrap();
    assert!(live.is_empty());

    // (b) After the lease expires, the job is re-claimable through the claim
    // predicate alone (no recovery needed) and the token bumps to 2.
    let reclaimed = scheduler::claim_external(&pool, &db, deadline + 1, 8, 60_000, None)
        .await
        .unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].id, external);
    assert_eq!(reclaimed[0].lease_generation, 2);

    // The former owner's generation-1 token stays stale after the re-claim:
    // its Complete is a 409, not a silent success against the new holder.
    let err = scheduler::finalize_external(
        &pool,
        &db,
        &external,
        1,
        scheduler::ExternalOutcome::Complete,
        None,
    )
    .await
    .expect_err("generation-1 token must be stale after the re-claim");
    assert_eq!(err.code, ErrorCode::Conflict);
}

// ---------------------------------------------------------------------------
// Claimed work: transient faults, cancel, lost lease, scoped external claims.

use rtdb_server::committer::CommitterRequest;

const WAIT: Duration = Duration::from_secs(120);
const HOUR: i64 = 3_600_000;

fn insert_n(n: i64) -> Transaction {
    serde_json::from_value(serde_json::json!(
        {"steps": [{"op": "insert", "table": "items", "doc": {"n": n}}]}
    ))
    .unwrap()
}

async fn run_sql(pool: &PgPool, sql: String) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .unwrap();
}

async fn row_json(pool: &PgPool, db: &str, table: &str, id: &str) -> serde_json::Value {
    let row: Option<serde_json::Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT to_jsonb(t) FROM \"{}\".{table} t WHERE id = $1",
        ddl::pg_schema(db)
    )))
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.unwrap_or_default()
}

async fn wait_row(
    pool: &PgPool,
    db: &str,
    table: &str,
    id: &str,
    done: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    // The row that satisfied `done`: a later read may find it claimed again.
    let seen = std::cell::RefCell::new(serde_json::Value::Null);
    let ok = crate::common::wait_until(WAIT, || async {
        let row = row_json(pool, db, table, id).await;
        let ok = done(&row);
        *seen.borrow_mut() = row;
        ok
    })
    .await;
    let row = seen.into_inner();
    assert!(ok, "{table}: {row}");
    row
}

async fn items(pool: &PgPool, db: &str, n: i64) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{}\".\"t_items\" WHERE (doc->>'n')::float8 = $1",
        ddl::pg_schema(db)
    )))
    .bind(n as f64)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Every item insert fails as it does while Postgres is shutting down.
async fn break_inserts(pool: &PgPool, db: &str) {
    let s = ddl::pg_schema(db);
    run_sql(
        pool,
        format!(
            "CREATE FUNCTION \"{s}\".down() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'down' USING ERRCODE = '57P01'; END $$;
             CREATE TRIGGER down BEFORE INSERT ON \"{s}\".\"t_items\"
               FOR EACH ROW EXECUTE FUNCTION \"{s}\".down()"
        ),
    )
    .await;
}

async fn mend_inserts(pool: &PgPool, db: &str) {
    let s = ddl::pg_schema(db);
    run_sql(pool, format!("DROP TRIGGER down ON \"{s}\".\"t_items\"")).await;
}

fn run_request(job: scheduler::ClaimedJob, admission_epoch: i64) -> CommitterRequest {
    CommitterRequest::RunScheduled {
        id: job.id,
        kind: job.kind,
        txn: Box::new(job.txn),
        cron: job.cron,
        every_ms: job.every_ms,
        tz: job.tz,
        due_at: job.due_at,
        enqueuer: job.enqueuer,
        enqueuer_token: job.enqueuer_token,
        admission_epoch,
        wake: Default::default(),
    }
}

async fn add_job(pool: &PgPool, db: &str, kind: &str, due: i64, txn: &Transaction) -> String {
    let every = (kind == "interval").then_some(HOUR);
    scheduler::insert(
        pool, db, kind, due, txn, None, every, None, false, None, None,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_one_shot_survives_a_transient_write_fault() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = unique_db(&pool).await;
    push_simple_schema(&pool, &db).await;
    break_inserts(&pool, &db).await;
    let id = add_job(&pool, &db, "oneshot", 1, &insert_n(1)).await;
    warm_up_committer(&state.realtime.committers, &db).await;
    let row = wait_row(&pool, &db, "scheduled_txns", &id, |r| {
        r["status"] != "running" && !r["last_error"].is_null()
    })
    .await;
    assert_eq!(row["status"], "pending", "{row}");
    mend_inserts(&pool, &db).await;
    wait_row(&pool, &db, "scheduled_txns", &id, |r| r.is_null()).await;
    assert_eq!(items(&pool, &db, 1).await, 1);
}

#[tokio::test]
async fn a_claim_release_outlasts_a_long_outage() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = unique_db(&pool).await;
    push_simple_schema(&pool, &db).await;
    break_inserts(&pool, &db).await;
    let s = ddl::pg_schema(&db);
    run_sql(
        &pool,
        format!(
            "CREATE SEQUENCE \"{s}\".stuck_tries;
             CREATE FUNCTION \"{s}\".stuck() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM nextval('\"{s}\".stuck_tries');
                   RAISE EXCEPTION 'down' USING ERRCODE = '57P01'; END $$;
             CREATE TRIGGER stuck BEFORE UPDATE OR DELETE ON \"{s}\".scheduled_txns
               FOR EACH ROW WHEN (OLD.status = 'running') EXECUTE FUNCTION \"{s}\".stuck()"
        ),
    )
    .await;
    // The one-shot's own delete runs in the write, so fail it at the insert.
    let id = add_job(&pool, &db, "interval", 1, &insert_n(1)).await;
    warm_up_committer(&state.realtime.committers, &db).await;
    wait_row(&pool, &db, "scheduled_txns", &id, |r| {
        r["status"] == "running"
    })
    .await;
    // One attempt at once and one after each of the five back-off delays make
    // six; the seventh shows the release did not give up.
    let tries = format!("SELECT last_value FROM \"{s}\".stuck_tries");
    let outlasted = crate::common::wait_until(Duration::from_secs(300), || async {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(tries.as_str()))
            .fetch_one(&pool)
            .await
            .is_ok_and(|n| n >= 7)
    })
    .await;
    assert!(outlasted);
    run_sql(
        &pool,
        format!("DROP TRIGGER stuck ON \"{s}\".scheduled_txns"),
    )
    .await;
    mend_inserts(&pool, &db).await;
    wait_row(&pool, &db, "scheduled_txns", &id, |r| r["fired_count"] == 1).await;
    assert_eq!(items(&pool, &db, 1).await, 1);
}

#[tokio::test]
async fn a_job_cancelled_while_queued_does_not_run() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = unique_db(&pool).await;
    push_simple_schema(&pool, &db).await;
    warm_up_committer(&state.realtime.committers, &db).await;
    // Far in the future, so only the claim below takes them.
    let due = db::now_ms() + HOUR;
    let once = add_job(&pool, &db, "oneshot", due, &insert_n(1)).await;
    let every = add_job(&pool, &db, "interval", due, &insert_n(2)).await;
    let epoch = db::admission_epoch(&pool).await.unwrap();
    let claimed = scheduler::claim_due(&pool, &db, i64::MAX, 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);
    for id in [&once, &every] {
        assert!(scheduler::cancel(&pool, &db, id).await.unwrap());
    }
    for job in claimed {
        state
            .realtime
            .committers
            .submit(&db, run_request(job, epoch))
            .await
            .unwrap();
    }
    // Queued behind both fires, so its reply means both were handled.
    state
        .realtime
        .committers
        .mutate(&db, None, insert_n(9), PrincipalCtx::bypass())
        .await
        .unwrap();
    assert_eq!(items(&pool, &db, 9).await, 1);
    assert_eq!(items(&pool, &db, 1).await, 0);
    assert_eq!(items(&pool, &db, 2).await, 0);
}

#[tokio::test]
async fn a_committer_without_the_lease_releases_claimed_work() {
    use crate::common::cluster::{Cluster, ReplicaId};

    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables":{
        "items":{"fields":{"n":{"type":"number"}}}}}))
    .unwrap();
    let cluster = Cluster::two(schema).await;
    let a = cluster.replica(ReplicaId::A).state.clone();
    let b = cluster.replica(ReplicaId::B).state.clone();
    let pool = b.pool.clone();
    let db = cluster.db.as_str().to_string();
    a.realtime
        .committers
        .mutate(&db, None, insert_n(0), PrincipalCtx::bypass())
        .await
        .unwrap();

    let job = add_job(&pool, &db, "oneshot", db::now_ms() + HOUR, &insert_n(1)).await;
    let spec = serde_json::from_value(serde_json::json!({"name": "w", "steps": [
        {"sleepBeforeMs": HOUR, "txn": {"steps": [{"op": "insert", "table": "items",
         "doc": {"n": 2}}]}}]}))
    .unwrap();
    let run = rtdb_server::workflows::insert(&pool, &db, &spec, None)
        .await
        .unwrap();
    let epoch = db::admission_epoch(&pool).await.unwrap();
    let claimed = scheduler::claim_due(&pool, &db, i64::MAX, 10)
        .await
        .unwrap()
        .remove(0);
    let row = rtdb_server::workflows::claim_due(&pool, &db, i64::MAX, 10)
        .await
        .unwrap()
        .remove(0);
    b.realtime
        .committers
        .submit(&db, run_request(claimed, epoch))
        .await
        .unwrap();
    b.realtime
        .committers
        .submit(
            &db,
            CommitterRequest::RunWorkflowAdvance {
                row: Box::new(row),
                admission_epoch: epoch,
                wake: Default::default(),
            },
        )
        .await
        .unwrap();
    wait_row(&pool, &db, "scheduled_txns", &job, |r| {
        r["status"] == "pending"
    })
    .await;
    wait_row(&pool, &db, "workflows", &run, |r| r["status"] == "pending").await;
}

#[tokio::test]
async fn a_scheduler_that_loses_its_committer_releases_the_unsent_claims() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = unique_db(&pool).await;
    for n in 0..3 {
        add_job(&pool, &db, "oneshot", 1, &insert_n(n)).await;
    }
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let task = tokio::spawn(scheduler::run_scheduler(pool.clone(), db.to_string(), tx));
    let claimed = crate::common::wait_until(WAIT, || async { rx.len() == 1 }).await;
    assert!(claimed);
    drop(rx);
    tokio::time::timeout(WAIT, task).await.unwrap().unwrap();
    let running = scheduler::list(&pool, &db)
        .await
        .unwrap()
        .into_iter()
        .filter(|job| job.status == ScheduleStatus::Running)
        .count();
    // Only the job already in the channel went down with it.
    assert_eq!(running, 1);
}

async fn starved_claim(worker: PrincipalCtx) {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = unique_db(&pool).await;
    scheduler::ensure_table(&pool, &db).await.unwrap();
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables":{
        "items":{"fields":{"kind":{"type":"string"}}},
        "other":{"fields":{"kind":{"type":"string"}}}}}))
    .unwrap();
    let txn = |table: &str, kind: &str| -> Transaction {
        serde_json::from_value(serde_json::json!(
            {"steps": [{"op": "insert", "table": table, "doc": {"kind": kind}}]}
        ))
        .unwrap()
    };
    let add = async |due: i64, txn: Transaction| {
        scheduler::insert(
            &pool, &db, "oneshot", due, &txn, None, None, None, true, None, None,
        )
        .await
        .unwrap()
    };
    let refused = txn("other", "no");
    for due in 0..300 {
        add(due, refused.clone()).await;
    }
    let wanted = add(1000, txn("items", "ok")).await;
    let claimed = scheduler::claim_external(
        &pool,
        &db,
        db::now_ms(),
        1,
        60_000,
        Some((&worker, Some(&schema))),
    )
    .await
    .unwrap();
    let ids: Vec<_> = claimed.into_iter().map(|job| job.id).collect();
    assert_eq!(ids, vec![wanted]);
}

#[tokio::test]
async fn a_table_scoped_worker_reaches_its_job_past_refused_ones() {
    starved_claim(PrincipalCtx {
        tables: Some(vec!["items".to_string()]),
        ..PrincipalCtx::bypass()
    })
    .await;
}

#[tokio::test]
async fn an_insert_ruled_worker_reaches_its_job_past_refused_ones() {
    starved_claim(PrincipalCtx {
        insert_values: Some(
            serde_json::from_value(serde_json::json!(
                {"items": {"field": "kind", "values": ["ok"]},
                 "other": {"field": "kind", "values": ["yes"]}}
            ))
            .unwrap(),
        ),
        ..PrincipalCtx::bypass()
    })
    .await;
}

/// r2-lifecycle-04: windows missed before a fire that fails, is deferred, or is
/// finalized by an external worker are counted like those before a success.
#[tokio::test]
async fn failed_deferred_and_external_finalizes_count_missed_windows() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = unique_db(&pool).await;
    push_simple_schema(&pool, &db).await;
    let due = rtdb_server::db::now_ms() - 5 * HOUR - 60_000;

    // External first, so no internal scheduler is involved.
    let mut counts = Vec::new();
    for outcome in [
        scheduler::ExternalOutcome::Complete,
        scheduler::ExternalOutcome::Retry { delay_ms: 1000 },
    ] {
        let id = scheduler::insert(
            &pool,
            &db,
            "interval",
            due,
            &empty_txn(),
            None,
            Some(HOUR),
            None,
            true,
            None,
            None,
        )
        .await
        .unwrap();
        let now = rtdb_server::db::now_ms();
        let claimed = scheduler::claim_external(&pool, &db, now, 1, 60_000, None)
            .await
            .unwrap();
        assert_eq!(claimed[0].id, id);
        scheduler::finalize_external(&pool, &db, &id, claimed[0].lease_generation, outcome, None)
            .await
            .unwrap();
        counts.push(row_json(&pool, &db, "scheduled_txns", &id).await);
    }
    for row in counts {
        assert_eq!(row["missed_count"], 5, "{row}");
        assert!(!row["last_missed_at"].is_null(), "{row}");
    }

    let failing: Transaction = serde_json::from_value(serde_json::json!({ "steps": [
        { "op": "expectVersion", "table": "items", "id": "nope", "version": 1 } ] }))
    .unwrap();
    let failed = add_job(&pool, &db, "interval", due, &failing).await;
    break_inserts(&pool, &db).await;
    let deferred = add_job(&pool, &db, "interval", due, &insert_n(1)).await;
    warm_up_committer(&state.realtime.committers, &db).await;
    for id in [failed, deferred] {
        let row = wait_row(&pool, &db, "scheduled_txns", &id, |r| {
            r["status"] != "running" && !r["last_error"].is_null()
        })
        .await;
        assert_eq!(row["missed_count"], 5, "{row}");
        assert_eq!(row["fired_count"], 0, "{row}");
    }
}

/// A database whose inserts of `n = 1` take 8 s, with its committer running.
/// The caller applies [`shorten_write_bound`] once the writes that must commit
/// are done.
async fn slow_insert_db(state: &rtdb_server::AppState) -> crate::common::TestDb {
    let pool = &state.pool;
    let db = unique_db(pool).await;
    push_simple_schema(pool, &db).await;
    let s = ddl::pg_schema(&db);
    run_sql(
        pool,
        format!(
            "CREATE FUNCTION \"{s}\".slow() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_sleep(8); RETURN NEW; END $$;
             CREATE TRIGGER slow BEFORE INSERT ON \"{s}\".\"t_items\"
               FOR EACH ROW WHEN (NEW.doc->>'n' = '1') EXECUTE FUNCTION \"{s}\".slow()"
        ),
    )
    .await;
    warm_up_committer(&state.realtime.committers, &db).await;
    db
}

/// Cuts every later write of `db` off before a slow insert can finish.
fn shorten_write_bound(db: &str) {
    rtdb_server::txn::test_support::set_txn_timeout(db, Duration::from_secs(3));
}

/// r2-new-code-03: a one-shot that outlasts the write bound gets one retry and
/// then stops; a committed fire clears the count.
#[tokio::test]
async fn a_one_shot_past_the_write_bound_is_retried_once() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = slow_insert_db(&state).await;
    let s = ddl::pg_schema(&db);

    // A job that had one expiry commits. Not due until its count is in place.
    let good = add_job(&pool, &db, "interval", i64::MAX / 2, &insert_n(2)).await;
    run_sql(
        &pool,
        format!("UPDATE \"{s}\".scheduled_txns SET timeouts = 1, due_at = 1"),
    )
    .await;
    let row = wait_row(&pool, &db, "scheduled_txns", &good, |r| {
        r["fired_count"] == 1
    })
    .await;
    assert_eq!(row["timeouts"], 0, "{row}");

    // Counts the expiries recorded on a one-shot, each of which is a retry.
    run_sql(
        &pool,
        format!(
            "CREATE SEQUENCE \"{s}\".retries;
             CREATE FUNCTION \"{s}\".retried() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM nextval('\"{s}\".retries'); RETURN NEW; END $$;
             CREATE TRIGGER retried AFTER UPDATE ON \"{s}\".scheduled_txns
               FOR EACH ROW WHEN (NEW.kind = 'oneshot' AND NEW.timeouts > OLD.timeouts)
               EXECUTE FUNCTION \"{s}\".retried()"
        ),
    )
    .await;
    shorten_write_bound(&db);
    let slow = add_job(&pool, &db, "oneshot", 1, &insert_n(1)).await;
    let row = wait_row(&pool, &db, "scheduled_txns", &slow, |r| {
        r["status"] == "error"
    })
    .await;
    assert!(
        row["last_error"].as_str().unwrap().contains("bound"),
        "{row}"
    );
    let retries: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM \"{s}\".retries"
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retries, 1);
    assert_eq!(items(&pool, &db, 1).await, 0);
}

#[tokio::test]
async fn an_interval_job_past_the_write_bound_goes_to_its_next_window() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = slow_insert_db(&state).await;
    shorten_write_bound(&db);
    let id = add_job(&pool, &db, "interval", 1, &insert_n(1)).await;
    let row = wait_row(&pool, &db, "scheduled_txns", &id, |r| {
        r["due_at"].as_i64() > Some(rtdb_server::db::now_ms() + HOUR / 2)
    })
    .await;
    assert_eq!(row["status"], "pending", "{row}");
    assert_eq!(row["timeouts"], 0, "{row}");
    assert_eq!(row["fired_count"], 0, "{row}");
    assert!(
        row["last_error"].as_str().unwrap().contains("bound"),
        "{row}"
    );
}

#[tokio::test]
async fn a_workflow_step_past_the_write_bound_spends_its_attempts() {
    let state = crate::common::test_state().await;
    let pool = state.pool.clone();
    let db = slow_insert_db(&state).await;
    rtdb_server::workflows::ensure_table(&pool, &db)
        .await
        .unwrap();
    let spec = serde_json::from_value(serde_json::json!({ "name": "slow", "steps": [ {
        "txn": insert_n(1), "retry": { "maxAttempts": 2, "initialRetryMs": 10 } } ] }))
    .unwrap();
    shorten_write_bound(&db);
    let id = rtdb_server::workflows::insert(&pool, &db, &spec, None)
        .await
        .unwrap();
    let row = wait_row(&pool, &db, "workflows", &id, |r| r["status"] == "failed").await;
    assert_eq!(row["step_outcomes"][0]["attempts"], 2, "{row}");
}

// r3-lifecycle-2-03: an interval job that is its database's only work fires at
// its own cadence, not once per scheduler poll. Fires one poll apart are at
// least 2 s apart, so two fires seen inside 1.5 s of each other prove it; the
// long ceiling only catches a hang.
#[tokio::test]
async fn lone_short_interval_job_fires_faster_than_the_scheduler_poll() {
    let pool = test_pool().await;
    let db = unique_db(&pool).await;
    let _schema = push_simple_schema(&pool, &db).await;
    let committers = Committers::new(
        pool.clone(),
        SubscriptionManager::new(),
        SchemaCache::new(),
        OpFeed::new(64, 32),
        Arc::new(ArcSwap::from_pointee(crate::common::test_hot())),
        Metrics::new(),
        CommitterConfig {
            quotas: Arc::new(quota::UsageCache::new()),
            audit_log_enabled: false,
            webhooks_enabled: false,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            quota_cache_ttl_secs: 60,
            idle_reclaim_secs: 0,
            instance_id: String::new(),
            multi_instance: false,
            forwarder: None,
            schema_gate: std::sync::Arc::new(rtdb_server::schema_gate::SchemaGate::new()),
        },
    );
    let txn = empty_txn();
    scheduler::insert(
        &pool,
        &db,
        "interval",
        1,
        &txn,
        None,
        Some(200),
        None,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    warm_up_committer(&committers, &db).await;

    // `(seen at, fired_count)` of the last change, and how many changes came
    // within 1.5 s of the one before.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut last: Option<(std::time::Instant, i64)> = None;
    let mut quick = 0;
    while quick < 5 {
        assert!(
            std::time::Instant::now() < deadline,
            "a 200 ms interval job fired at the poll cadence: {quick} quick fires, last {last:?}"
        );
        let fired = scheduler::list(&pool, &db).await.unwrap()[0].fired_count;
        let now = std::time::Instant::now();
        match last {
            Some((at, count)) if fired > count => {
                if now - at < Duration::from_millis(1500) {
                    quick += 1;
                }
                last = Some((now, fired));
            }
            None if fired > 0 => last = Some((now, fired)),
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
