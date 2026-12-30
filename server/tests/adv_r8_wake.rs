//! Adversarial round 8, RT-670: the dormant-database sweep. Due background
//! work must run without any client request spawning the database's tasks.

use std::sync::Arc;
use std::time::Duration;

use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::{Step, Transaction};
use rtdb_server::{AppState, ddl, scheduler, workflows};
use sqlx::AssertSqlSafe;

use crate::common::cluster::{Cluster, ReplicaId};
use crate::common::{
    TestDb, connect_and_bootstrap_pooled, fresh_db, test_config, test_hot, wait_until, wrap_test_db,
};

const PROJECT: &str =
    r#"{"name":"W","description":null,"status":"active","tags":[],"updatedAt":1.0}"#;

/// A process that has spawned nothing yet, which is what a restart leaves.
async fn booted() -> Arc<AppState> {
    let pool = connect_and_bootstrap_pooled(&test_config().database_url, 8)
        .await
        .expect("connect test postgres");
    AppState::new(pool, test_config(), test_hot())
}

async fn bare_db(state: &Arc<AppState>) -> TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create database");
    wrap_test_db(name)
}

fn insert_project() -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: "projects".into(),
            doc: serde_json::from_str(PROJECT).expect("project doc"),
        }],
    }
}

async fn schedule(state: &Arc<AppState>, db: &str, due_at: i64, external: bool) -> String {
    scheduler::ensure_table(&state.pool, db)
        .await
        .expect("ensure scheduler");
    scheduler::insert(
        &state.pool,
        db,
        "oneshot",
        due_at,
        &insert_project(),
        None,
        None,
        None,
        external,
        None,
        None,
    )
    .await
    .expect("schedule")
}

async fn sql(state: &Arc<AppState>, statement: String) {
    sqlx::query(AssertSqlSafe(statement))
        .execute(&state.pool)
        .await
        .expect("statement");
}

async fn projects(state: &Arc<AppState>, db: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{}\".\"{}\"",
        ddl::pg_schema(db),
        ddl::pg_table("projects")
    )))
    .fetch_one(&state.pool)
    .await
    .expect("count projects")
}

async fn has_table(state: &Arc<AppState>, db: &str, table: &str) -> bool {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("\"{}\".{table}", ddl::pg_schema(db)))
        .fetch_one(&state.pool)
        .await
        .expect("to_regclass")
}

async fn wake(state: &Arc<AppState>, dbs: &[&TestDb]) -> usize {
    let names: Vec<String> = dbs.iter().map(|db| db.as_str().to_string()).collect();
    state.realtime.committers.wake_dormant(&names).await
}

async fn wait_projects(state: &Arc<AppState>, db: &str, want: i64) -> bool {
    wait_until(Duration::from_secs(15), || async {
        projects(state, db).await == want
    })
    .await
}

#[tokio::test]
async fn rt670_due_and_orphaned_jobs_run_after_a_restart() {
    let before = booted().await;
    let db = fresh_db(&before).await;
    schedule(&before, &db, 1, false).await;
    let orphan = schedule(&before, &db, 1, false).await;
    sql(
        &before,
        format!(
            "UPDATE \"{}\".scheduled_txns SET status = 'running' WHERE id = '{orphan}'",
            ddl::pg_schema(&db)
        ),
    )
    .await;

    let after = booted().await;
    assert_eq!(wake(&after, &[&db]).await, 1);
    assert!(wait_projects(&after, &db, 2).await, "both jobs must run");
}

#[tokio::test]
async fn rt670_database_without_internal_work_stays_cold() {
    let state = booted().await;
    let empty = bare_db(&state).await;
    let external = fresh_db(&state).await;
    schedule(&state, &external, 1, true).await;
    // A database from before these features has no side tables at all.
    for table in ["scheduled_txns", "workflows"] {
        sql(
            &state,
            format!(
                "DROP TABLE IF EXISTS \"{}\".{table}",
                ddl::pg_schema(&empty)
            ),
        )
        .await;
    }
    sql(
        &state,
        format!(
            "DROP TABLE IF EXISTS \"{}\".workflows",
            ddl::pg_schema(&external)
        ),
    )
    .await;

    assert_eq!(wake(&state, &[&empty, &external]).await, 0);
    let committers = &state.realtime.committers;
    assert!(!committers.is_spawned(&empty).await);
    assert!(!committers.is_spawned(&external).await);
    assert!(!has_table(&state, &empty, "scheduled_txns").await);
    assert!(!has_table(&state, &empty, "workflows").await);
    assert!(!has_table(&state, &external, "workflows").await);
}

#[tokio::test]
async fn rt670_broken_database_does_not_block_the_next() {
    let state = booted().await;
    let broken = fresh_db(&state).await;
    let healthy = fresh_db(&state).await;
    schedule(&state, &broken, 1, false).await;
    schedule(&state, &healthy, 1, false).await;
    sql(
        &state,
        format!(
            "ALTER TABLE \"{}\".scheduled_txns RENAME COLUMN status TO broken",
            ddl::pg_schema(&broken)
        ),
    )
    .await;

    assert_eq!(wake(&state, &[&broken, &healthy]).await, 1);
    assert!(wait_projects(&state, &healthy, 1).await);
}

#[tokio::test]
async fn rt670_quiesced_database_is_left_alone() {
    let state = booted().await;
    let db = fresh_db(&state).await;
    schedule(&state, &db, 1, false).await;
    sql(
        &state,
        format!(
            "UPDATE rtdb_auth.databases SET quiesced = TRUE WHERE name = '{}'",
            db.as_str()
        ),
    )
    .await;

    assert_eq!(wake(&state, &[&db]).await, 0);
    assert!(!state.realtime.committers.is_spawned(&db).await);
}

/// A database quiet since before external jobs existed has no `external`
/// column; it must still be found.
#[tokio::test]
async fn rt670_table_from_before_external_jobs_is_still_woken() {
    let state = booted().await;
    let db = fresh_db(&state).await;
    schedule(&state, &db, 1, false).await;
    sql(
        &state,
        format!(
            "ALTER TABLE \"{}\".scheduled_txns DROP COLUMN external",
            ddl::pg_schema(&db)
        ),
    )
    .await;

    assert_eq!(wake(&state, &[&db]).await, 1);
    assert!(wait_projects(&state, &db, 1).await);
}

fn schema() -> SchemaDef {
    serde_json::from_value(crate::common::kanban_schema_json()).expect("schema fixture")
}

async fn start_workflow(state: &Arc<AppState>, db: &str) {
    let spec = serde_json::from_value(serde_json::json!({
        "name": "wake",
        "steps": [{ "txn": { "steps": [{ "op": "insert", "table": "projects",
            "doc": serde_json::from_str::<serde_json::Value>(PROJECT).expect("doc") }] } }]
    }))
    .expect("spec");
    workflows::ensure_table(&state.pool, db)
        .await
        .expect("ensure workflows");
    workflows::insert(&state.pool, db, &spec, None)
        .await
        .expect("insert workflow");
}

async fn takeover_case(survivor_holds_shadow: bool) {
    let mut cluster = Cluster::two(schema()).await;
    let db = cluster.db.0.clone();
    let b = cluster.replica(ReplicaId::B).state.clone();
    let committers = &b.realtime.committers;
    if survivor_holds_shadow {
        cluster.mutate_http(ReplicaId::B, insert_project()).await;
        assert!(committers.is_spawned(&db).await);
    } else {
        committers.drop_db(&db).await;
    }
    let before = projects(&b, &db).await;
    cluster.kill(ReplicaId::A).await;
    start_workflow(&b, &db).await;

    let names = vec![db.clone()];
    let took_over = wait_until(Duration::from_secs(15), || async {
        committers.wake_dormant(&names).await;
        committers.is_owner(&db).await
    })
    .await;
    assert!(took_over, "the survivor must take the free lease");
    assert!(
        wait_projects(&b, &db, before + 1).await,
        "workflow must run"
    );
}

#[tokio::test]
async fn rt670_workflow_resumes_when_the_survivor_holds_a_shadow() {
    takeover_case(true).await;
}

#[tokio::test]
async fn rt670_workflow_resumes_when_the_survivor_has_no_entry() {
    takeover_case(false).await;
}

#[tokio::test]
async fn rt670_sweep_leaves_a_live_owner_alone() {
    let cluster = Cluster::two(schema()).await;
    let db = cluster.db.0.clone();
    let a = cluster.replica(ReplicaId::A).state.clone();
    let b = cluster.replica(ReplicaId::B).state.clone();
    schedule(&a, &db, i64::MAX / 2, false).await;
    let names = vec![db.clone()];

    b.realtime.committers.drop_db(&db).await;
    assert_eq!(b.realtime.committers.wake_dormant(&names).await, 0);
    assert!(!b.realtime.committers.is_spawned(&db).await);

    cluster.mutate_http(ReplicaId::B, insert_project()).await;
    assert_eq!(b.realtime.committers.wake_dormant(&names).await, 0);
    assert!(a.realtime.committers.is_owner(&db).await);
    assert!(!b.realtime.committers.is_owner(&db).await);
}

/// TTL expiry is a per-database task too. Only a row that is already expired
/// counts, so a `ttl` table does not keep its database spawned.
#[tokio::test]
async fn rt670_database_is_woken_only_for_an_expired_ttl_row() {
    let state = booted().await;
    let db = bare_db(&state).await;
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables": {"sessions": {
        "fields": { "expiresAt": { "type": "number" } },
        "indexes": [{ "name": "by_expiry", "fields": ["expiresAt"] }],
        "ttl": { "field": "expiresAt" }
    }}}))
    .expect("ttl schema");
    ddl::push_schema(&state.pool, &db, schema)
        .await
        .expect("push ttl schema");
    let insert = |id: &str, expires: f64| {
        format!(
            "INSERT INTO \"{}\".\"{}\" (id, doc, created_at, \"{}\")
             VALUES ('{id}', '{{\"expiresAt\": {expires}}}', 0, {expires})",
            ddl::pg_schema(&db),
            ddl::pg_table("sessions"),
            ddl::pg_col("expiresAt"),
        )
    };
    sql(&state, insert("later", 9e15)).await;
    assert_eq!(wake(&state, &[&db]).await, 0);

    sql(&state, insert("gone", 1.0)).await;
    assert_eq!(wake(&state, &[&db]).await, 1);
}

/// The sweep must not refresh a running database's idle clock.
#[tokio::test]
async fn rt670_sweep_does_not_keep_an_idle_database_from_being_reclaimed() {
    let mut config = test_config();
    config.db_idle_reclaim_secs = 1;
    let pool = connect_and_bootstrap_pooled(&config.database_url, 8)
        .await
        .expect("connect test postgres");
    let state = AppState::new(pool, config, test_hot());
    let db = fresh_db(&state).await;
    state
        .realtime
        .committers
        .mutate(&db, None, insert_project(), Default::default())
        .await
        .expect("mutate");

    // Woken far more often than the idle threshold: a sweep that refreshed the
    // clock would keep the database forever. The server's own reclaimer runs
    // too, so this looks at the outcome and not at which pass caused it.
    let reclaimed = wait_until(Duration::from_secs(60), || async {
        assert_eq!(wake(&state, &[&db]).await, 0);
        state.realtime.committers.reclaim_idle_once().await;
        !state.realtime.committers.is_spawned(&db).await
    })
    .await;
    assert!(reclaimed, "the wake sweep keeps an idle database alive");
}

/// A probe that is given up must not stay queued in Postgres holding its pool
/// connection while the table lock lasts.
#[tokio::test]
async fn a_probe_that_is_given_up_frees_its_connection() {
    let state = booted().await;
    let db = bare_db(&state).await;
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables": {"sessions": {
        "fields": { "expiresAt": { "type": "number" } },
        "indexes": [{ "name": "by_expiry", "fields": ["expiresAt"] }],
        "ttl": { "field": "expiresAt" }
    }}}))
    .expect("ttl schema");
    ddl::push_schema(&state.pool, &db, schema)
        .await
        .expect("push ttl schema");
    let relation = format!(
        "\"{}\".\"{}\"",
        ddl::pg_schema(&db),
        ddl::pg_table("sessions")
    );
    let mut blocker = state.pool.begin().await.expect("begin");
    sqlx::query(AssertSqlSafe(format!(
        "LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(&mut *blocker)
    .await
    .expect("lock");

    assert_eq!(wake(&state, &[&db]).await, 0);
    assert_eq!(wake(&state, &[&db]).await, 0);

    // An abandoned probe stays queued as long as the lock is held, so the long
    // ceiling only covers a busy machine.
    let freed = wait_until(Duration::from_secs(60), || async {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = $1::regclass",
        )
        .bind(&relation)
        .fetch_one(&state.pool)
        .await
        .expect("pg_locks");
        waiting == 0
    })
    .await;
    blocker.rollback().await.expect("release");
    assert!(freed, "abandoned probes still wait for the lock");
}
