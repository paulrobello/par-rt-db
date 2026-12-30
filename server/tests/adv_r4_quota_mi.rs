//! Regression tests from adversarial round 4 (build 0868f236): the quota /
//! multi-instance group. RT-121 (re-subscribe at the subs cap), RT-125 (the
//! subs cap is db-global under multi-instance via `rtdb.sub_registry`), and
//! RT-126 (the upload baseline measures fresh under multi-instance).
//! One module of the single server integration-test binary (see main.rs).

use std::sync::Arc;
use std::time::Duration;

use rtdb_server::config::HotConfig;
use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::{ClientMessage, ServerMessage};
use rtdb_server::quota::{SubRegistry, UsageCache};
use rtdb_server::schema::SchemaDef;

use crate::common::cluster::{Cluster, ReplicaId, WsClient, config_row_guard};
use crate::common::{admin_post, spawn_app, test_hot, test_state, wrap_test_db};
use rtdb_server::db::create_database;

const WAIT: Duration = Duration::from_secs(10);

fn items_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": { "items": {
            "fields": { "title": { "type": "string" } }
        }}
    }))
    .expect("valid schema")
}

fn items_query() -> rtdb_server::query::Query {
    serde_json::from_value(serde_json::json!({ "table": "items" })).expect("parse query")
}

async fn ws_next<F>(ws: &mut WsClient, within: Duration, mut pred: F) -> Option<ServerMessage>
where
    F: FnMut(&ServerMessage) -> bool,
{
    let deadline = std::time::Instant::now() + within;
    while std::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        match ws.recv_timeout(remaining).await {
            Some(msg) if pred(&msg) => return Some(msg),
            Some(_) => continue,
            None => return None,
        }
    }
    None
}

async fn ws_query_update(ws: &mut WsClient, query_id: &str) -> Option<serde_json::Value> {
    match ws_next(
        ws,
        WAIT,
        |m| matches!(m, ServerMessage::QueryUpdate { query_id: id, .. } if id == query_id),
    )
    .await
    {
        Some(ServerMessage::QueryUpdate { result, .. }) => Some(result),
        _ => None,
    }
}

async fn ws_subscribe_err(ws: &mut WsClient, query_id: &str) -> Option<ErrorCode> {
    match ws_next(
        ws,
        WAIT,
        |m| matches!(m, ServerMessage::SubscribeErr { query_id: id, .. } if id == query_id),
    )
    .await
    {
        Some(ServerMessage::SubscribeErr { error, .. }) => Some(error.code),
        _ => None,
    }
}

/// Send a subscribe and consume its initial snapshot.
async fn subscribe_and_snapshot(ws: &mut WsClient, query_id: &str) -> serde_json::Value {
    ws.send(&ClientMessage::Subscribe {
        query_id: query_id.to_string(),
        query: Box::new(items_query()),
    })
    .await;
    ws_query_update(ws, query_id)
        .await
        .unwrap_or_else(|| panic!("initial QueryUpdate for {query_id}"))
}

/// Set the subscription cap on both replicas' in-memory hot config.
fn pin_sub_cap(cluster: &Cluster, hot: &Arc<HotConfig>) {
    for id in [ReplicaId::A, ReplicaId::B] {
        cluster.replica(id).state.runtime.hot.store(Arc::clone(hot));
    }
}

/// RT-121: at `maxSubsPerDb`, re-subscribing a query id this connection
/// already holds replaces it in place — it adds no subscription, so it must
/// be admitted and answer `queryUpdate` (the old code refused it
/// `QUOTA_EXCEEDED` at the cap while the old subscription kept pushing).
#[tokio::test]
async fn resubscribe_of_held_query_id_is_admitted_at_the_sub_cap() -> anyhow::Result<()> {
    let state = test_state().await;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_subs_per_db: 2,
        ..test_hot()
    }));
    let addr = spawn_app(state.clone()).await;
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    admin_post(
        addr,
        "/admin/create-db",
        serde_json::json!({ "name": db.as_str() }),
    )
    .await;
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": items_schema() }),
    )
    .await;
    assert_eq!(r.status(), axum::http::StatusCode::OK, "push-schema");

    let tok: serde_json::Value = admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({ "db": db.as_str(), "name": "rt121" }),
    )
    .await
    .json()
    .await?;
    let token = tok["token"].as_str().expect("token").to_string();

    let mut ws = WsClient::connect(addr, db.as_str(), &token).await;
    subscribe_and_snapshot(&mut ws, "q0").await;
    subscribe_and_snapshot(&mut ws, "q1").await; // db is now at the cap of 2

    // Re-subscribe q0 with a narrowed query: replaces in place, must be
    // admitted at the cap.
    ws.send(&ClientMessage::Subscribe {
        query_id: "q0".to_string(),
        query: Box::new(
            serde_json::from_value(serde_json::json!({ "table": "items", "take": 1 }))
                .expect("parse query"),
        ),
    })
    .await;
    let updated = ws_query_update(&mut ws, "q0").await;
    assert!(
        updated.is_some(),
        "RT-121: re-subscribe of a held query id must be admitted at the cap"
    );
    let errs = ws_subscribe_err(&mut ws, "q0").await;
    assert!(errs.is_none(), "RT-121: re-subscribe must not be refused");
    Ok(())
}

/// RT-125, registry contract: `others_count` sums the OTHER instances' fresh
/// rows only — self rows excluded, stale (dead-instance) rows excluded.
#[tokio::test]
async fn sub_registry_sums_fresh_foreign_rows_only() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    create_database(&state.pool, db.as_str()).await?;
    let registry = SubRegistry::new();

    registry
        .publish(&state.pool, "inst-a", db.as_str(), 2)
        .await?;
    registry
        .publish(&state.pool, "inst-b", db.as_str(), 1)
        .await?;

    assert_eq!(
        registry
            .others_count(&state.pool, "inst-a", db.as_str())
            .await?,
        1,
        "inst-a must see only inst-b's row"
    );
    assert_eq!(
        registry
            .others_count(&state.pool, "inst-b", db.as_str())
            .await?,
        2,
        "inst-b must see only inst-a's row"
    );
    assert_eq!(
        registry
            .others_count(&state.pool, "inst-c", db.as_str())
            .await?,
        3,
        "a third instance sees both foreign rows"
    );

    // A dead instance's row (heartbeat long past the stale window) stops
    // counting.
    sqlx::query(
        "INSERT INTO rtdb.sub_registry (instance_id, db_name, subs, heartbeat_ms) \
         VALUES ('inst-dead', $1, 50, $2)",
    )
    .bind(db.as_str())
    .bind(rtdb_server::db::now_ms() - 3_600_000)
    .execute(&state.pool)
    .await?;
    assert_eq!(
        registry
            .others_count(&state.pool, "inst-c", db.as_str())
            .await?,
        3,
        "stale rows must be excluded from the global sum"
    );

    // Republishing overwrites in place (no duplicate rows).
    registry
        .publish(&state.pool, "inst-b", db.as_str(), 4)
        .await?;
    assert_eq!(
        registry
            .others_count(&state.pool, "inst-a", db.as_str())
            .await?,
        4,
        "publish must upsert, not append"
    );

    sqlx::query("DELETE FROM rtdb.sub_registry WHERE db_name = $1")
        .bind(db.as_str())
        .execute(&state.pool)
        .await?;
    Ok(())
}

/// RT-126, baseline contract: under multi-instance the upload baseline
/// measures fresh (a poisoned cache reading is ignored); single-instance
/// keeps the TTL-cached path.
#[tokio::test]
async fn upload_baseline_measures_fresh_under_multi_instance() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    create_database(&state.pool, db.as_str()).await?;
    let cache = UsageCache::new();

    // Single-instance: the cached reading is used (TTL path unchanged).
    cache.store(db.as_str(), 777);
    let baseline = cache
        .upload_baseline(&state.pool, db.as_str(), 60, false)
        .await?;
    assert_eq!(baseline, 777, "single-instance must keep the cached path");

    // Multi-instance: the fresh measure wins even though a (bogus) cached
    // reading exists.
    let fresh = UsageCache::measure(&state.pool, db.as_str()).await?;
    cache.store(db.as_str(), 999_999);
    let baseline = cache
        .upload_baseline(&state.pool, db.as_str(), 60, true)
        .await?;
    assert_ne!(baseline, 999_999, "MI baseline must ignore the stale cache");
    assert_eq!(baseline, fresh, "MI baseline must be the live measurement");
    Ok(())
}

/// RT-125, end-to-end: with `maxSubsPerDb = 2`, two replicas must admit two
/// subscriptions BETWEEN them (the cap is db-global), not two per replica.
#[tokio::test]
async fn sub_cap_is_global_across_replicas() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    // The cap lives only in these two replicas' memory, and a multi-instance
    // replica reloads the shared `rtdb_config` row on every OTHER instance's
    // patch, which replaces the cap with that patcher's value (0 in the
    // default test config). Holding the row guard keeps every other test's
    // patch out of the rest of this test.
    let _row = config_row_guard().await;
    let hot = Arc::new(HotConfig {
        max_subs_per_db: 2,
        ..test_hot()
    });
    pin_sub_cap(&cluster, &hot);

    let mut ws_a = cluster.ws(ReplicaId::A).await;
    subscribe_and_snapshot(&mut ws_a, "a0").await;
    subscribe_and_snapshot(&mut ws_a, "a1").await;
    // A is at the global cap. A reload notified before the guard was taken
    // can still land after a store, so the cap is pinned again right before
    // each refusal asserted here.
    pin_sub_cap(&cluster, &hot);
    ws_a.send(&ClientMessage::Subscribe {
        query_id: "a2".to_string(),
        query: Box::new(items_query()),
    })
    .await;
    let err = ws_subscribe_err(&mut ws_a, "a2")
        .await
        .expect("a2 must be refused at the global cap");
    assert_eq!(err, ErrorCode::QuotaExceeded, "refusal code");

    // B's socket carries none of the db's subscriptions, yet the next
    // subscribe there must still be refused: A's two count against the
    // db-global cap. A republishes its registry row only after registering
    // the subscription, which is after the snapshot went out, so a1's
    // snapshot arriving does not mean the row reads 2 yet: wait for the row
    // B's check reads (within WAIT only the post-register publish can raise
    // it; the heartbeat ticks every 60 s).
    let b = cluster.replica(ReplicaId::B);
    let registry = SubRegistry::new();
    let visible = crate::common::wait_until(WAIT, || async {
        registry
            .others_count(&b.state.pool, &b.instance_id, cluster.db.as_str())
            .await
            .map(|n| n == 2)
            .unwrap_or(false)
    })
    .await;
    assert!(
        visible,
        "A's registry row must show its two subscriptions before B checks the cap"
    );
    pin_sub_cap(&cluster, &hot);
    assert_eq!(
        b.state.runtime.hot.load().max_subs_per_db,
        2,
        "replica B must still enforce the cap when it checks"
    );
    let mut ws_b = cluster.ws(ReplicaId::B).await;
    ws_b.send(&ClientMessage::Subscribe {
        query_id: "b0".to_string(),
        query: Box::new(items_query()),
    })
    .await;
    let err = ws_subscribe_err(&mut ws_b, "b0")
        .await
        .expect("b0 must be refused by the db-global cap");
    assert_eq!(err, ErrorCode::QuotaExceeded, "refusal code");
    cluster.shutdown().await;
    Ok(())
}

/// A multi-instance replica whose heartbeat interval is one second.
async fn fast_beat_replica() -> Arc<rtdb_server::AppState> {
    let pool = crate::common::cluster::shared_pool().await;
    let mut cfg = crate::common::test_config();
    cfg.multi_instance.enabled = true;
    cfg.multi_instance.instance_id = Some(crate::common::unique_instance_id(&format!(
        "fast-beat-{}",
        uuid::Uuid::now_v7().simple()
    )));
    cfg.quota_cache_ttl_secs = 1;
    rtdb_server::AppState::new(pool, cfg, test_hot())
}

async fn registry_row(pool: &sqlx::PgPool, instance_id: &str, db: &str) -> Option<(i32, i64)> {
    sqlx::query_as(
        "SELECT subs, heartbeat_ms FROM rtdb.sub_registry \
         WHERE instance_id = $1 AND db_name = $2",
    )
    .bind(instance_id)
    .bind(db)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
}

/// Ages the row past the stale window, then waits for a beat to refresh it
/// with `subs` subscriptions.
async fn beats_again(pool: &sqlx::PgPool, instance_id: &str, db: &str, subs: i32) -> bool {
    let old = rtdb_server::db::now_ms() - 3_600_000;
    sqlx::query(
        "UPDATE rtdb.sub_registry SET heartbeat_ms = $3 \
         WHERE instance_id = $1 AND db_name = $2",
    )
    .bind(instance_id)
    .bind(db)
    .bind(old)
    .execute(pool)
    .await
    .expect("age the registry row");
    crate::common::wait_until(Duration::from_secs(60), || async {
        registry_row(pool, instance_id, db)
            .await
            .is_some_and(|(n, at)| n == subs && at > old + 1_800_000)
    })
    .await
}

/// A replica that does not own the database keeps its subscription count
/// fresh in the registry, including a count that fell to zero.
#[tokio::test]
async fn shadow_replica_keeps_heartbeating_its_sub_count() -> anyhow::Result<()> {
    let mut cluster = Cluster::two(items_schema()).await;
    let db = cluster.db.as_str().to_string();
    let shadow = fast_beat_replica().await;
    let _background = crate::common::background_guard(&shadow);
    let instance = shadow.config.multi_instance.instance_id.clone().unwrap();
    let addr = spawn_app(shadow.clone()).await;
    let tok: serde_json::Value = admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({ "db": db, "name": "shadow" }),
    )
    .await
    .json()
    .await?;
    let mut ws = WsClient::connect(addr, &db, tok["token"].as_str().unwrap()).await;
    subscribe_and_snapshot(&mut ws, "q").await;
    assert!(!shadow.realtime.committers.is_owner(&db).await);

    let listed = crate::common::wait_until(Duration::from_secs(60), || async {
        registry_row(&shadow.pool, &instance, &db)
            .await
            .is_some_and(|(n, _)| n == 1)
    })
    .await;
    assert!(listed, "the shadow never published its subscription count");
    assert!(
        beats_again(&shadow.pool, &instance, &db, 1).await,
        "the shadow's row was not refreshed"
    );

    ws.send(&ClientMessage::Unsubscribe {
        query_id: "q".to_string(),
    })
    .await;
    assert!(
        beats_again(&shadow.pool, &instance, &db, 0).await,
        "a count that fell to zero was not published"
    );
    cluster.shutdown().await;
    Ok(())
}

/// A clean stop removes this process's registry rows, so its successor does
/// not count them against the subscription cap for the stale window.
#[tokio::test]
async fn graceful_shutdown_removes_the_instances_registry_rows() -> anyhow::Result<()> {
    let state = fast_beat_replica().await;
    let _background = crate::common::background_guard(&state);
    let instance = state.config.multi_instance.instance_id.clone().unwrap();
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    SubRegistry::new()
        .publish(&state.pool, &instance, &db, 3)
        .await?;

    state.background.shutdown(Duration::from_secs(30)).await;

    assert_eq!(
        registry_row(&state.pool, &instance, &db).await,
        None,
        "the stopped instance left its row behind"
    );
    Ok(())
}
