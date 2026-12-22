//! Round-5 adversarial regressions: database deletion.

use crate::common::{
    connect_and_bootstrap_pooled, test_config, test_hot, test_pool, test_state_with_webhooks,
    wrap_test_db,
};
use rtdb_server::db;
use rtdb_server::error::ErrorCode;
use std::time::Duration;
use tokio::time::timeout;

fn unique_name() -> String {
    format!("t{}", uuid::Uuid::now_v7().simple())
}

/// RT-184: with no `rtdb.share_grants` table the drop must still take effect.
/// Runs in its own Postgres database, because share-grant tests create that
/// table in the shared one.
#[tokio::test]
async fn rt184_delete_takes_effect_without_share_grants_table() -> anyhow::Result<()> {
    let pg_db = unique_name();
    let base_url = test_config().database_url;
    let (server, _) = base_url
        .trim_end_matches('/')
        .rsplit_once('/')
        .expect("database url has a path");
    let base_pool = test_pool(&base_url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{pg_db}\"")))
        .execute(&base_pool)
        .await?;

    let result: anyhow::Result<()> = async {
        let pool = test_pool(&format!("{server}/{pg_db}")).await?;
        db::bootstrap(&pool).await?;
        let (absent,): (bool,) = sqlx::query_as("SELECT to_regclass('rtdb.share_grants') IS NULL")
            .fetch_one(&pool)
            .await?;
        assert!(absent, "fixture must not have a share grants table");

        let name = unique_name();
        db::create_database(&pool, &name).await?;
        db::drop_database(&pool, &name).await?;
        assert!(!db::database_exists(&pool, &name).await?);
        db::create_database(&pool, &name).await?;
        pool.close().await;
        Ok(())
    }
    .await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE \"{pg_db}\" WITH (FORCE)"
    )))
    .execute(&base_pool)
    .await?;
    result
}

/// RT-183: deleting a quiesced database answers at once and leaves other
/// databases' DDL unblocked.
#[tokio::test]
async fn rt183_delete_of_quiesced_database_conflicts_without_blocking() -> anyhow::Result<()> {
    // Generous bound: BOOTSTRAP_LOCK_KEY is shared with every parallel test,
    // and the regression waits forever.
    const BOUND: Duration = Duration::from_secs(30);
    let config = test_config();
    let pool = connect_and_bootstrap_pooled(&config.database_url, 4).await?;
    let state = rtdb_server::AppState::new(pool, config, test_hot());
    let name = unique_name();
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let generation = state.realtime.committers.quiesce(&db).await?;

    let err = timeout(BOUND, db::drop_database(&state.pool, &db))
        .await?
        .expect_err("quiesced database must not be dropped");
    assert_eq!(err.code, ErrorCode::Conflict);
    let err = timeout(BOUND, db::create_database(&state.pool, &db))
        .await?
        .expect_err("duplicate create must not wait on the quiesce lease");
    assert_eq!(err.code, ErrorCode::Conflict);
    let other = unique_name();
    timeout(BOUND, db::create_database(&state.pool, &other)).await??;
    let _other = wrap_test_db(other);

    state.realtime.committers.unquiesce(&db, generation).await?;
    Ok(())
}

/// RT-222: a deleted database takes its webhooks and queued deliveries along.
#[tokio::test]
async fn rt222_delete_removes_webhooks_and_deliveries() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let name = unique_name();
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);

    // Disabled and due far in the future, so no delivery worker claims it.
    let (webhook_id,): (i64,) = sqlx::query_as(
        "INSERT INTO rtdb.webhooks (db, url, events, created_at, enabled, secret) \
         VALUES ($1, 'http://127.0.0.1:1/', ARRAY['insert'], $2, FALSE, 's') RETURNING id",
    )
    .bind(db.as_str())
    .bind(db::now_ms())
    .fetch_one(&state.pool)
    .await?;
    sqlx::query(
        "INSERT INTO rtdb.webhook_deliveries (webhook_id, payload, next_attempt, status) \
         VALUES ($1, '{}'::jsonb, $2, 'pending')",
    )
    .bind(webhook_id)
    .bind(i64::MAX)
    .execute(&state.pool)
    .await?;

    db::drop_database(&state.pool, &db).await?;

    let (hooks,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb.webhooks WHERE db = $1")
        .bind(db.as_str())
        .fetch_one(&state.pool)
        .await?;
    let (deliveries,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM rtdb.webhook_deliveries WHERE webhook_id = $1")
            .bind(webhook_id)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!((hooks, deliveries), (0, 0));
    Ok(())
}
