//! Adversarial round 8, RT-560: a purge is always audited, including on a
//! deployment that has never had auditing on.
//!
//! "Without the table" cannot be arranged on the shared test database, where
//! other tests write `rtdb.audit_log`. The test creates its own Postgres
//! database, removes the table there, and drops the database afterwards.

use std::sync::Arc;

use crate::common::{admin_post, connect_and_bootstrap_pooled, spawn_app, test_config, test_hot};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::Transaction;
use rtdb_server::{AppState, db};
use serde_json::{Value, json};

async fn audit_sources(pool: &sqlx::PgPool, db: &str) -> anyhow::Result<Vec<String>> {
    Ok(
        sqlx::query_scalar("SELECT source FROM rtdb.audit_log WHERE db = $1 ORDER BY id")
            .bind(db)
            .fetch_all(pool)
            .await?,
    )
}

/// Inserts a row and purges it, returning the database's audit rows.
async fn insert_then_purge(state: &Arc<AppState>) -> anyhow::Result<Vec<String>> {
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &db).await?;
    let schema: SchemaDef = serde_json::from_value(json!({"tables": {
        "logs": {"fields": {"k": {"type": "string"}}, "insertOnly": true}
    }}))?;
    state.realtime.committers.push_schema(&db, schema).await?;
    let txn: Transaction = serde_json::from_value(json!({"steps": [
        {"op": "insert", "table": "logs", "doc": {"k": "a"}}
    ]}))?;
    state
        .realtime
        .committers
        .mutate(&db, None, txn, PrincipalCtx::bypass())
        .await?;
    let addr = spawn_app(state.clone()).await;
    let path = format!("/admin/db/{db}/purge");
    let preview: Value = admin_post(addr, &path, json!({"table": "logs"}))
        .await
        .json()
        .await?;
    let resp = admin_post(
        addr,
        &path,
        json!({"table": "logs", "confirm": preview["confirmToken"]}),
    )
    .await;
    let status = resp.status().as_u16();
    let body: Value = resp.json().await?;
    assert_eq!((status, &body["deleted"]), (200, &json!(1)), "{body}");
    audit_sources(&state.pool, &db).await
}

#[tokio::test]
async fn rt560_a_purge_is_audited_with_auditing_off() -> anyhow::Result<()> {
    let base_url = test_config().database_url;
    let server = &base_url[..base_url.trim_end_matches('/').rfind('/').expect("path")];
    let pg_db = format!("t{}", uuid::Uuid::now_v7().simple());
    let base = crate::common::test_pool(&base_url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{pg_db}\"")))
        .execute(&base)
        .await?;

    let mut config = test_config();
    config.database_url = format!("{server}/{pg_db}");
    assert!(!config.audit_log_enabled);
    // Spawned so a failed assertion still reaches the DROP below.
    let outcome = tokio::spawn(async move {
        let pool = connect_and_bootstrap_pooled(&config.database_url, 8).await?;
        // A deployment bootstrapped by a build that skipped the table.
        sqlx::raw_sql(
            "DROP TABLE IF EXISTS rtdb.audit_log;
             DELETE FROM rtdb_auth.bootstrap_meta WHERE key LIKE '%audit_log%';",
        )
        .execute(&pool)
        .await?;
        db::bootstrap(&pool).await?;
        let state = AppState::new(pool.clone(), config.clone(), test_hot());
        // The insert is an ordinary write: auditing off records nothing.
        assert_eq!(insert_then_purge(&state).await?, ["purge"]);

        // The version is recorded but the table is gone.
        sqlx::query("DROP TABLE rtdb.audit_log")
            .execute(&pool)
            .await?;
        db::bootstrap(&pool).await?;
        assert_eq!(insert_then_purge(&state).await?, ["purge"]);
        state.background.cancel();
        pool.close().await;
        anyhow::Ok(())
    })
    .await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{pg_db}\" WITH (FORCE)"
    )))
    .execute(&base)
    .await?;
    outcome?
}
