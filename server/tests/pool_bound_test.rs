//! ENH-032 test-harness regression: the connection ceiling of every
//! `AppState` test pool.
//!
//! The consolidated `main` binary runs 50+ test modules in ONE process, and
//! each test leaves its `AppState` (and its `PgPool`) alive in a detached
//! server task for the rest of the binary's life. With SQLx's default
//! `max_connections = 10` per pool, a full run accumulates enough detached
//! pools to exhaust the Postgres connection ceiling, surfacing as late-run
//! `PoolTimedOut` flakes. The fix — pinned here — is that every test pool is
//! built through `common::test_pool`/`common::test_shared_pool`, which bound
//! the ceiling explicitly instead of trusting the default. The bound must be
//! asserted, not assumed: a helper that silently reverts to
//! `PgPool::connect` (default ceiling 10) is exactly the regression this
//! file exists to catch.

use std::time::Duration;

use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db::create_database;
use rtdb_server::ddl::push_schema;
use rtdb_server::query::{Query, execute_query};
use rtdb_server::schema::SchemaDef;
use serde_json::json;

use crate::common::{test_config, test_pool, test_state, wrap_test_db};

#[tokio::test]
async fn test_state_pool_ceiling_is_one_connection() {
    let state = test_state().await;
    assert_eq!(
        state.pool.options().get_max_connections(),
        1,
        "test_state's pool must be constructed with max_connections = 1"
    );
}

#[tokio::test]
async fn concurrent_queries_on_test_state_pool_share_one_backend() {
    // Behavioral proof of the ceiling: 8 concurrent queries on one
    // test_state pool can only ever land on a single Postgres backend.
    let state = test_state().await;
    let pids: Vec<i32> =
        futures_util::future::join_all((0..8).map(|_| {
            sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(&state.pool)
        }))
        .await
        .into_iter()
        .map(|pid| pid.expect("pg_backend_pid query"))
        .collect();
    let distinct: std::collections::HashSet<_> = pids.iter().collect();
    assert_eq!(
        distinct.len(),
        1,
        "8 concurrent queries must share the single pooled backend, saw {distinct:?}"
    );
}

/// A read whose caller goes away gives its pool slot back at once, although
/// Postgres is still running (here: lock-waiting on) the statement.
#[tokio::test]
async fn an_abandoned_read_frees_its_pool_slot() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    create_database(&state.pool, &name).await?;
    let _db = wrap_test_db(name.clone());
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": { "docs": {
            "fields": {
                "body": { "type": "string" },
                "emb": { "type": "vector", "dimensions": 2 }
            },
            "indexes": [
                { "name": "by_text", "fields": ["body"], "search": true },
                { "name": "by_emb", "fields": ["emb"], "vector": { "dimensions": 2 } },
                { "name": "by_body", "fields": ["body"] }
            ]
        }}
    }))?;
    push_schema(&state.pool, &name, schema.clone()).await?;

    let admin = test_pool(&test_config().database_url).await?;
    let search = json!({"index": "by_text", "query": "w", "snippet": true});
    let vector = json!({"index": "by_emb", "vector": [1.0, 0.0], "limit": 5});
    let hybrid = json!({"query": "w", "vector": [1.0, 0.0], "limit": 5});
    let page = json!({"numItems": 1});
    let queries = [
        json!({"table": "docs", "search": search}),
        json!({"table": "docs", "search": search, "paginate": page}),
        json!({"table": "docs", "vectorSearch": vector}),
        json!({"table": "docs", "vectorSearch": vector, "paginate": page}),
        json!({"table": "docs", "hybridSearch": hybrid}),
        json!({"table": "docs", "count": true}),
        json!({"table": "docs", "index": "by_body", "distinct": true}),
        json!({"table": "docs", "index": "by_body", "aggregate": {"op": "min"}}),
        json!({"table": "docs", "index": "by_body", "aggregate": {"aggregates": {"n": "count"}}}),
        json!({"table": "docs", "index": "by_body", "aggregate": {"op": "count", "groupBy": true}}),
        json!({"table": "docs"}),
        json!({"table": "docs", "paginate": page}),
    ];
    for raw in queries {
        let query: Query = serde_json::from_value(raw.clone())?;
        let mut lock = admin.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE \"db_{name}\".\"t_docs\" IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *lock)
        .await?;
        let ctx = PrincipalCtx::bypass();
        {
            let read = execute_query(&state.pool, &name, &schema, &query, &ctx, false);
            tokio::pin!(read);
            let blocked = async {
                loop {
                    let waiting: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM pg_stat_activity \
                         WHERE wait_event_type = 'Lock' AND position($1 in query) > 0",
                    )
                    .bind(format!("db_{name}"))
                    .fetch_one(&mut *lock)
                    .await
                    .expect("pg_stat_activity");
                    if waiting > 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    sqlx::query("SELECT pg_stat_clear_snapshot()")
                        .execute(&mut *lock)
                        .await
                        .expect("clear snapshot");
                }
            };
            tokio::select! {
                done = &mut read => panic!("{raw} finished behind the lock: {done:?}"),
                () = blocked => {}
            }
        }
        // The lock is still held, so only abandoning the statement frees the slot.
        // The pool's acquire_timeout catches a slot that never comes back.
        let conn = state.pool.acquire().await;
        assert!(conn.is_ok(), "{raw} kept the pool slot");
        lock.rollback().await?;
    }
    Ok(())
}
