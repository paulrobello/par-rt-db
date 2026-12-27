//! A quiesced database does not change underneath the operator: schema push,
//! migrate, schema restore and the change-log trim leave it alone.

use crate::common::{
    TestDb, admin_get, admin_post, connect_and_bootstrap, spawn_app, test_config, test_state,
    wrap_test_db,
};
use rtdb_server::AppState;
use rtdb_server::change_log;
use rtdb_server::db;
use rtdb_server::ddl::pg_schema;
use serde_json::{Value, json};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

fn v1() -> Value {
    json!({"tables": {
        "items": {"fields": {"name": {"type": "string"}}, "indexes": []},
    }})
}

/// `v1` plus an index on `items` and a second table.
fn v2() -> Value {
    json!({"tables": {
        "items": {"fields": {"name": {"type": "string"}},
                  "indexes": [{"name": "by_name", "fields": ["name"]}]},
        "orders": {"fields": {"amt": {"type": "number"}}, "indexes": []},
    }})
}

async fn post(addr: SocketAddr, path: &str, body: Value) -> anyhow::Result<(u16, Value)> {
    let resp = tokio::time::timeout(Duration::from_secs(30), admin_post(addr, path, body)).await?;
    let status = resp.status().as_u16();
    Ok((status, resp.json().await?))
}

async fn push(addr: SocketAddr, db: &str, schema: Value) -> anyhow::Result<(u16, Value)> {
    post(
        addr,
        "/admin/push-schema",
        json!({"db": db, "schema": schema}),
    )
    .await
}

fn assert_read_only((status, body): &(u16, Value)) {
    assert_eq!(*status, 409, "{body}");
    assert_eq!(body["code"], json!("READ_ONLY"), "{body}");
}

fn assert_ok((status, body): &(u16, Value)) {
    assert_eq!(*status, 200, "{body}");
}

/// A database at `v1` then `v2`, so schema history holds a version to restore.
async fn pushed_db(state: &Arc<AppState>, addr: SocketAddr) -> anyhow::Result<TestDb> {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    assert_ok(&push(addr, &db, v1()).await?);
    assert_ok(&push(addr, &db, v2()).await?);
    Ok(db)
}

/// Everything a schema operation can touch, as one comparable value.
async fn snapshot(pool: &sqlx::PgPool, db: &str) -> anyhow::Result<Value> {
    let schema = pg_schema(db);
    let columns: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_array(table_name, column_name, is_nullable) \
         ORDER BY table_name, column_name), '[]') \
         FROM information_schema.columns WHERE table_schema = $1",
    )
    .bind(&schema)
    .fetch_one(pool)
    .await?;
    let indexes: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(indexname ORDER BY indexname), '[]') \
         FROM pg_indexes WHERE schemaname = $1",
    )
    .bind(&schema)
    .fetch_one(pool)
    .await?;
    let meta: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT value FROM \"{schema}\".meta WHERE key = 'schema'"
    )))
    .fetch_one(pool)
    .await?;
    let history: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{schema}\".schema_history"
    )))
    .fetch_one(pool)
    .await?;
    let tokens: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(to_jsonb(t) - 'last_used_at' ORDER BY t.id), '[]') \
         FROM rtdb_auth.machine_tokens t WHERE db_name = $1",
    )
    .bind(db)
    .fetch_one(pool)
    .await?;
    let changes: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(jsonb_agg(seq ORDER BY seq), '[]') FROM \"{schema}\".changes"
    )))
    .fetch_one(pool)
    .await?;
    Ok(json!({"columns": columns, "indexes": indexes, "meta": meta,
              "history": history, "tokens": tokens, "changes": changes}))
}

async fn insert_item(addr: SocketAddr, db: &str, token: &str, name: &str) -> anyhow::Result<()> {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .bearer_auth(token)
        .json(&json!({"db": db, "txn": {"steps": [
            {"op": "insert", "table": "items", "doc": {"name": name}}]}}))
        .send()
        .await?;
    assert_eq!(resp.status().as_u16(), 200, "{}", resp.text().await?);
    Ok(())
}

async fn mint(addr: SocketAddr, body: Value) -> anyhow::Result<String> {
    let (status, body) = post(addr, "/admin/mint-token", body).await?;
    assert_eq!(status, 200, "{body}");
    body["token"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("no token in {body}"))
}

#[tokio::test]
async fn quiesced_database_refuses_schema_push() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let mut wider = v2();
    wider["tables"]["extra"] = json!({"fields": {"a": {"type": "string"}}, "indexes": []});

    let generation = state.realtime.committers.quiesce(&db).await?;
    let before = snapshot(&state.pool, &db).await?;
    assert_read_only(&push(addr, &db, wider.clone()).await?);
    // Nothing to apply, so nothing to refuse.
    assert_ok(&push(addr, &db, v2()).await?);
    let read = admin_get(addr, &format!("/admin/dbs/{db}/schema")).await;
    assert_eq!(read.status().as_u16(), 200);
    assert_eq!(snapshot(&state.pool, &db).await?, before);

    state.realtime.committers.unquiesce(&db, generation).await?;
    assert_ok(&push(addr, &db, wider).await?);
    Ok(())
}

#[tokio::test]
async fn quiesced_database_refuses_migrate_but_previews_it() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let token = mint(
        addr,
        json!({"db": db, "name": "scoped", "tables": ["items"],
               "insertValues": {"items": {"field": "name", "values": ["a"]}}}),
    )
    .await?;
    insert_item(addr, &db, &token, "a").await?;
    let path = format!("/admin/db/{db}/migrate");
    let directives = json!([
        {"op": "renameTable", "from": "items", "to": "things"},
    ]);

    let generation = state.realtime.committers.quiesce(&db).await?;
    let before = snapshot(&state.pool, &db).await?;
    assert_read_only(&post(addr, &path, json!({"directives": directives})).await?);
    let preview = post(
        addr,
        &path,
        json!({"directives": directives, "dryRun": true}),
    )
    .await?;
    assert_ok(&preview);
    assert_eq!(preview.1["applied"], json!(false));
    assert_eq!(snapshot(&state.pool, &db).await?, before);

    state.realtime.committers.unquiesce(&db, generation).await?;
    assert_ok(&post(addr, &path, json!({"directives": directives})).await?);
    assert_ne!(
        snapshot(&state.pool, &db).await?["tokens"],
        before["tokens"]
    );
    Ok(())
}

#[tokio::test]
async fn quiesced_database_refuses_schema_restore() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let history: Value = admin_get(addr, &format!("/admin/db/{db}/schema/history"))
        .await
        .json()
        .await?;
    let oldest = history["entries"]
        .as_array()
        .and_then(|entries| entries.last())
        .map(|entry| entry["version"].clone())
        .ok_or_else(|| anyhow::anyhow!("no history: {history}"))?;
    let token = mint(addr, json!({"db": db, "name": "all"})).await?;
    insert_item(addr, &db, &token, "a").await?;
    let path = format!("/admin/db/{db}/schema/restore");
    let body = json!({"version": oldest, "confirm": db});

    let generation = state.realtime.committers.quiesce(&db).await?;
    let before = snapshot(&state.pool, &db).await?;
    assert_read_only(&post(addr, &path, body.clone()).await?);
    assert_eq!(snapshot(&state.pool, &db).await?, before);

    state.realtime.committers.unquiesce(&db, generation).await?;
    assert_ok(&post(addr, &path, body).await?);
    Ok(())
}

#[tokio::test]
async fn quiesced_database_keeps_its_change_log() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let token = mint(addr, json!({"db": db, "name": "all"})).await?;
    for name in ["a", "b", "c"] {
        insert_item(addr, &db, &token, name).await?;
    }

    let generation = state.realtime.committers.quiesce(&db).await?;
    let before = snapshot(&state.pool, &db).await?;
    let trimmed = tokio::time::timeout(
        Duration::from_secs(30),
        change_log::trim_expired(&state.pool, &db, 1),
    )
    .await??;
    assert_eq!(trimmed, 0);
    assert_eq!(snapshot(&state.pool, &db).await?, before);

    state.realtime.committers.unquiesce(&db, generation).await?;
    assert_eq!(change_log::trim_expired(&state.pool, &db, 1).await?, 2);
    Ok(())
}

#[tokio::test]
async fn trim_deletes_a_backlog_larger_than_one_batch() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let schema = pg_schema(&db);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".changes (seq, table_name, doc_id, kind, ts) \
         SELECT n, 'items', 'x', 'delete', 0 FROM generate_series(1, 10050) AS n"
    )))
    .execute(&state.pool)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{schema}\".change_head SET seq = 10050"
    )))
    .execute(&state.pool)
    .await?;
    assert_eq!(change_log::trim_expired(&state.pool, &db, 1).await?, 10049);
    Ok(())
}

/// Quiesces `db` while `operation` waits for the quiesce key inside its
/// transaction, after it passed admission. The test holds the key to park it
/// there, and drives Postgres through `pool` because the app pool has one
/// connection. Returns the operation's output and the quiesce generation.
async fn quiesce_while_queued<T: Send + 'static>(
    pool: &sqlx::PgPool,
    db: &str,
    operation: impl Future<Output = T> + Send + 'static,
) -> anyhow::Result<(T, i64)> {
    let lease = db::acquire_quiesce_lock(pool, db).await?;
    let running = tokio::spawn(operation);
    let mut queued = false;
    for _ in 0..200 {
        queued = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
             AND ((classid::bigint << 32) | objid::bigint) = $1)",
        )
        .bind(db::quiesce_key(db))
        .fetch_one(pool)
        .await?;
        if queued || running.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(queued, "the operation never waited for the quiesce key");
    let generation = db::quiesce_database(pool, db)
        .await?
        .ok_or_else(|| anyhow::anyhow!("database is not registered"))?;
    db::release_quiesce_lock(lease, db).await?;
    Ok((running.await?, generation))
}

#[tokio::test]
async fn quiesce_between_admission_and_commit_refuses_schema_operations() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let pool = connect_and_bootstrap(&test_config().database_url).await?;
    let history: Value = admin_get(addr, &format!("/admin/db/{db}/schema/history"))
        .await
        .json()
        .await?;
    let oldest = history["entries"]
        .as_array()
        .and_then(|entries| entries.last())
        .map(|entry| entry["version"].clone())
        .ok_or_else(|| anyhow::anyhow!("no history: {history}"))?;
    let mut wider = v2();
    wider["tables"]["extra"] = json!({"fields": {"a": {"type": "string"}}, "indexes": []});
    let operations = [
        (
            "/admin/push-schema".to_string(),
            json!({"db": db, "schema": wider}),
        ),
        (
            format!("/admin/db/{db}/migrate"),
            json!({"directives": [{"op": "renameTable", "from": "items", "to": "things"}]}),
        ),
        (
            format!("/admin/db/{db}/schema/restore"),
            json!({"version": oldest, "confirm": db}),
        ),
    ];

    for (path, body) in operations {
        let before = snapshot(&pool, &db).await?;
        let request = {
            let path = path.clone();
            async move { post(addr, &path, body).await }
        };
        let (response, generation) = quiesce_while_queued(&pool, &db, request).await?;
        assert_read_only(&response?);
        assert_eq!(snapshot(&pool, &db).await?, before, "{path}");
        assert!(db::clear_quiesce(&pool, &db, generation).await?);
    }
    Ok(())
}

#[tokio::test]
async fn quiesce_between_admission_and_commit_keeps_the_change_log() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(&state, addr).await?;
    let pool = connect_and_bootstrap(&test_config().database_url).await?;
    let token = mint(addr, json!({"db": db, "name": "all"})).await?;
    for name in ["a", "b", "c"] {
        insert_item(addr, &db, &token, name).await?;
    }
    let before = snapshot(&pool, &db).await?;

    let trim = {
        let (pool, name) = (state.pool.clone(), db.to_string());
        async move { change_log::trim_expired(&pool, &name, 1).await }
    };
    let (trimmed, generation) = quiesce_while_queued(&pool, &db, trim).await?;
    assert_eq!(trimmed?, 0);
    assert_eq!(snapshot(&pool, &db).await?, before);
    assert!(db::clear_quiesce(&pool, &db, generation).await?);
    Ok(())
}
