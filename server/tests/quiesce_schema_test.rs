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
use rtdb_server::error::ErrorCode;
use rtdb_server::snapshot;
use serde_json::{Value, json};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

pub(crate) fn v1() -> Value {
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

pub(crate) async fn post(
    addr: SocketAddr,
    path: &str,
    body: Value,
) -> anyhow::Result<(u16, Value)> {
    let resp = tokio::time::timeout(Duration::from_secs(30), admin_post(addr, path, body)).await?;
    let status = resp.status().as_u16();
    Ok((status, resp.json().await?))
}

pub(crate) async fn push(
    addr: SocketAddr,
    db: &str,
    schema: Value,
) -> anyhow::Result<(u16, Value)> {
    post(
        addr,
        "/admin/push-schema",
        json!({"db": db, "schema": schema}),
    )
    .await
}

pub(crate) fn assert_read_only((status, body): &(u16, Value)) {
    assert_eq!(*status, 409, "{body}");
    assert_eq!(body["code"], json!("READ_ONLY"), "{body}");
}

pub(crate) fn assert_ok((status, body): &(u16, Value)) {
    assert_eq!(*status, 200, "{body}");
}

/// A database at `v1` then `v2`, so schema history holds a version to restore.
pub(crate) async fn pushed_db(state: &Arc<AppState>, addr: SocketAddr) -> anyhow::Result<TestDb> {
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
    let meta: Option<Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT value FROM \"{schema}\".meta WHERE key = 'schema'"
    )))
    .fetch_optional(pool)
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

pub(crate) async fn mint(addr: SocketAddr, body: Value) -> anyhow::Result<String> {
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
pub(crate) async fn quiesce_while_queued<T: Send + 'static>(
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

/// A schema with a sequence-backed table that `v1` lacks.
fn numbered() -> Value {
    json!({"tables": {
        "items": {"fields": {"name": {"type": "string"}, "num": {"type": "int64"}},
                  "indexes": [], "autoIncrementField": "num"},
    }})
}

fn snapshot_lines(schema: Value, names: &[&str]) -> Vec<String> {
    let numbered_items = schema["tables"]["items"]["fields"]["num"].is_object();
    let mut lines = vec![format!("{}\n", json!({"kind": "schema", "schema": schema}))];
    for name in names {
        let mut doc = json!({"name": name});
        if numbered_items {
            doc["num"] = json!("500");
        }
        lines.push(format!(
            "{}\n",
            json!({"kind": "doc", "table": "items", "id": name,
                   "doc": doc, "createdAt": 1, "version": 1})
        ));
    }
    lines
}

/// The database's rows, sequences and everything `snapshot` compares.
async fn import_footprint(pool: &sqlx::PgPool, db: &str) -> anyhow::Result<Value> {
    let sequences: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_array(sequencename, last_value) \
         ORDER BY sequencename), '[]') FROM pg_sequences WHERE schemaname = $1",
    )
    .bind(pg_schema(db))
    .fetch_one(pool)
    .await?;
    let mut footprint = snapshot(pool, db).await?;
    footprint["sequences"] = sequences;
    Ok(footprint)
}

pub(crate) async fn empty_db(state: &Arc<AppState>) -> anyhow::Result<TestDb> {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    Ok(wrap_test_db(name))
}

#[tokio::test]
async fn quiesced_database_refuses_import() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let bare = empty_db(&state).await?;
    let pushed = empty_db(&state).await?;
    assert_ok(&push(addr, &pushed, numbered()).await?);
    let body = snapshot_lines(numbered(), &["a"]).concat();

    for db in [&bare, &pushed] {
        let generation = state.realtime.committers.quiesce(db).await?;
        // `meta` and the change log are all a bare database has to compare.
        let before = import_footprint(&state.pool, db).await;
        let resp = tokio::time::timeout(
            Duration::from_secs(30),
            crate::common::admin_post_raw(addr, &format!("/admin/import-db?db={db}"), body.clone()),
        )
        .await?;
        let status = resp.status().as_u16();
        assert_read_only(&(status, resp.json().await?));
        if let Ok(before) = before {
            assert_eq!(import_footprint(&state.pool, db).await?, before);
        }
        state.realtime.committers.unquiesce(db, generation).await?;
    }
    Ok(())
}

/// The body stream itself quiesces the database after the schema and the first
/// document have been consumed, so the quiesce lands mid-import every time.
/// The import runs on the state's one-connection pool.
#[tokio::test]
async fn quiesce_during_import_leaves_the_database_as_it_was() -> anyhow::Result<()> {
    let state = test_state().await;
    let other = connect_and_bootstrap(&test_config().database_url).await?;

    let cases = [
        (None, false),
        (Some(v1()), false),
        (Some(v1()), true),
        // A sequence that exists before the import: `setval` is not rolled back.
        (Some(numbered()), false),
    ];
    for (pushed, release) in cases {
        let db = empty_db(&state).await?;
        let incoming = match &pushed {
            Some(schema) if *schema == v1() => v2(),
            _ => numbered(),
        };
        if let Some(schema) = &pushed {
            let addr = spawn_app(state.clone()).await;
            assert_ok(&push(addr, &db, schema.clone()).await?);
        } else {
            // A first history row creates the table `snapshot` counts.
            rtdb_server::schema_history::capture(
                &state.pool,
                &db,
                "push",
                None,
                &serde_json::from_value(json!({"tables": {}}))?,
            )
            .await?;
        }
        let before = import_footprint(&state.pool, &db).await?;
        let lines = snapshot_lines(incoming, &["a", "b"]);
        let (pool, name) = (other.clone(), db.to_string());
        let body = futures::stream::unfold(0, move |at| {
            let (pool, name, line) = (pool.clone(), name.clone(), lines.get(at).cloned());
            async move {
                if at == 2 {
                    let generation = db::quiesce_database(&pool, &name)
                        .await
                        .expect("quiesce")
                        .expect("registered");
                    if release {
                        assert!(
                            db::clear_quiesce(&pool, &name, generation)
                                .await
                                .expect("clear")
                        );
                    }
                }
                line.map(|line| (Ok::<_, String>(line), at + 1))
            }
        });
        let mut reader = snapshot::jsonl_lines(Box::pin(body));

        let err = tokio::time::timeout(
            Duration::from_secs(30),
            snapshot::import_lines(&state.pool, &db, &mut reader, &Default::default()),
        )
        .await?
        .expect_err("an import overtaken by a quiesce must fail");
        assert_eq!(err.code, ErrorCode::ReadOnly, "{err:?}");
        assert_eq!(
            import_footprint(&state.pool, &db).await?,
            before,
            "pushed={pushed:?} release={release}"
        );
    }
    Ok(())
}

/// Waits until some backend waits on a lock inside a statement like `pattern`.
async fn wait_for_lock_wait(pool: &sqlx::PgPool, pattern: &str) -> anyhow::Result<()> {
    for _ in 0..3000 {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity \
             WHERE wait_event_type = 'Lock' AND query LIKE $1)",
        )
        .bind(pattern)
        .fetch_one(pool)
        .await?;
        if blocked {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    anyhow::bail!("no backend waits on a lock in {pattern}")
}

/// A committer write takes the quiesce key and then needs the `change_head`
/// row the replaying import already holds, so the import must not wait for the
/// key.
#[tokio::test]
async fn import_and_a_concurrent_write_do_not_deadlock() -> anyhow::Result<()> {
    let state = test_state().await;
    let writer = test_state().await;
    let pool = connect_and_bootstrap(&test_config().database_url).await?;
    let db = empty_db(&state).await?;
    let addr = spawn_app(state.clone()).await;
    assert_ok(&push(addr, &db, v1()).await?);
    let token = mint(addr, json!({"db": db, "name": "all"})).await?;
    let writer_addr = spawn_app(writer.clone()).await;
    // A committer starting mid-import would block in its own table ensures,
    // before it takes the quiesce key.
    insert_item(writer_addr, &db, &token, "warm").await?;
    let items = format!("\"{}\".\"t_items\"", pg_schema(&db));
    sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {items}")))
        .execute(&pool)
        .await?;

    // An uncommitted row under the last document's id stops the replay past
    // one stamp flush, so the import holds `change_head`.
    let holder_pool = connect_and_bootstrap(&test_config().database_url).await?;
    let mut holder = holder_pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {items} (id, doc, created_at) VALUES ('d1000', '{{}}', 1)"
    )))
    .execute(&mut *holder)
    .await?;

    let names: Vec<String> = (0..1001).map(|n| format!("d{n}")).collect();
    let lines = snapshot_lines(v1(), &names.iter().map(String::as_str).collect::<Vec<_>>());
    let mut reader = snapshot::jsonl_lines(futures::stream::iter(
        lines.into_iter().map(Ok::<_, String>),
    ));
    let (import_pool, name) = (state.pool.clone(), db.to_string());
    let importing = tokio::spawn(async move {
        snapshot::import_lines(&import_pool, &name, &mut reader, &Default::default()).await
    });
    wait_for_lock_wait(&pool, &format!("INSERT INTO%{}%t_items%", &*db)).await?;

    let name = db.to_string();
    let write = tokio::spawn(async move { insert_item(writer_addr, &name, &token, "w").await });
    wait_for_lock_wait(&pool, &format!("UPDATE%{}%change_head%", &*db)).await?;
    holder.rollback().await?;

    let imported = tokio::time::timeout(Duration::from_secs(60), importing).await??;
    tokio::time::timeout(Duration::from_secs(60), write).await???;
    let err = imported.expect_err("the write holds the quiesce key the import needs");
    assert_eq!(err.code, ErrorCode::Conflict, "{err:?}");
    Ok(())
}

/// Whether the table an import would alter can still be share-locked.
async fn can_share_lock(pool: &sqlx::PgPool, db: &str) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let locked = sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE \"{}\".\"t_items\" IN ACCESS SHARE MODE NOWAIT",
        pg_schema(db)
    )))
    .execute(&mut *tx)
    .await
    .is_ok();
    tx.rollback().await?;
    Ok(locked)
}

#[tokio::test]
async fn a_stalled_import_body_locks_no_table_and_ends() -> anyhow::Result<()> {
    let state = test_state().await;
    let other = connect_and_bootstrap(&test_config().database_url).await?;
    let db = empty_db(&state).await?;
    let addr = spawn_app(state.clone()).await;
    assert_ok(&push(addr, &db, v1()).await?);
    let before = import_footprint(&other, &db).await?;

    // The schema line and one document, then nothing. `stalled` fires when the
    // import asks for what comes after them.
    let (at_stall, stalled) = tokio::sync::oneshot::channel();
    let body = futures::StreamExt::chain(
        futures::stream::iter(
            snapshot_lines(v2(), &["a"])
                .into_iter()
                .map(Ok::<_, String>),
        ),
        futures::StreamExt::flatten(futures::stream::once(async move {
            let _ = at_stall.send(());
            futures::stream::pending()
        })),
    );
    let mut reader =
        snapshot::jsonl_lines(Box::pin(body)).with_idle_timeout(Duration::from_secs(5));
    let (pool, name) = (state.pool.clone(), db.to_string());
    let importing = tokio::spawn(async move {
        snapshot::import_lines(&pool, &name, &mut reader, &Default::default()).await
    });
    stalled.await?;
    assert!(
        can_share_lock(&other, &db).await?,
        "a stalled body must not hold the table"
    );

    let err = tokio::time::timeout(Duration::from_secs(60), importing)
        .await??
        .expect_err("a stalled import must end");
    assert_eq!(err.code, ErrorCode::BadRequest, "{err:?}");
    assert_eq!(import_footprint(&other, &db).await?, before);
    Ok(())
}

#[tokio::test]
async fn a_dropped_import_connection_releases_its_transaction() -> anyhow::Result<()> {
    use tokio::io::AsyncWriteExt;

    let state = test_state().await;
    let other = connect_and_bootstrap(&test_config().database_url).await?;
    let db = empty_db(&state).await?;
    let addr = spawn_app(state.clone()).await;
    assert_ok(&push(addr, &db, v1()).await?);
    let before = import_footprint(&other, &db).await?;

    let sent = snapshot_lines(v2(), &["a"]).concat();
    // The state's pool holds one connection, so this backend is the one the
    // import runs on; other tests' imports share the server.
    let importer: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&state.pool)
        .await?;
    let mut socket = tokio::net::TcpStream::connect(addr).await?;
    let request = format!(
        "POST /admin/import-db?db={db} HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: Bearer {}\r\nContent-Length: {}\r\n\r\n{sent}",
        test_config().admin_key,
        sent.len() + 1000,
    );
    socket.write_all(request.as_bytes()).await?;
    let mut staging = false;
    for _ in 0..3000 {
        staging = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE \
             pid = $1 AND state = 'idle in transaction' \
             AND query LIKE 'CREATE TEMPORARY TABLE rtdb_import%')",
        )
        .bind(importer)
        .fetch_one(&other)
        .await?;
        if staging {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(staging, "the import never started receiving documents");
    assert!(can_share_lock(&other, &db).await?);

    drop(socket);
    // The state's pool holds one connection, so getting it proves the import
    // let go. Well inside the idle limit: only the disconnect can do that.
    tokio::time::timeout(Duration::from_secs(30), state.pool.acquire()).await??;
    assert_eq!(import_footprint(&other, &db).await?, before);
    Ok(())
}
