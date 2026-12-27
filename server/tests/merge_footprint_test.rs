//! A merge starts no committer for a database where the anonymous user has
//! nothing to restamp, and still restamps every shape the committer arm
//! rewrites. Each case seeds through one state and merges from another, so the
//! merging process has no committer for the database beforehand.

use std::sync::Arc;
use std::time::Duration;

use crate::common::{
    TestDb, test_config, test_hot, test_pool, test_shared_pool, test_state, wrap_test_db,
};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl::{pg_schema, push_schema};
use rtdb_server::schema::SchemaDef;
use rtdb_server::test_databases::TestDatabases;
use rtdb_server::txn::{Step, Transaction};
use serde_json::{Value, json};

fn schema(table: Value) -> SchemaDef {
    serde_json::from_value(json!({ "tables": { "docs": table } })).expect("parse schema")
}

fn table(extra: Value) -> Value {
    let mut table = json!({
        "fields": {
            "title": {"type": "string"},
            "owner": {"type": "string"},
            "editors": {"type": "array", "element": {"type": "string"}}
        },
        "indexes": []
    });
    for (key, value) in extra.as_object().expect("object") {
        table[key] = value.clone();
    }
    table
}

async fn database(state: &Arc<AppState>, table: Value) -> anyhow::Result<TestDb> {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&state.pool, &db, schema(table)).await?;
    Ok(db)
}

fn insert(owner: &str, editors: &[&str]) -> Transaction {
    let doc = json!({ "title": "a", "owner": owner, "editors": editors });
    Transaction {
        steps: vec![Step::Insert {
            table: "docs".into(),
            doc: doc.as_object().expect("object").clone(),
        }],
    }
}

async fn write(state: &Arc<AppState>, db: &str, txn: Transaction) -> anyhow::Result<()> {
    state
        .realtime
        .committers
        .mutate(db, None, txn, PrincipalCtx::bypass())
        .await?;
    Ok(())
}

async fn users(pool: &sqlx::PgPool) -> anyhow::Result<(String, String)> {
    let id = uuid::Uuid::now_v7().simple().to_string();
    let (anon, real) = (format!("anon_{id}"), format!("real_{id}"));
    for (uid, is_anon) in [(&anon, true), (&real, false)] {
        sqlx::query(
            "INSERT INTO rtdb_auth.users (id, login, anonymous, created_at) \
             VALUES ($1, $1, $2, $3)",
        )
        .bind(uid)
        .bind(is_anon)
        .bind(db::now_ms())
        .execute(pool)
        .await?;
    }
    Ok((anon, real))
}

/// Rows of `docs` whose document mentions `uid` anywhere.
async fn mentions(pool: &sqlx::PgPool, db: &str, uid: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_docs\" WHERE strpos(doc::text, $1) > 0",
        pg_schema(db)
    )))
    .bind(uid)
    .fetch_one(pool)
    .await?)
}

#[tokio::test]
async fn a_database_with_nothing_of_the_anonymous_user_gets_no_committer() -> anyhow::Result<()> {
    let writer = test_state().await;
    let db = database(&writer, table(json!({"ownerField": "owner"}))).await?;
    write(&writer, &db, insert("someone_else", &[])).await?;
    // A storage table from before file ownership cannot be asked.
    let old = database(&writer, table(json!({"ownerField": "owner"}))).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"{}\".\"storage\" DROP COLUMN owner_id",
        pg_schema(&old)
    )))
    .execute(&writer.pool)
    .await?;
    let state = test_state().await;
    let (anon, real) = users(&state.pool).await?;

    let report = rtdb_server::merge::merge_users(&state, &anon, &real).await?;

    assert!(!state.realtime.committers.is_spawned(&db).await);
    let result = report.dbs.get(db.as_str()).expect("still reported");
    assert!(result.tables.is_empty() && result.conflicts.is_empty());
    assert!(state.realtime.committers.is_spawned(&old).await);
    assert!(report.anon_deleted);
    Ok(())
}

#[tokio::test]
async fn every_shape_the_merge_rewrites_is_still_found() -> anyhow::Result<()> {
    let writer = test_state().await;
    let (anon, real) = users(&writer.pool).await?;
    let cases = [
        (
            "indexed owner",
            json!({
                "indexes": [{"name": "by_owner", "fields": ["owner"]}], "ownerField": "owner"
            }),
            anon.as_str(),
            vec![],
        ),
        (
            "unindexed owner",
            json!({"ownerField": "owner"}),
            anon.as_str(),
            vec![],
        ),
        (
            "collaborators",
            json!({
                "ownerField": "owner", "collaboratorsField": "editors"
            }),
            "someone_else",
            vec![anon.as_str()],
        ),
        (
            "authorize",
            json!({"authorize": {"op": "or", "exprs": [
                {"op": "eq", "field": "title", "value": "public"},
                {"op": "contains", "field": "editors", "value": {"$user": true}}
            ]}}),
            "someone_else",
            vec![anon.as_str()],
        ),
        (
            "soft-deleted row",
            json!({"ownerField": "owner", "softDelete": true}),
            anon.as_str(),
            vec![],
        ),
    ];
    let mut dbs = Vec::new();
    for (name, extra, owner, editors) in cases {
        let db = database(&writer, table(extra)).await?;
        write(&writer, &db, insert(owner, &editors)).await?;
        if name == "soft-deleted row" {
            let id: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM \"{}\".\"t_docs\"",
                pg_schema(&db)
            )))
            .fetch_one(&writer.pool)
            .await?;
            let delete = Step::Delete {
                table: "docs".into(),
                id,
            };
            write(
                &writer,
                &db,
                Transaction {
                    steps: vec![delete],
                },
            )
            .await?;
        }
        dbs.push((name, db));
    }
    let files = database(&writer, table(json!({"ownerField": "owner"}))).await?;
    rtdb_server::storage::ensure_table(&writer.pool, &files).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{}\".\"storage\" (id, sha256, size, owner_id, created_at) \
         VALUES ('blob', 'x', 1, $1, 0)",
        pg_schema(&files)
    )))
    .bind(&anon)
    .execute(&writer.pool)
    .await?;

    let state = test_state().await;
    let report = rtdb_server::merge::merge_users(&state, &anon, &real).await?;

    for (name, db) in &dbs {
        assert_eq!(mentions(&state.pool, db, &anon).await?, 0, "{name}");
        assert_eq!(mentions(&state.pool, db, &real).await?, 1, "{name}");
        assert_eq!(
            report.dbs[db.as_str()].tables.get("docs"),
            Some(&1),
            "{name}"
        );
    }
    assert_eq!(report.storage_repointed, 1);
    assert!(
        state.realtime.committers.is_spawned(&files).await,
        "files go through the committer"
    );
    Ok(())
}

/// The write has not committed when the merge looks for rows, so only the
/// merge request queued behind it can see it.
#[tokio::test]
async fn a_write_queued_in_a_running_committer_is_still_restamped() -> anyhow::Result<()> {
    let url = test_config().database_url;
    let pool = test_shared_pool(&url, 4).await?;
    let state = AppState::new(pool, test_config(), test_hot());
    let db = database(&state, table(json!({"ownerField": "owner"}))).await?;
    write(&state, &db, insert("someone_else", &[])).await?;
    let (anon, real) = users(&state.pool).await?;
    let relation = format!("\"{}\".\"t_docs\"", pg_schema(&db));
    let blocker_pool = test_pool(&test_config().database_url).await?;
    let mut blocker = blocker_pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {relation} IN EXCLUSIVE MODE"
    )))
    .execute(&mut *blocker)
    .await?;

    let queued = tokio::spawn({
        let (state, db, anon) = (state.clone(), db.to_string(), anon.clone());
        async move { write(&state, &db, insert(&anon, &[])).await }
    });
    let blocked = crate::common::wait_until(Duration::from_secs(10), || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE NOT granted AND relation = to_regclass($1))",
        )
        .bind(&relation)
        .fetch_one(&state.pool)
        .await
        .unwrap_or(false)
    })
    .await;
    assert!(blocked, "the write must be in flight");
    let merge = tokio::spawn({
        let (state, anon, real) = (state.clone(), anon.clone(), real.clone());
        async move { rtdb_server::merge::merge_users(&state, &anon, &real).await }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    blocker.commit().await?;

    queued.await??;
    merge.await??;
    assert_eq!(mentions(&state.pool, &db, &anon).await?, 0);
    assert_eq!(mentions(&state.pool, &db, &real).await?, 1);
    Ok(())
}

/// Another replica's committer may hold queued writes too.
#[tokio::test]
async fn a_database_owned_by_another_replica_is_forwarded_to_it() -> anyhow::Result<()> {
    let replica = |id: &str| {
        let mut config = test_config();
        config.multi_instance.enabled = true;
        config.multi_instance.instance_id = Some(crate::common::unique_instance_id(id));
        config
    };
    let url = test_config().database_url;
    let owner = AppState::new(test_shared_pool(&url, 8).await?, replica("own"), test_hot());
    let other = AppState::new(
        test_shared_pool(&url, 8).await?,
        replica("merge"),
        test_hot(),
    );
    let db = database(&owner, table(json!({"ownerField": "owner"}))).await?;
    let idle = database(&owner, table(json!({"ownerField": "owner"}))).await?;
    write(&owner, &db, insert("someone_else", &[])).await?;
    let (anon, real) = users(&owner.pool).await?;

    rtdb_server::merge::merge_users(&other, &anon, &real).await?;

    assert!(other.realtime.committers.is_spawned(&db).await, "forwarded");
    assert!(!other.realtime.committers.is_spawned(&idle).await);
    Ok(())
}

/// Runs on its own Postgres database: the broken table stays registered.
#[tokio::test]
async fn a_failed_row_check_aborts_the_merge() -> anyhow::Result<()> {
    let pg_db = format!("t{}", uuid::Uuid::now_v7().simple());
    let mut config = test_config();
    let base_url = config.database_url.trim_end_matches('/').to_string();
    let server = &base_url[..base_url.rfind('/').expect("database url has a path")];
    let base_pool = test_pool(&base_url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{pg_db}\"")))
        .execute(&base_pool)
        .await?;
    let mut physical = TestDatabases::new(&base_url);
    physical.track(&pg_db);
    config.database_url = format!("{server}/{pg_db}");
    let pool = test_pool(&config.database_url).await?;
    db::bootstrap(&pool).await?;
    let state = AppState::new(pool, config, test_hot());
    let db = database(&state, table(json!({"ownerField": "owner"}))).await?;
    let (anon, real) = users(&state.pool).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"{}\".\"t_docs\" RENAME TO gone",
        pg_schema(&db)
    )))
    .execute(&state.pool)
    .await?;
    // The database lives in `pg_db`, which `physical` drops; no teardown here.
    let db = String::from(db);

    let outcome = rtdb_server::merge::merge_users(&state, &anon, &real).await;

    assert!(outcome.is_err(), "{db}: {outcome:?}");
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(left, 1, "the anonymous user stays for a retry");
    state.background.cancel();
    state.pool.close().await;
    Ok(())
}

/// A write can land behind the check in a database whose committer the merge
/// cannot see, which is also what a retired one looks like. Holding `z` stops
/// the check after it has already read `a`.
#[tokio::test]
async fn a_write_committed_behind_the_check_is_still_restamped() -> anyhow::Result<()> {
    let writer = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&writer.pool, &name).await?;
    let db = wrap_test_db(name);
    let owned = table(json!({"ownerField": "owner"}));
    let two = json!({ "tables": { "a": owned.clone(), "z": owned } });
    push_schema(&writer.pool, &db, serde_json::from_value(two)?).await?;
    let into_a = |owner: &str| {
        let mut txn = insert(owner, &[]);
        if let Some(Step::Insert { table, .. }) = txn.steps.first_mut() {
            *table = "a".into();
        }
        txn
    };
    write(&writer, &db, into_a("someone_else")).await?;
    let state = test_state().await;
    let (anon, real) = users(&writer.pool).await?;
    let relation = format!("\"{}\".\"t_z\"", pg_schema(&db));
    let blocker_pool = test_pool(&test_config().database_url).await?;
    let mut blocker = blocker_pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(&mut *blocker)
    .await?;

    let merge = tokio::spawn({
        let (state, anon, real) = (state.clone(), anon.clone(), real.clone());
        async move { rtdb_server::merge::merge_users(&state, &anon, &real).await }
    });
    let blocked = crate::common::wait_until(Duration::from_secs(8), || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE NOT granted AND relation = to_regclass($1))",
        )
        .bind(&relation)
        .fetch_one(&writer.pool)
        .await
        .unwrap_or(false)
    })
    .await;
    assert!(blocked, "the check must be waiting on z");
    write(&writer, &db, into_a(&anon)).await?;
    blocker.commit().await?;

    merge.await??;
    let left: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_a\" WHERE strpos(doc::text, $1) > 0",
        pg_schema(&db)
    )))
    .bind(&anon)
    .fetch_one(&writer.pool)
    .await?;
    assert_eq!(left, 0, "the late row must be restamped");
    Ok(())
}
