//! FM-27 Task 2: the `RunMergeUsers` committer arm re-stamps principal-bearing
//! fields (ownerField / collaboratorsField / authorize `$user` fields) from the
//! anon uid to the real uid, bumps versions, fires subscription fan-out, and
//! reports unique-index conflicts instead of failing the merge.
//! Task 3: `merge::merge_users` orchestrates the per-db committer merges plus
//! storage owner swap, session re-point, and the guarded anon-row delete.

use crate::common::{TestDb, include_in_merges, test_state, wrap_test_db};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl::push_schema;
use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::ServerMessage;
use rtdb_server::schema::SchemaDef;
use rtdb_server::subs::next_conn_id;
use rtdb_server::test_databases::TestDatabases;
use rtdb_server::txn::{Step, Transaction};
use rtdb_server::ws::FrameRecvExt;
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// `docs` table with `ownerField`/`collaboratorsField` per-row auth and a
/// `by_owner` btree index. `unique_owner_title` swaps in a unique
/// `(owner, title)` index for the conflict test.
fn owned_schema(unique_owner_title: bool) -> SchemaDef {
    let index = if unique_owner_title {
        json!({"name": "by_owner_title", "fields": ["owner", "title"], "unique": true})
    } else {
        json!({"name": "by_owner", "fields": ["owner"]})
    };
    serde_json::from_value(json!({
        "tables": {
            "docs": {
                "fields": {
                    "title": {"type": "string"},
                    "owner": {"type": "string"},
                    "editors": {"type": "array", "element": {"type": "string"}}
                },
                "indexes": [index],
                "ownerField": "owner",
                "collaboratorsField": "editors"
            }
        }
    }))
    .expect("parse owned schema")
}

async fn owned_db(state: &Arc<AppState>, unique_owner_title: bool) -> anyhow::Result<TestDb> {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&state.pool, &db, owned_schema(unique_owner_title)).await?;
    Ok(db)
}

fn insert_doc(table: &str, doc: Value) -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: table.to_string(),
            doc: doc.as_object().expect("object doc").clone(),
        }],
    }
}

async fn count_sql(pool: &sqlx::PgPool, db: &str, where_sql: &str, bind: &str) -> i64 {
    let (n,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_docs\" WHERE {where_sql}",
        rtdb_server::ddl::pg_schema(db)
    )))
    .bind(bind)
    .fetch_one(pool)
    .await
    .expect("count docs");
    n
}

async fn owned_doc_count(pool: &sqlx::PgPool, db: &str, uid: &str) -> i64 {
    count_sql(pool, db, "\"doc\"->'owner' = to_jsonb($1::text)", uid).await
}

#[tokio::test]
async fn merge_users_restamps_owner_collaborators_and_bumps_version() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, false).await?;

    let anon = "user_anon_1";
    let real = "user_real_1";
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "a", "owner": anon, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "b", "owner": "user_other", "editors": [anon] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;

    let result = state
        .realtime
        .committers
        .merge_users(&db, anon, real)
        .await?;
    assert_eq!(result.tables.get("docs"), Some(&2));
    assert!(result.conflicts.is_empty());

    // Owner swapped on the anon-owned row only.
    assert_eq!(owned_doc_count(&state.pool, &db, real).await, 1);
    // Collaborator entry swapped on the other row.
    assert_eq!(
        count_sql(
            &state.pool,
            &db,
            "\"doc\"->'editors' @> to_jsonb($1::text)",
            real
        )
        .await,
        1
    );
    assert_eq!(
        count_sql(
            &state.pool,
            &db,
            "\"doc\"->'editors' @> to_jsonb($1::text)",
            anon
        )
        .await,
        0
    );
    // Version bumped on the restamped rows (inserts start at version 1).
    let (v,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"version\" FROM \"{}\".\"t_docs\" WHERE \"doc\"->'title' = to_jsonb('a'::text)",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(v, 2);

    // Idempotent: a second run finds no anon references and touches nothing.
    let again = state
        .realtime
        .committers
        .merge_users(&db, anon, real)
        .await?;
    assert!(again.tables.values().all(|&n| n == 0));
    assert!(again.conflicts.is_empty());
    Ok(())
}

/// ENH-028 + FM-27: a computed field over a principal-bearing field. The
/// merge path bypasses the `do_*` write functions, so the committer must
/// re-stamp computed fields on the rewritten doc.
fn computed_owner_schema() -> SchemaDef {
    serde_json::from_value(json!({
        "tables": {
            "docs": {
                "fields": {
                    "title": {"type": "string"},
                    "owner": {"type": "string"},
                    "ownerLabel": {"type": "string"}
                },
                "indexes": [
                    {"name": "by_owner", "fields": ["owner"]},
                    {"name": "by_ownerLabel", "fields": ["ownerLabel"]}
                ],
                "ownerField": "owner",
                "computed": {
                    "ownerLabel": {"op": "concat", "parts": [
                        {"op": "literal", "value": "owner:"},
                        {"op": "field", "field": "owner"}
                    ]}
                }
            }
        }
    }))
    .expect("parse computed owner schema")
}

/// The default scope is every registered database. Runs on its own Postgres
/// database, where no other test's databases exist to be visited.
#[tokio::test]
async fn merge_users_without_a_scope_walks_every_registered_database() -> anyhow::Result<()> {
    let pg_db = format!("t{}", uuid::Uuid::now_v7().simple());
    let mut config = crate::common::test_config();
    let base_url = config.database_url.trim_end_matches('/').to_string();
    let server = &base_url[..base_url.rfind('/').expect("database url has a path")];
    let base_pool = crate::common::test_pool(&base_url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{pg_db}\"")))
        .execute(&base_pool)
        .await?;
    let mut physical = TestDatabases::new(&base_url);
    physical.track(&pg_db);

    let result: anyhow::Result<()> = async {
        config.database_url = format!("{server}/{pg_db}");
        config.merge_scope = Default::default();
        let pool = crate::common::test_pool(&config.database_url).await?;
        db::bootstrap(&pool).await?;
        let state = AppState::new(pool, config, crate::common::test_hot());
        let names = [1, 2].map(|_| format!("t{}", uuid::Uuid::now_v7().simple()));
        for name in &names {
            db::create_database(&state.pool, name).await?;
            push_schema(&state.pool, name, owned_schema(false)).await?;
        }
        for (uid, is_anon) in [("anon_all", true), ("real_all", false)] {
            sqlx::query(
                "INSERT INTO rtdb_auth.users (id, login, anonymous, created_at) \
                 VALUES ($1, $1, $2, $3)",
            )
            .bind(uid)
            .bind(is_anon)
            .bind(db::now_ms())
            .execute(&state.pool)
            .await?;
        }

        let report = rtdb_server::merge::merge_users(&state, "anon_all", "real_all").await?;

        let mut walked: Vec<&String> = report.dbs.keys().collect();
        walked.sort();
        assert_eq!(walked, names.iter().collect::<Vec<_>>());
        state
            .background
            .shutdown(std::time::Duration::from_secs(5))
            .await;
        state.pool.close().await;
        Ok(())
    }
    .await;

    result
}

/// Tests share one Postgres. A merge that visits another test's database starts
/// its committer here, and with it that database's scheduler.
#[tokio::test]
async fn merge_users_in_a_test_touches_only_databases_the_test_created() -> anyhow::Result<()> {
    let state = test_state().await;
    let own = owned_db(&state, false).await?;
    // Another test's database: registered without joining this test's merge
    // scope, and seeded through its own state so `state` never spawns it.
    let other_state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&other_state.pool, &name).await?;
    let other = TestDb(name);
    push_schema(&other_state.pool, &other, owned_schema(false)).await?;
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
        .execute(&state.pool)
        .await?;
    }
    for (writer, target) in [(&state, &own), (&other_state, &other)] {
        writer
            .realtime
            .committers
            .mutate(
                target,
                None,
                insert_doc(
                    "docs",
                    json!({ "title": "a", "owner": anon, "editors": [] }),
                ),
                PrincipalCtx::bypass(),
            )
            .await?;
    }

    let report = rtdb_server::merge::merge_users(&state, &anon, &real).await?;

    let mut touched = Vec::new();
    for name in db::list_databases(&state.pool).await? {
        if state.realtime.committers.is_spawned(&name).await {
            touched.push(name);
        }
    }
    assert_eq!(touched, vec![own.as_str().to_string()]);
    assert_eq!(report.dbs.keys().collect::<Vec<_>>(), vec![own.as_str()]);
    assert_eq!(owned_doc_count(&state.pool, &own, &real).await, 1);
    assert_eq!(owned_doc_count(&state.pool, &other, &anon).await, 1);
    Ok(())
}

/// `merge::merge_users` iterates every `rtdb_auth.databases` row. Aborted test
/// runs leak rows whose backing schema is gone (RAII never fires on SIGKILL),
/// and each stale row cost a full committer spawn plus ensure-table DDL round
/// trips inside the loop — at 3,575 leaked rows one merge_users took tens of
/// minutes and merge_test appeared to hang (2026-08-23). The loop must skip
/// schema-less rows up front: a db with no schema holds no docs and no storage
/// rows, so skipping is semantically identical to the NotFound /
/// undefined-table tolerations inside the loop.
#[tokio::test]
async fn merge_users_skips_stale_registry_rows_without_paying_a_committer_spawn()
-> anyhow::Result<()> {
    let state = test_state().await;
    let suffix = uuid::Uuid::now_v7().simple().to_string();

    // One real db so the merge still does (and reports) real work amid the
    // stale rows, plus two anon/real pairs so the differential below can run
    // the baseline and the measured pass without the first merge consuming
    // the second pair's anon row.
    let db = owned_db(&state, false).await?;
    let anon = format!("anon_stale_{}", &suffix[..16]);
    let real = format!("real_stale_{}", &suffix[..16]);
    let anon2 = format!("anon2_stale_{}", &suffix[..15]);
    let real2 = format!("real2_stale_{}", &suffix[..15]);
    // Each attempt re-seeds both source users: merge_users DELETES the anon
    // row it just merged (its final step), so attempt N+1's baseline would
    // early-return on a missing source and measure nothing. real/real2 are
    // re-seeded too — a plain INSERT after the per-attempt DELETE.
    async fn seed_users(pool: &sqlx::PgPool, ids: &[String]) -> anyhow::Result<()> {
        for id in ids {
            let is_anon = id.starts_with("anon");
            sqlx::query(
                "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(id)
            .bind(if is_anon { "anonymous" } else { "github" })
            .bind(if is_anon {
                None
            } else {
                Some(format!("{id}@example.com"))
            })
            .bind(is_anon)
            .bind(db::now_ms())
            .execute(pool)
            .await?;
        }
        Ok(())
    }

    // The regression guard is a DIFFERENTIAL, not a wall-clock: the cost of
    // one merge swings with machine load. Run the same merge twice — baseline before
    // the stale rows exist, then with 50 of them — and bound only the DELTA.
    // Pre-fix each stale row cost a committer spawn + failed DDL round trips
    // (~0.2–0.3s each, and worse: its INTERNAL error aborted the whole
    // merge); the filtered pass skips them in one bulk schemata probe.
    //
    // No static delta budget survives this host: measured window noise swung
    // 1.28–2.45× baseline across the 2026-12-07 gates, and a 10s injected
    // regression hid under a load-inflated 2× budget the same day. So the
    // PAIR retries: transient noise fails one attempt, the stale-row
    // regression fails all three. The stale rows go BETWEEN the two timed
    // windows of each attempt — that difference is the only thing measured.
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "a", "owner": anon, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;
    let mut attempts: Vec<(std::time::Duration, std::time::Duration)> = Vec::new();
    let mut report = None;
    for _attempt in 0..3 {
        // Reset: clear stale rows and this test's user rows, then re-seed.
        sqlx::query("DELETE FROM rtdb_auth.databases WHERE name LIKE $1")
            .bind(format!("stale%{}", &suffix[..10]))
            .execute(&state.pool)
            .await?;
        sqlx::query("DELETE FROM rtdb_auth.users WHERE id = ANY($1)")
            .bind(vec![
                anon.clone(),
                real.clone(),
                anon2.clone(),
                real2.clone(),
            ])
            .execute(&state.pool)
            .await?;
        seed_users(
            &state.pool,
            &[anon.clone(), real.clone(), anon2.clone(), real2.clone()],
        )
        .await?;

        let started = std::time::Instant::now();
        rtdb_server::merge::merge_users(&state, &anon, &real).await?;
        let baseline = started.elapsed();

        // 50 leaked-row shapes: registry rows whose `db_<name>` schema does
        // not exist. Inserted directly (never via create_database) and NOT
        // wrapped in TestDb — they have nothing to drop. They must be in the
        // merge scope, or the walk never reaches the schema-less skip.
        for i in 0..50 {
            let stale = format!("stale{i}{}", &suffix[..10]);
            include_in_merges(&stale);
            sqlx::query("INSERT INTO rtdb_auth.databases (name, created_at) VALUES ($1, $2)")
                .bind(stale)
                .bind(db::now_ms())
                .execute(&state.pool)
                .await?;
        }

        let started = std::time::Instant::now();
        let attempt_report = rtdb_server::merge::merge_users(&state, &anon2, &real2).await?;
        let with_stale = started.elapsed();
        attempts.push((baseline, with_stale));
        // 1× scaling: a quiet baseline is ~2.2s, so the regression this
        // guards (10–15s of committer spawns) is 5–7× baseline and clears
        // the budget with margin, while a load-inflated baseline can no
        // longer swallow it (measured: a 10s injection hid under a 2×
        // budget at 1-min load ~14). Noise bursts retry out of the budget.
        let tolerance = std::cmp::max(std::time::Duration::from_secs(3), baseline);
        if with_stale < baseline + tolerance {
            report = Some(attempt_report);
            break;
        }
    }
    let report = report.unwrap_or_else(|| {
        panic!(
            "50 stale registry rows must be skipped without committer spawns — \
             differential failed on all 3 attempts (baseline, with_stale): {:?}",
            attempts
        )
    });

    // The real db was still merged and reported; no schema-less one was.
    assert!(report.dbs.contains_key(db.as_str()));
    assert!(
        report.dbs.keys().all(|name| !name.starts_with("stale")),
        "a schema-less db leaked into the merge report: {:?}",
        report.dbs.keys().collect::<Vec<_>>()
    );
    assert_eq!(owned_doc_count(&state.pool, &db, &real).await, 1);
    assert_eq!(
        report.sessions_repointed, 0,
        "the anon rows were created directly, not via sessions"
    );

    // The timing above cannot see a cheap spawn; this can.
    for i in 0..50 {
        let stale = format!("stale{i}{}", &suffix[..10]);
        assert!(
            !state.realtime.committers.is_spawned(&stale).await,
            "{stale} has no schema and must not get a committer"
        );
    }

    // Clean up: these rows were inserted outside RAII on purpose.
    sqlx::query("DELETE FROM rtdb_auth.databases WHERE name LIKE $1")
        .bind(format!("stale%{}", &suffix[..10]))
        .execute(&state.pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn merge_users_restamps_computed_fields_over_principal_fields() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&state.pool, &db, computed_owner_schema()).await?;

    let anon = "user_anon_1";
    let real = "user_real_1";
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc("docs", json!({"title": "a", "owner": anon})),
            PrincipalCtx::bypass(),
        )
        .await?;

    let result = state
        .realtime
        .committers
        .merge_users(&db, anon, real)
        .await?;
    assert_eq!(result.tables.get("docs"), Some(&1));
    assert!(result.conflicts.is_empty());

    // The computed value was re-derived from the REWRITTEN owner, in both the
    // doc body and the typed column.
    let expected = format!("owner:{real}");
    let (doc, col): (Value, Option<String>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"doc\", \"f_ownerlabel\" FROM \"{}\".\"t_docs\" \
         WHERE \"doc\"->'owner' = to_jsonb($1::text)",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(real)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(doc["ownerLabel"], serde_json::json!(expected));
    assert_eq!(col.as_deref(), Some(expected.as_str()));
    Ok(())
}

#[tokio::test]
async fn merge_users_skips_unique_conflict_and_reports_it() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, true).await?;

    let anon = "user_anon_2";
    let real = "user_real_2";
    // The real user already owns ("dup-title"); the anon user owns the
    // colliding row plus one free row.
    for (owner, title) in [(real, "dup-title"), (anon, "dup-title"), (anon, "free")] {
        state
            .realtime
            .committers
            .mutate(
                &db,
                None,
                insert_doc(
                    "docs",
                    json!({ "title": title, "owner": owner, "editors": [] }),
                ),
                PrincipalCtx::bypass(),
            )
            .await?;
    }

    let result = state
        .realtime
        .committers
        .merge_users(&db, anon, real)
        .await?;
    // The free row restamped; the colliding row skipped and reported.
    assert_eq!(result.tables.get("docs"), Some(&1));
    assert_eq!(result.conflicts.len(), 1);
    assert_eq!(result.conflicts[0].table, "docs");
    // The conflicting row keeps the anon owner.
    assert_eq!(owned_doc_count(&state.pool, &db, anon).await, 1);
    Ok(())
}

#[tokio::test]
async fn merge_users_fires_subscription_fan_out() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, false).await?;
    let anon = "user_anon_3";
    let real = "user_real_3";
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "a", "owner": anon, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;

    // Subscribe to the by_owner eq-window on the anon uid, mirroring
    // subs_test.rs's subscribe pattern (query built from JSON there too).
    let query: rtdb_server::query::Query = serde_json::from_value(json!({
        "table": "docs",
        "index": "by_owner",
        "eq": [anon]
    }))
    .expect("parse query");
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q1".to_string(),
            query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    match rx.try_recv_msg().expect("initial query update") {
        ServerMessage::QueryUpdate { result, .. } => {
            assert_eq!(result.as_array().expect("docs array").len(), 1);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }

    state
        .realtime
        .committers
        .merge_users(&db, anon, real)
        .await?;
    // The eq:[anon] window is now empty — fan-out must have pushed the new
    // (empty) result before merge_users replied.
    match rx
        .try_recv_msg()
        .expect("fan-out pushed a query update after the merge")
    {
        ServerMessage::QueryUpdate { result, .. } => {
            assert_eq!(result.as_array().expect("docs array").len(), 0);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn merge_users_publishes_committed_restamps_when_it_aborts_mid_way() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    // Two principal-bearing tables; `schema.tables` is a BTreeMap, so "alpha"
    // is merged before "beta" deterministically.
    let schema: SchemaDef = serde_json::from_value(json!({
        "tables": {
            "alpha": {
                "fields": {
                    "title": {"type": "string"},
                    "owner": {"type": "string"},
                    "editors": {"type": "array", "element": {"type": "string"}}
                },
                "indexes": [{"name": "by_owner", "fields": ["owner"]}],
                "ownerField": "owner",
                "collaboratorsField": "editors"
            },
            "beta": {
                "fields": {
                    "title": {"type": "string"},
                    "owner": {"type": "string"},
                    "editors": {"type": "array", "element": {"type": "string"}}
                },
                "indexes": [{"name": "by_owner", "fields": ["owner"]}],
                "ownerField": "owner",
                "collaboratorsField": "editors"
            }
        }
    }))
    .expect("parse two-table schema");
    push_schema(&state.pool, &db, schema).await?;

    let anon = "user_anon_4";
    let real = "user_real_4";
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "alpha",
                json!({ "title": "a", "owner": anon, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "beta",
                json!({ "title": "a", "owner": anon, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;

    // Fault injection for the abort path: a CHECK constraint that only the
    // restamped beta row violates (a non-23505 statement error). The anon
    // inserts pass it; `apply_update` restamping owner to `real` fails it.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"{}\".\"t_beta\" ADD CONSTRAINT \"merge_bomb\" \
         CHECK (NOT (\"f_owner\" = '{real}' AND \"doc\"->>'title' = 'bomb'))",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .execute(&state.pool)
    .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "beta",
                json!({ "title": "bomb", "owner": anon, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;

    // Subscribe to alpha's by_owner eq-window on the anon uid.
    let query: rtdb_server::query::Query = serde_json::from_value(json!({
        "table": "alpha",
        "index": "by_owner",
        "eq": [anon]
    }))
    .expect("parse query");
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q1".to_string(),
            query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    match rx.try_recv_msg().expect("initial query update") {
        ServerMessage::QueryUpdate { result, .. } => {
            assert_eq!(result.as_array().expect("docs array").len(), 1);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }

    // The merge aborts on beta's bomb row — non-conflict, so the whole arm
    // errors — but alpha's restamp is already durable.
    let err = state
        .realtime
        .committers
        .merge_users(&db, anon, real)
        .await
        .expect_err("merge must abort on the CHECK constraint");
    assert_eq!(err.code, ErrorCode::Internal);

    // The committed alpha restamp still published: the eq:[anon] window went
    // empty and the subscriber was pushed the new result.
    match rx
        .try_recv_msg()
        .expect("fan-out pushed for the committed restamp despite the abort")
    {
        ServerMessage::QueryUpdate { result, .. } => {
            assert_eq!(result.as_array().expect("docs array").len(), 0);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    // Durable state: alpha restamped, beta untouched (both rows keep anon).
    let (alpha_real,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_alpha\" WHERE \"doc\"->'owner' = to_jsonb($1::text)",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(real)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(alpha_real, 1);
    // Beta: the "a" row restamped before the bomb row aborted; the bomb row
    // keeps the anon owner (its UPDATE failed).
    let (beta_real,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_beta\" WHERE \"doc\"->'owner' = to_jsonb($1::text)",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(real)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(beta_real, 1);
    let (beta_anon,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_beta\" WHERE \"doc\"->'owner' = to_jsonb($1::text)",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(anon)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(beta_anon, 1);
    // Metric accounting ran for BOTH committed restamps (alpha + beta "a").
    let snap = state
        .runtime
        .metrics
        .snapshot(
            &state.pool,
            &state.realtime.subs,
            state.runtime.started_at,
            0,
            0,
        )
        .await;
    assert_eq!(snap.merge_docs_total, 2);
    Ok(())
}

#[tokio::test]
async fn merge_users_aborts_on_scan_failure_and_publishes_committed_restamps() -> anyhow::Result<()>
{
    // This test deliberately leaves a registered db with a broken physical
    // table (RENAME) while the db stays alive. A merge from a build without a
    // merge scope walks every registered db on the shared test Postgres, and
    // the broken one could leak via the async cleanup worker — so it runs on
    // its own throwaway PG database, dropped synchronously before return.
    let pg_db = format!("t{}", uuid::Uuid::now_v7().simple());
    let base_url = std::env::var("RTDB_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
    let server = {
        let trimmed = base_url.trim_end_matches('/');
        &trimmed[..trimmed.rfind('/').expect("database url has a path")]
    };
    let base_pool = crate::common::test_pool(&base_url).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{pg_db}\"")))
        .execute(&base_pool)
        .await?;
    let mut physical = TestDatabases::new(&base_url);
    physical.track(&pg_db);
    let mut config = crate::common::test_config();
    config.database_url = format!("{server}/{pg_db}");
    let pool = crate::common::test_pool(&config.database_url).await?;
    db::bootstrap(&pool).await?;
    let state = rtdb_server::AppState::new(pool, config, crate::common::test_hot());

    let result: anyhow::Result<()> = async {
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        db::create_database(&state.pool, &name).await?;
        include_in_merges(&name);
        let db = name;
        // BTreeMap order: "alpha" merges (and commits) before "beta"'s scan fails.
        let schema: SchemaDef = serde_json::from_value(json!({
            "tables": {
                "alpha": {
                    "fields": {
                        "title": {"type": "string"},
                        "owner": {"type": "string"},
                        "editors": {"type": "array", "element": {"type": "string"}}
                    },
                    "indexes": [{"name": "by_owner", "fields": ["owner"]}],
                    "ownerField": "owner",
                    "collaboratorsField": "editors"
                },
                "beta": {
                    "fields": {
                        "title": {"type": "string"},
                        "owner": {"type": "string"},
                        "editors": {"type": "array", "element": {"type": "string"}}
                    },
                    "indexes": [{"name": "by_owner", "fields": ["owner"]}],
                    "ownerField": "owner",
                    "collaboratorsField": "editors"
                }
            }
        }))
        .expect("parse two-table schema");
        push_schema(&state.pool, &db, schema).await?;

        let anon = "user_anon_5";
        let real = "user_real_5";
        state
            .realtime
            .committers
            .mutate(
                &db,
                None,
                insert_doc(
                    "alpha",
                    json!({ "title": "a", "owner": anon, "editors": [] }),
                ),
                PrincipalCtx::bypass(),
            )
            .await?;
        state
            .realtime
            .committers
            .mutate(
                &db,
                None,
                insert_doc(
                    "beta",
                    json!({ "title": "b", "owner": anon, "editors": [] }),
                ),
                PrincipalCtx::bypass(),
            )
            .await?;

        // Fault injection for the SCAN path: rename beta's physical table out from
        // under the schema. The candidate SELECT then fails (undefined_table) while
        // `database_exists` stays true — a db-alive scan failure must abort, not
        // silently skip the table.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"{}\".\"t_beta\" RENAME TO \"t_beta_gone\"",
            rtdb_server::ddl::pg_schema(&db)
        )))
        .execute(&state.pool)
        .await?;

        // Subscribe to alpha's by_owner eq-window on the anon uid.
        let query: rtdb_server::query::Query = serde_json::from_value(json!({
            "table": "alpha",
            "index": "by_owner",
            "eq": [anon]
        }))
        .expect("parse query");
        let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
        state
            .realtime
            .committers
            .subscribe(
                &db,
                next_conn_id(),
                "q1".to_string(),
                query,
                tx,
                PrincipalCtx::bypass(),
            )
            .await?;
        match rx.try_recv_msg().expect("initial query update") {
            ServerMessage::QueryUpdate { result, .. } => {
                assert_eq!(result.as_array().expect("docs array").len(), 1);
            }
            other => panic!("expected QueryUpdate, got {other:?}"),
        }

        // The scan of beta fails with the db alive: the merge must abort (never
        // reach the orchestrator's session re-point / guarded anon delete) yet
        // still publish alpha's committed restamp.
        let err = state
            .realtime
            .committers
            .merge_users(&db, anon, real)
            .await
            .expect_err("merge must abort when a table scan fails and the db is alive");
        assert_eq!(err.code, ErrorCode::Internal);

        // The committed alpha restamp still published: the eq:[anon] window went
        // empty and the subscriber was pushed the new result.
        match rx
            .try_recv_msg()
            .expect("fan-out pushed for the committed restamp despite the abort")
        {
            ServerMessage::QueryUpdate { result, .. } => {
                assert_eq!(result.as_array().expect("docs array").len(), 0);
            }
            other => panic!("expected QueryUpdate, got {other:?}"),
        }
        // Durable state: alpha restamped to the real owner; beta untouched (its
        // doc still carries the anon owner under the renamed table).
        let (alpha_real,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM \"{}\".\"t_alpha\" WHERE \"doc\"->'owner' = to_jsonb($1::text)",
            rtdb_server::ddl::pg_schema(&db)
        )))
        .bind(real)
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(alpha_real, 1);
        let (beta_anon,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".\"t_beta_gone\" WHERE \"doc\"->'owner' = to_jsonb($1::text)",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(anon)
    .fetch_one(&state.pool)
    .await?;
        assert_eq!(beta_anon, 1);
        // Metric accounting ran for alpha's committed restamp.
        let snap = state
            .runtime
            .metrics
            .snapshot(
                &state.pool,
                &state.realtime.subs,
                state.runtime.started_at,
                0,
                0,
            )
            .await;
        assert_eq!(snap.merge_docs_total, 1);
        Ok(())
    }
    .await;

    // Teardown runs even when the body errored: close the state's pool (its
    // background tasks hold connections open). `physical` then force-drops the
    // throwaway PG database.
    state.pool.close().await;
    base_pool.close().await;
    result
}

#[tokio::test]
async fn merge_users_orchestrates_sessions_storage_and_guarded_delete() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, false).await?;

    // Mint a real anon user + session directly (mirrors the /auth/anonymous
    // handler's INSERTs — rtdb_auth.users/sessions DDL in db.rs: users key on
    // id with login/email/anonymous/created_at, sessions on token_hash).
    let anon_id = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let real_id = format!("real_{}", uuid::Uuid::now_v7().simple());
    let anon_token = format!("tok_{}", uuid::Uuid::now_v7().simple());
    let now = db::now_ms();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'anonymous', NULL, TRUE, $2)",
    )
    .bind(&anon_id)
    .bind(now)
    .execute(&state.pool)
    .await?;
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'github', $2, FALSE, $3)",
    )
    .bind(&real_id)
    .bind(format!("{real_id}@example.com"))
    .bind(now)
    .execute(&state.pool)
    .await?;
    sqlx::query(
        "INSERT INTO rtdb_auth.sessions (token_hash, user_id, created_at, expires_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(db::sha256_hex(&anon_token))
    .bind(&anon_id)
    .bind(now)
    .bind(now + 86_400_000)
    .execute(&state.pool)
    .await?;

    // An owned doc + a storage blob owned by the anon user.
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "a", "owner": anon_id, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;
    rtdb_server::storage::ensure_table(&state.pool, &db).await?;
    let blob_id = rtdb_server::storage::put(
        &state.pool,
        &db,
        &format!("sha_{}", uuid::Uuid::now_v7().simple()),
        4,
        Some("application/octet-stream"),
        Some(&anon_id),
        b"blob",
    )
    .await?;

    let report = rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await?;
    assert_eq!(
        report
            .dbs
            .get(db.as_str())
            .and_then(|r| r.tables.get("docs")),
        Some(&1)
    );
    assert_eq!(report.storage_repointed, 1);
    assert_eq!(report.sessions_repointed, 1);
    assert!(report.anon_deleted);

    // The blob now belongs to the real user.
    let (owner,): (Option<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT owner_id FROM \"{}\".\"storage\" WHERE id = $1",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(&blob_id)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(owner.as_deref(), Some(real_id.as_str()));

    // The session token now resolves to the REAL user (re-point promoted it).
    match rtdb_server::auth::resolve_bearer(&state.pool, &anon_token).await? {
        rtdb_server::auth::Principal::User {
            user_id, anonymous, ..
        } => {
            assert_eq!(user_id, real_id);
            assert!(!anonymous);
        }
        other => panic!("expected user principal, got {other:?}"),
    }

    // Guarded delete: the anon row is gone; a re-run is a no-op.
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon_id)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(n, 0);
    let again = rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await?;
    assert_eq!(again.sessions_repointed, 0);
    assert!(!again.anon_deleted);

    // Refusal: a non-anon (real) source row is rejected.
    let real2 = format!("real2_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'github', $2, FALSE, $3)",
    )
    .bind(&real2)
    .bind(format!("{real2}@example.com"))
    .bind(now)
    .execute(&state.pool)
    .await?;
    assert!(
        rtdb_server::merge::merge_users(&state, &real_id, &real2)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn merge_users_swaps_storage_blobs_in_a_schema_less_db() -> anyhow::Result<()> {
    let state = test_state().await;
    // A registered db with NO pushed schema: uploads require only auth +
    // storage::ensure_table (upload_handler), so an anon user can own blobs
    // here. The merge must skip the doc restamp (no schema -> NotFound from
    // the committer arm) but still swap the blob owner — otherwise the blob
    // is permanently owned by a user the guarded delete then removes.
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);

    let anon_id = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let real_id = format!("real_{}", uuid::Uuid::now_v7().simple());
    let now = db::now_ms();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'anonymous', NULL, TRUE, $2)",
    )
    .bind(&anon_id)
    .bind(now)
    .execute(&state.pool)
    .await?;
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'github', $2, FALSE, $3)",
    )
    .bind(&real_id)
    .bind(format!("{real_id}@example.com"))
    .bind(now)
    .execute(&state.pool)
    .await?;

    rtdb_server::storage::ensure_table(&state.pool, &db).await?;
    let blob_id = rtdb_server::storage::put(
        &state.pool,
        &db,
        &format!("sha_{}", uuid::Uuid::now_v7().simple()),
        4,
        Some("application/octet-stream"),
        Some(&anon_id),
        b"blob",
    )
    .await?;

    let report = rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await?;
    // Doc restamp skipped (no schema -> no report entry), storage swapped,
    // anon row deleted.
    assert!(!report.dbs.contains_key(db.as_str()));
    assert_eq!(report.storage_repointed, 1);
    assert!(report.anon_deleted);
    let (owner,): (Option<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT owner_id FROM \"{}\".\"storage\" WHERE id = $1",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .bind(&blob_id)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(owner.as_deref(), Some(real_id.as_str()));

    // Self-merge refusal: anon == real would re-stamp docs then delete the
    // target row itself.
    assert!(
        rtdb_server::merge::merge_users(&state, &anon_id, &anon_id)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn admin_merge_users_endpoint_requires_confirm_and_runs_merge() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, false).await?;

    let anon_id = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let real_id = format!("real_{}", uuid::Uuid::now_v7().simple());
    let now = db::now_ms();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'anonymous', NULL, TRUE, $2)",
    )
    .bind(&anon_id)
    .bind(now)
    .execute(&state.pool)
    .await?;
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'github', $2, FALSE, $3)",
    )
    .bind(&real_id)
    .bind(format!("{real_id}@example.com"))
    .bind(now)
    .execute(&state.pool)
    .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "a", "owner": anon_id, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;

    let addr = crate::common::spawn_app(state.clone()).await;
    let client = reqwest::Client::new();

    // Wrong confirm -> 400, nothing merged.
    let resp = client
        .post(format!("http://{addr}/admin/merge-users"))
        .header("authorization", "Bearer test-admin-key")
        .json(&json!({ "anonUserId": anon_id, "realUserId": real_id, "confirm": "nope" }))
        .send()
        .await?;
    assert_eq!(resp.status(), 400);
    // Nothing merged: the doc still carries the anon owner.
    assert_eq!(owned_doc_count(&state.pool, &db, &anon_id).await, 1);

    // Correct confirm -> report.
    let resp = client
        .post(format!("http://{addr}/admin/merge-users"))
        .header("authorization", "Bearer test-admin-key")
        .json(&json!({ "anonUserId": anon_id, "realUserId": real_id, "confirm": real_id }))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["dbs"][db.as_str()]["tables"]["docs"], json!(1));
    assert_eq!(body["anonDeleted"], json!(true));

    // Metric visible on the Prometheus scrape (SEC-205: the text branch is
    // admin-gated, so the scrape carries the admin bearer).
    let metrics = client
        .get(format!("http://{addr}/metrics"))
        .header("authorization", "Bearer test-admin-key")
        .send()
        .await?
        .text()
        .await?;
    assert!(metrics.contains("rtdb_merge_docs_total 1"));

    // Unauthorized without the admin key.
    let resp = client
        .post(format!("http://{addr}/admin/merge-users"))
        .json(&json!({ "anonUserId": anon_id, "realUserId": real_id, "confirm": real_id }))
        .send()
        .await?;
    assert_eq!(resp.status(), 401);

    // Missing anon row -> refusal (the orchestrator treats a missing row as a
    // completed merge, so the endpoint must refuse it itself). Nothing merged.
    let ghost = format!("ghost_{}", uuid::Uuid::now_v7().simple());
    let resp = client
        .post(format!("http://{addr}/admin/merge-users"))
        .header("authorization", "Bearer test-admin-key")
        .json(&json!({ "anonUserId": ghost, "realUserId": real_id, "confirm": real_id }))
        .send()
        .await?;
    assert_eq!(resp.status(), 404);
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&ghost)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(n, 0);
    Ok(())
}

#[tokio::test]
async fn merge_users_treats_missing_storage_table_as_zero_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, false).await?;

    let anon_id = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let real_id = format!("real_{}", uuid::Uuid::now_v7().simple());
    let now = db::now_ms();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'anonymous', NULL, TRUE, $2)",
    )
    .bind(&anon_id)
    .bind(now)
    .execute(&state.pool)
    .await?;
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'github', $2, FALSE, $3)",
    )
    .bind(&real_id)
    .bind(format!("{real_id}@example.com"))
    .bind(now)
    .execute(&state.pool)
    .await?;

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_doc(
                "docs",
                json!({ "title": "a", "owner": anon_id, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;
    // The mutate spawned the committer, whose startup ran storage::ensure_table
    // (committer.rs); the running committer never re-ensures, so dropping the
    // relation makes the merge's owner swap hit 42P01 (undefined_table) —
    // which must be tolerated as zero rows, not fail the merge.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"{}\".\"storage\"",
        rtdb_server::ddl::pg_schema(&db)
    )))
    .execute(&state.pool)
    .await?;

    let report = rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await?;
    assert_eq!(
        report
            .dbs
            .get(db.as_str())
            .and_then(|r| r.tables.get("docs")),
        Some(&1)
    );
    assert_eq!(report.storage_repointed, 0);
    assert!(report.anon_deleted);
    Ok(())
}

// --- FM-27 Task 5: OAuth-triggered anon→real merge, end to end -------------
//
// The wiremock helpers below are copied from oauth_test.rs (kept local per the
// task brief — a surgical diff beats factoring shared test plumbing mid-task).

/// A pseudo-random positive `i64` for `github_id`, unique across parallel tests
/// AND across runs (the shared `rtdb_auth.users` table persists between runs
/// and enforces `github_id` uniqueness). 15 hex nibbles stay under `i64::MAX`.
fn unique_github_id() -> i64 {
    i64::from_str_radix(&db::random_token()[..15], 16).expect("parse hex as i64")
}

/// Mounts the three GitHub endpoints the callback hits, each expected to be
/// called exactly once — wiremock's drop-time verification fails the test if
/// the handler re-fetches after a replay. Copied from oauth_test.rs.
async fn mount_github_user_mocks(
    mock: &MockServer,
    github_id: i64,
    login: &str,
    email_body: Value,
) {
    Mock::given(method("POST"))
        .and(path("/login/oauth/access_token"))
        .and(header("accept", "application/json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "gh-access-token",
            "token_type": "bearer"
        })))
        .expect(1)
        .mount(mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/user"))
        .and(header("user-agent", "par-rt-db"))
        .and(header("authorization", "Bearer gh-access-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": github_id,
            "login": login,
            "name": "Merge User"
        })))
        .expect(1)
        .mount(mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/user/emails"))
        .and(header("user-agent", "par-rt-db"))
        .and(header("authorization", "Bearer gh-access-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(email_body))
        .expect(1)
        .mount(mock)
        .await;
}

/// `GET /auth/github/begin?origin=` returning the minted state token. Copied
/// from oauth_test.rs.
async fn begin_login(client: &reqwest::Client, addr: std::net::SocketAddr, origin: &str) -> String {
    let resp = client
        .get(format!("http://{addr}/auth/github/begin?origin={origin}"))
        .send()
        .await
        .expect("send github begin");
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.expect("begin json");
    body["state"]
        .as_str()
        .expect("state field in begin response")
        .to_string()
}

/// Full anonymous→GitHub-wiremock→merge flow: mint an anon session, create an
/// owned doc as the anon user, begin GitHub login FROM the anon session (the
/// cookie jar carries `rtdb_session`, so `/begin` resolves the anon principal
/// server-side and binds its id), complete the login through the callback, and
/// assert the merge ran: the doc is re-stamped to the real user, the anon row
/// is gone, and the anon session token now resolves as the real user.
#[tokio::test]
async fn oauth_login_merges_anon_footprint_end_to_end() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    // Distinct github_id + email per run so parallel tests and re-runs never
    // collide in the persistent rtdb_auth.users table.
    let github_id = unique_github_id();
    let email = format!("merge-{}@example.com", db::new_id());
    mount_github_user_mocks(
        &mock,
        github_id,
        "mergeuser",
        json!([{ "email": email, "verified": true, "primary": true }]),
    )
    .await;

    let mut cfg = crate::common::test_config();
    cfg.oauth.github.base_url = mock.uri();
    cfg.oauth.github.api_url = mock.uri();
    cfg.oauth.github.client_id = Some("test-client".into());
    cfg.oauth.github.client_secret = Some("test-secret".into());
    cfg.auth_anonymous_enabled = true;

    let pool = crate::common::test_pool(&cfg.database_url).await?;
    db::bootstrap(&pool).await?;
    let state = AppState::new(pool, cfg, crate::common::test_hot());
    let addr = crate::common::spawn_app(state.clone()).await;

    let db_name = owned_db(&state, false).await?;

    // RT-173: the mint names a registered database whose anonymous-access
    // toggle is on; the session itself is not db-bound, so the anon footprint
    // below still lives in `db_name`.
    let mint_db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    db::create_database(&state.pool, mint_db.as_str()).await?;
    sqlx::query("UPDATE rtdb_auth.databases SET anonymous_enabled = TRUE WHERE name = $1")
        .bind(mint_db.as_str())
        .execute(&state.pool)
        .await?;

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_store(true)
        .build()?;

    // 1. Mint the anonymous session (token in the body + rtdb_session cookie).
    let resp = client
        .post(format!("http://{addr}/auth/anonymous"))
        .json(&json!({ "db": mint_db.as_str() }))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let anon_body: Value = resp.json().await?;
    let anon_token = anon_body["token"]
        .as_str()
        .expect("anon session token")
        .to_string();

    let anon_id = match rtdb_server::auth::resolve_bearer(&state.pool, &anon_token).await? {
        rtdb_server::auth::Principal::User { user_id, .. } => user_id,
        other => panic!("expected user principal, got {other:?}"),
    };

    // 2. An owned doc created as the anon user.
    state
        .realtime
        .committers
        .mutate(
            &db_name,
            None,
            insert_doc(
                "docs",
                json!({ "title": "guest work", "owner": anon_id, "editors": [] }),
            ),
            PrincipalCtx::bypass(),
        )
        .await?;

    // 3. Begin GitHub login FROM the anon session; the binding was recorded
    //    server-side from the verified session, never caller-supplied.
    let state_token = begin_login(&client, addr, "http://localhost:5173").await;
    let (bound,): (Option<String>,) =
        sqlx::query_as("SELECT anon_user_id FROM rtdb_auth.oauth_states WHERE state = $1")
            .bind(&state_token)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(bound.as_deref(), Some(anon_id.as_str()));

    // 4. Complete the login via the wiremock callback.
    let resp = client
        .get(format!(
            "http://{addr}/auth/callback?code=any-code&state={state_token}"
        ))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);

    // 5. Assertions: doc re-stamped to the real user; anon row gone; the anon
    //    token now resolves as the real (non-anonymous) user.
    let (real_row,): (String,) = sqlx::query_as("SELECT id FROM rtdb_auth.users WHERE email = $1")
        .bind(&email)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(owned_doc_count(&state.pool, &db_name, &real_row).await, 1);
    assert_eq!(owned_doc_count(&state.pool, &db_name, &anon_id).await, 0);

    let (gone,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon_id)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(gone, 0);

    match rtdb_server::auth::resolve_bearer(&state.pool, &anon_token).await? {
        rtdb_server::auth::Principal::User {
            user_id, anonymous, ..
        } => {
            assert_eq!(user_id, real_row);
            assert!(!anonymous);
        }
        other => panic!("expected user principal, got {other:?}"),
    }
    Ok(())
}

/// Inserts the anonymous and the real user of one merge.
async fn merge_pair(pool: &sqlx::PgPool) -> anyhow::Result<(String, String)> {
    let anon_id = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let real_id = format!("real_{}", uuid::Uuid::now_v7().simple());
    for (id, email, anonymous) in [
        (&anon_id, None, true),
        (&real_id, Some(format!("{real_id}@example.com")), false),
    ] {
        sqlx::query(
            "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
             VALUES ($1, 'u', $2, $3, $4)",
        )
        .bind(id)
        .bind(email)
        .bind(anonymous)
        .bind(db::now_ms())
        .execute(pool)
        .await?;
    }
    Ok((anon_id, real_id))
}

/// r2-new-code-05: a merge hands the anonymous user's jobs and workflow runs
/// to the real user, who can then cancel and signal them.
#[tokio::test]
async fn merge_users_hands_jobs_and_runs_to_the_real_user() -> anyhow::Result<()> {
    use rtdb_server::auth::EnqueuerIdentity;
    use rtdb_server::{scheduler, workflows};

    let state = test_state().await;
    let pool = state.pool.clone();
    let db = owned_db(&state, false).await?;
    let (anon_id, real_id) = merge_pair(&pool).await?;
    let enqueuer = EnqueuerIdentity {
        user_id: anon_id.clone(),
        email: None,
        anonymous: true,
    };
    workflows::ensure_table(&pool, &db).await?;
    scheduler::ensure_table(&pool, &db).await?;
    let job = scheduler::insert(
        &pool,
        &db,
        "oneshot",
        i64::MAX / 2,
        &insert_doc("docs", json!({ "title": "j", "editors": [] })),
        None,
        None,
        None,
        false,
        Some(&enqueuer),
        None,
    )
    .await?;
    let spec = serde_json::from_value(json!({
        "name": "gate", "steps": [ { "awaitSignal": { "name": "go" } } ] }))?;
    let run = workflows::insert(&pool, &db, &spec, Some(&enqueuer)).await?;

    rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await?;

    for (table, id) in [("scheduled_txns", &job), ("workflows", &run)] {
        let (stored,): (Value,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT enqueuer FROM \"{}\".{table} WHERE id = $1",
            rtdb_server::ddl::pg_schema(&db)
        )))
        .bind(id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            stored,
            json!({ "user_id": real_id, "email": format!("{real_id}@example.com"),
                    "anonymous": false }),
            "{table}"
        );
    }
    let real = rtdb_server::auth::Principal::User {
        user_id: real_id.clone(),
        email: Some(format!("{real_id}@example.com")),
        name: None,
        expires_at: i64::MAX,
        anonymous: false,
        github_id: None,
        github_login: None,
        session_hash: None,
        session_id: None,
    };
    scheduler::check_owner_of(&pool, &db, &job, &real).await?;
    assert!(scheduler::cancel(&pool, &db, &job).await?);
    workflows::check_owner_of(&pool, &db, &run, &real).await?;
    workflows::claim_due(&pool, &db, db::now_ms(), 10).await?;
    workflows::park_waiting(&pool, &db, &run, 0, "go", i64::MAX).await?;
    assert_eq!(
        workflows::deliver_signal(&pool, &db, &run, "go", None).await?,
        workflows::SignalDelivery::Delivered
    );
    Ok(())
}

/// r2-new-code-05: a quiesced database holding only a job of the anonymous
/// user refuses the merge, which keeps that user for a retry.
#[tokio::test]
async fn merge_users_refuses_a_quiesced_database_holding_only_a_job() -> anyhow::Result<()> {
    use rtdb_server::auth::EnqueuerIdentity;
    use rtdb_server::scheduler;

    let state = test_state().await;
    let pool = state.pool.clone();
    let db = owned_db(&state, false).await?;
    let (anon_id, real_id) = merge_pair(&pool).await?;
    scheduler::ensure_table(&pool, &db).await?;
    scheduler::insert(
        &pool,
        &db,
        "oneshot",
        i64::MAX / 2,
        &Transaction { steps: vec![] },
        None,
        None,
        None,
        false,
        Some(&EnqueuerIdentity {
            user_id: anon_id.clone(),
            email: None,
            anonymous: true,
        }),
        None,
    )
    .await?;
    db::quiesce_database(&pool, &db).await?.expect("quiesced");

    let err = rtdb_server::merge::merge_users(&state, &anon_id, &real_id)
        .await
        .expect_err("quiesced database");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::ReadOnly);
    let (users,): (i64,) = sqlx::query_as("SELECT count(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon_id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(users, 1);
    Ok(())
}

/// The session an anonymous user's requests run under, as a principal context.
async fn guest_ctx(pool: &sqlx::PgPool, anon_id: &str) -> anyhow::Result<PrincipalCtx> {
    let hash = db::sha256_hex(&format!("tok_{}", uuid::Uuid::now_v7().simple()));
    sqlx::query(
        "INSERT INTO rtdb_auth.sessions (token_hash, user_id, created_at, expires_at) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&hash)
    .bind(anon_id)
    .bind(db::now_ms())
    .bind(db::now_ms() + 86_400_000)
    .execute(pool)
    .await?;
    let principal = rtdb_server::auth::Principal::User {
        user_id: anon_id.to_string(),
        email: None,
        name: None,
        expires_at: i64::MAX,
        anonymous: true,
        github_id: None,
        github_login: None,
        session_hash: Some(hash),
        session_id: None,
    };
    Ok(principal.row_ctx())
}

/// The context the same session token resolves to once a merge re-pointed it.
fn merged_ctx(real_id: &str) -> PrincipalCtx {
    PrincipalCtx {
        user_id: Some(real_id.to_string()),
        ..Default::default()
    }
}

async fn keyed(
    state: &Arc<AppState>,
    db: &str,
    ctx: PrincipalCtx,
    key: &str,
    title: &str,
) -> Result<rtdb_server::txn::TxnOutcome, rtdb_server::error::RtDbError> {
    let txn = insert_doc("docs", json!({ "title": title, "editors": [] }));
    state
        .realtime
        .committers
        .mutate(db, Some(key.to_string()), txn, ctx)
        .await
}

/// r3-new-code-01: the guest's idempotency keys follow it into the account.
#[tokio::test]
async fn merge_users_carries_idempotency_keys_to_the_real_user() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = owned_db(&state, false).await?;
    let (anon_id, real_id) = merge_pair(&state.pool).await?;
    let guest = guest_ctx(&state.pool, &anon_id).await?;

    let first = keyed(&state, &db, guest.clone(), "order-1", "a").await?;
    let kept = keyed(&state, &db, merged_ctx(&real_id), "shared", "real").await?;
    keyed(&state, &db, guest.clone(), "shared", "guest").await?;

    rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await?;

    let retry = keyed(&state, &db, merged_ctx(&real_id), "order-1", "a").await?;
    assert_eq!(retry.results, first.results);
    let other = keyed(&state, &db, merged_ctx(&real_id), "order-1", "b")
        .await
        .expect_err("another payload under the key");
    assert_eq!(other.code, ErrorCode::IdempotencyMismatch);
    let clash = keyed(&state, &db, merged_ctx(&real_id), "shared", "real").await?;
    assert_eq!(clash.results, kept.results);
    assert_eq!(owned_doc_count(&state.pool, &db, &real_id).await, 3);
    Ok(())
}

/// r3-new-code-02: a guest write that commits after its database was
/// re-stamped is re-stamped by the second pass, and one still waiting after
/// the session re-point is refused.
#[tokio::test]
async fn merge_users_takes_in_guest_writes_made_while_it_runs() -> anyhow::Result<()> {
    // The merge blocks while holding a connection, so the writes made
    // meanwhile need more than the test pool's one.
    let config = crate::common::test_config();
    let pool = crate::common::connect_and_bootstrap_pooled(&config.database_url, 8).await?;
    let state = AppState::new(pool, config, crate::common::test_hot());
    let db = owned_db(&state, false).await?;
    let (anon_id, real_id) = merge_pair(&state.pool).await?;
    let guest = guest_ctx(&state.pool, &anon_id).await?;
    keyed(&state, &db, guest.clone(), "before", "before")
        .await
        .expect("write before");

    // Holding the session row stops the merge at its re-point, after the first
    // pass over every database.
    // The lock and the wait for it run outside the server's pool, whose
    // connections the merge and the guest's writes need.
    let observer = sqlx::PgPool::connect(&crate::common::test_config().database_url).await?;
    let mut hold = observer.begin().await?;
    let (holder,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut *hold)
        .await?;
    sqlx::query("SELECT 1 FROM rtdb_auth.sessions WHERE user_id = $1 FOR UPDATE")
        .bind(&anon_id)
        .execute(&mut *hold)
        .await?;
    let merge = tokio::spawn({
        let (state, anon_id, real_id) = (state.clone(), anon_id.clone(), real_id.clone());
        async move { rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let (blocked,): (bool,) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(holder)
            .fetch_one(&observer)
            .await?;
            if blocked {
                return anyhow::Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await??;
    let during = keyed(&state, &db, guest.clone(), "during", "during")
        .await
        .expect("write during");
    hold.commit().await.expect("release");

    let report = merge.await?.expect("merge");
    assert!(report.anon_deleted);
    assert_eq!(
        report
            .dbs
            .get(db.as_str())
            .and_then(|r| r.tables.get("docs")),
        Some(&2),
        "both passes are counted"
    );
    assert_eq!(owned_doc_count(&state.pool, &db, &real_id).await, 2);
    let retry = keyed(&state, &db, merged_ctx(&real_id), "during", "during").await?;
    assert_eq!(retry.results, during.results);

    let late = keyed(&state, &db, guest.clone(), "late", "late")
        .await
        .expect_err("authorized as the guest before the re-point");
    assert_eq!(late.code, ErrorCode::Overloaded);
    assert_eq!(owned_doc_count(&state.pool, &db, &anon_id).await, 0);
    assert_eq!(owned_doc_count(&state.pool, &db, &real_id).await, 2);
    // A write that already committed still replays for the old context.
    let replay = keyed(&state, &db, guest, "before", "before").await;
    assert!(replay.is_ok(), "{replay:?}");
    Ok(())
}

/// Waits for a backend that `holder` blocks and whose query is like `query`.
async fn wait_blocked_by(pool: &sqlx::PgPool, holder: i32, query: &str) -> anyhow::Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let (blocked,): (bool,) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE $1 = ANY(pg_blocking_pids(pid)) AND query LIKE $2)",
            )
            .bind(holder)
            .bind(query)
            .fetch_one(pool)
            .await?;
            if blocked {
                return anyhow::Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await?
}

/// A transaction holding what `lock` takes, and its backend's pid.
async fn hold_lock(
    pool: &sqlx::PgPool,
    lock: String,
) -> anyhow::Result<(sqlx::Transaction<'static, sqlx::Postgres>, i32)> {
    let mut tx = pool.begin().await?;
    let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(lock))
        .execute(&mut *tx)
        .await?;
    Ok((tx, pid))
}

/// r3-new-code-02: a guest write in flight at the session re-point commits a
/// job after the second pass has looked for jobs.
#[tokio::test]
async fn merge_users_rehomes_a_job_committed_behind_the_second_look() -> anyhow::Result<()> {
    // The blocked merge and the blocked write each hold a connection.
    let config = crate::common::test_config();
    let pool = crate::common::connect_and_bootstrap_pooled(&config.database_url, 8).await?;
    let state = AppState::new(pool, config, crate::common::test_hot());
    let db = owned_db(&state, false).await?;
    rtdb_server::scheduler::ensure_table(&state.pool, &db).await?;
    rtdb_server::workflows::ensure_table(&state.pool, &db).await?;
    let (anon_id, real_id) = merge_pair(&state.pool).await?;
    let guest = guest_ctx(&state.pool, &anon_id).await?;
    let schema = rtdb_server::ddl::pg_schema(&db);
    keyed(&state, &db, guest.clone(), "before", "before")
        .await
        .expect("write before");

    // Stop the merge at its session re-point.
    let observer = sqlx::PgPool::connect(&crate::common::test_config().database_url).await?;
    let (session, session_pid) = hold_lock(
        &observer,
        format!("SELECT 1 FROM rtdb_auth.sessions WHERE user_id = '{anon_id}' FOR UPDATE"),
    )
    .await?;
    let merge = tokio::spawn({
        let (state, anon_id, real_id) = (state.clone(), anon_id.clone(), real_id.clone());
        async move { rtdb_server::merge::merge_users(&state, &anon_id, &real_id).await }
    });
    wait_blocked_by(&observer, session_pid, "%").await?;

    // A guest write that passes its session check and stops at its insert.
    let (docs, docs_pid) = hold_lock(
        &observer,
        format!("LOCK TABLE \"{schema}\".t_docs IN EXCLUSIVE MODE"),
    )
    .await?;
    let write = tokio::spawn({
        let (state, db, guest) = (state.clone(), db.to_string(), guest.clone());
        let txn: Transaction = serde_json::from_value(json!({ "steps": [
            { "op": "insert", "table": "docs", "doc": { "title": "late", "editors": [] } },
            { "op": "schedule", "when": { "type": "afterMs", "ms": 3_600_000 },
              "txn": { "steps": [] } }
        ] }))?;
        async move {
            state
                .realtime
                .committers
                .mutate(&db, None, txn, guest)
                .await
        }
    });
    wait_blocked_by(&observer, docs_pid, "%").await?;

    // Let the merge go on until its second look, which has read the jobs and
    // waits on the workflow runs.
    let (runs, runs_pid) = hold_lock(
        &observer,
        format!("LOCK TABLE \"{schema}\".workflows IN ACCESS EXCLUSIVE MODE"),
    )
    .await?;
    session.commit().await?;
    wait_blocked_by(&observer, runs_pid, "SELECT EXISTS%workflows%enqueuer%").await?;
    docs.commit().await?;
    write.await?.expect("the write in flight at the re-point");
    runs.commit().await?;
    assert!(merge.await?.expect("merge").anon_deleted);

    let (owners,): (Vec<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT array_agg(enqueuer->>'user_id') FROM \"{schema}\".scheduled_txns"
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(owners, vec![real_id]);
    Ok(())
}
