//! ENH-011 per-db resource quotas — server enforcement integration tests.
//!
//! Task 4: `maxTablesPerDb` at the schema-acceptance paths (admin push-schema
//! HTTP handler and committer migrate handler). The check lives in those
//! handlers — NOT in `ddl::push_schema` — so the test exercises the real HTTP
//! handler via `spawn_app` + `admin_post` rather than calling `ddl::push_schema`
//! directly (which would also bypass the handler the check lives in, and would
//! additionally break the test harness's `fresh_db` that pushes the kanban
//! fixture regardless of any cap a test has set).
//!
//! The test db is created directly via `db::create_database` (not `fresh_db`),
//! so it is wrapped in a `TestDb` via `wrap_test_db` to schedule RAII cleanup
//! — otherwise the dev DB would accumulate `db_t<uuid>` schemas.

use std::sync::Arc;

use crate::common::{admin_post, fresh_db, spawn_app, test_hot, test_state, wrap_test_db};
use axum::http::StatusCode;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::config::HotConfig;
use rtdb_server::db;
use rtdb_server::query::Query;
use rtdb_server::subs::next_conn_id;
use rtdb_server::txn::{Step, Transaction};
use rtdb_server::ws::FrameRecvExt;

fn schema_with_n_tables(n: usize) -> serde_json::Value {
    let mut tables = serde_json::Map::new();
    for i in 0..n {
        tables.insert(
            format!("t{i}"),
            serde_json::json!({ "fields": { "name": { "type": "string" } } }),
        );
    }
    serde_json::json!({ "tables": tables })
}

#[tokio::test]
async fn push_schema_over_table_cap_is_rejected() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_tables_per_db: 3,
        ..crate::common::test_hot()
    }));
    let addr = spawn_app(state.clone()).await;
    // Created directly (not via `fresh_db`), so wrap for RAII cleanup — same
    // `ensure_cleanup_worker` pattern `fresh_db` uses, so the dev DB doesn't
    // accumulate `db_t<uuid>` schemas from this test.
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    db::create_database(&state.pool, db.as_str()).await?;

    // 3 tables: at cap -> ok
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema_with_n_tables(3) }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    // 4 tables: over cap -> 507 INSUFFICIENT_STORAGE (QUOTA_EXCEEDED)
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema_with_n_tables(4) }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::INSUFFICIENT_STORAGE);
    Ok(())
}

// Task 5: `maxSubsPerDb` enforcement at `committer::handle_subscribe`.
// `collect_work_items` is the only helper this test needs; copied inline from
// `server/tests/subs_test.rs:52` because the Query/Insert helpers are NOT in
// `common`. `fresh_db` pushes the kanban fixture that defines `workItems`.
fn collect_work_items() -> Query {
    serde_json::from_value(serde_json::json!({ "table": "workItems" })).expect("parse query")
}

#[tokio::test]
async fn subscribe_over_cap_is_rejected() -> anyhow::Result<()> {
    let state = test_state().await;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_subs_per_db: 2,
        ..test_hot()
    }));
    let db = fresh_db(&state).await; // pushes the kanban fixture (workItems table)

    for qid in ["q1", "q2"] {
        let (tx, _rx) = rtdb_server::ws::Outbound::channel(64);
        state
            .realtime
            .committers
            .subscribe(
                &db,
                next_conn_id(),
                qid.to_string(),
                collect_work_items(),
                tx,
                PrincipalCtx::bypass(),
            )
            .await?;
    }
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let err = state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q3".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await
        .expect_err("third subscribe over cap must be rejected");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::QuotaExceeded);
    // RT-024: the refused subscribe must ship nothing. Pre-fix the initial
    // `QueryUpdate` was queued before the cap check, so the client saw a
    // result for a query it was told was rejected.
    // (The arm drops its sender handle on refusal, so the channel also reads
    // as disconnected; either way nothing was queued.)
    let queued = rx.try_recv_msg();
    assert!(
        queued.is_err(),
        "a subscribe refused by maxSubsPerDb must not enqueue a QueryUpdate, got {queued:?}"
    );
    Ok(())
}

// Task 6: `maxStorageBytesPerDb` enforcement at the committer arms. The inline
// `insert_work_item`/`work_item_doc` helpers are copied from
// `server/tests/subs_test.rs:12` because they are not in `common`. `fresh_db`
// pushes the kanban fixture that defines `workItems`.
fn work_item_doc(status: &str, order: f64) -> serde_json::Map<String, serde_json::Value> {
    serde_json::json!({
        "projectId": "0".repeat(32),
        "title": "item",
        "status": status,
        "order": order,
        "completedAt": null
    })
    .as_object()
    .expect("json object")
    .clone()
}

fn insert_work_item(status: &str, order: f64) -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: "workItems".to_string(),
            doc: work_item_doc(status, order),
        }],
    }
}

#[tokio::test]
async fn mutation_cache_growth_does_not_consume_storage_quota() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let before = rtdb_server::quota::UsageCache::measure(&state.pool, &db).await?;
    let cap = before + 65536;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: cap,
        ..crate::common::test_hot()
    }));
    // Large, low-compressibility cached results exceed the available headroom.
    for i in 0..128 {
        let payload = (0..32)
            .map(|_| uuid::Uuid::new_v4().to_string())
            .collect::<String>();
        rtdb_server::mutation_log::store(
            &state.pool,
            &db,
            &format!("cache-{i}"),
            "test-payload-hash",
            &[serde_json::json!(payload)],
            300000,
        )
        .await?;
    }
    let after = rtdb_server::quota::UsageCache::measure(&state.pool, &db).await?;
    let cache_bytes: i64 = sqlx::query_scalar("SELECT pg_total_relation_size($1::regclass)")
        .bind(format!("\"db_{db}\".mutation_cache_v2"))
        .fetch_one(&state.pool)
        .await?;
    assert!(
        cache_bytes as u64 > cap - before,
        "cache must exceed quota headroom"
    );
    // Other background bookkeeping can allocate a page during the fill.
    assert!(
        after < cap,
        "replay cache must not consume quota headroom: {before} -> {after}, cap {cap}"
    );
    state.limits.quotas.evict(&db);
    state
        .realtime
        .committers
        .mutate(
            &db,
            Some("legacy-write-after-cache".into()),
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn mutate_over_storage_cap_is_rejected() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;

    // seed a doc so the table has non-zero on-disk size (deterministic)
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    // now a 1-byte cap: the seeded table's footprint already exceeds it
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1,
        ..crate::common::test_hot()
    }));

    let err = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await
        .expect_err("write over the 1-byte storage cap must be rejected");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::QuotaExceeded);
    Ok(())
}

async fn work_item_rows(pool: &sqlx::PgPool, db: &str) -> anyhow::Result<i64> {
    let schema = format!("db_{db}");
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{schema}\".\"t_workitems\""
    )))
    .fetch_one(pool)
    .await?)
}

fn delete_work_item(id: &str) -> Step {
    Step::Delete {
        table: "workItems".to_string(),
        id: id.to_string(),
    }
}

fn insert_work_item_step(status: &str, order: f64) -> Step {
    Step::Insert {
        table: "workItems".to_string(),
        doc: work_item_doc(status, order),
    }
}

/// Seed one `workItems` row and lower the storage cap under the db's
/// footprint, so the next growing write is refused.
async fn over_cap_db_with_one_row(
    state: &std::sync::Arc<rtdb_server::AppState>,
) -> anyhow::Result<(crate::common::TestDb, String)> {
    let db = crate::common::fresh_db(state).await;
    let outcome = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            Transaction {
                steps: vec![insert_work_item_step("backlog", 1.0)],
            },
            PrincipalCtx::bypass(),
        )
        .await?;
    let id = outcome.results[0]["id"]
        .as_str()
        .expect("inserted id")
        .to_string();
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1,
        ..crate::common::test_hot()
    }));
    Ok((db, id))
}

// RT-026: the storage cap gates growth. An app already over the cap (the cap
// was lowered under it) must still be able to delete its way back under: a
// delete-only `/api/mutate` is admitted and deletes, an insert is still 507.
#[tokio::test]
async fn over_cap_db_admits_a_delete_only_mutate_but_still_refuses_an_insert() -> anyhow::Result<()>
{
    let state = crate::common::test_state().await;
    let addr = spawn_app(state.clone()).await;
    let (db, id) = over_cap_db_with_one_row(&state).await?;
    let token = mint_token(addr, db.as_str()).await;

    let delete = serde_json::json!({
        "db": db.as_str(),
        "txn": {"steps": [{"op": "delete", "table": "workItems", "id": id}]}
    });
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .bearer_auth(&token)
        .json(&delete)
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(work_item_rows(&state.pool, db.as_str()).await?, 0);

    let insert = serde_json::json!({
        "db": db.as_str(),
        "txn": {"steps": [{
            "op": "insert",
            "table": "workItems",
            "doc": work_item_doc("backlog", 2.0)
        }]}
    });
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .bearer_auth(&token)
        .json(&insert)
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::INSUFFICIENT_STORAGE);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "QUOTA_EXCEEDED");
    assert_eq!(work_item_rows(&state.pool, db.as_str()).await?, 0);
    Ok(())
}

// The admission is by step kind. A delete guarded by a read-only precondition
// passes; pairing the delete with a document write, or a replace of the row,
// is growth and is refused before any step runs.
#[tokio::test]
async fn over_cap_db_refuses_any_txn_that_writes_a_document() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let (db, id) = over_cap_db_with_one_row(&state).await?;

    let refused = [
        (
            "delete + insert",
            Transaction {
                steps: vec![delete_work_item(&id), insert_work_item_step("backlog", 2.0)],
            },
        ),
        (
            "replace",
            Transaction {
                steps: vec![Step::Replace {
                    table: "workItems".to_string(),
                    id: id.clone(),
                    doc: work_item_doc("backlog", 2.0),
                }],
            },
        ),
    ];
    for (label, txn) in refused {
        let err = state
            .realtime
            .committers
            .mutate(&db, None, txn, PrincipalCtx::bypass())
            .await
            .expect_err(label);
        assert_eq!(
            err.code,
            rtdb_server::error::ErrorCode::QuotaExceeded,
            "{label}"
        );
    }
    assert_eq!(
        work_item_rows(&state.pool, db.as_str()).await?,
        1,
        "a refused txn deletes and replaces nothing"
    );

    let guarded = Transaction {
        steps: vec![
            Step::ExpectBefore {
                deadline_ms: rtdb_server::db::now_ms() + 60_000,
            },
            delete_work_item(&id),
        ],
    };
    state
        .realtime
        .committers
        .mutate(&db, None, guarded, PrincipalCtx::bypass())
        .await?;
    assert_eq!(work_item_rows(&state.pool, db.as_str()).await?, 0);
    Ok(())
}

// Task 7: `maxStorageBytesPerDb` enforcement at the HTTP upload route. The
// `mint_token` helper and the upload request are copied inline from
// `server/tests/storage_test.rs:134`/`:148` because the upload helpers are NOT
// in `common`. `fresh_db` brings up a bare db; the storage side table is
// ensured lazily inside `upload_handler`.
async fn mint_token(addr: std::net::SocketAddr, db: &str) -> String {
    let resp = crate::common::admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({ "db": db, "name": "test-token" }),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    resp.json::<serde_json::Value>().await.expect("json")["token"]
        .as_str()
        .expect("token")
        .to_string()
}

#[tokio::test]
async fn upload_over_storage_cap_is_rejected() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;
    let addr = crate::common::spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;

    // 1-byte cap: any upload (5 bytes) exceeds it (0 used + 5 > 1)
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1,
        ..crate::common::test_hot()
    }));

    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .bearer_auth(token)
        .header("content-type", "application/octet-stream")
        .body(b"hello".to_vec())
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::INSUFFICIENT_STORAGE);
    Ok(())
}

// the-cube b8d4af55: enforcement charged engine bookkeeping (the change log's
// `changes`/`change_head` plus `workflows`) while /admin/dbs/{db}/stats
// reported doc-table bytes only — a change-log-heavy db hit HTTP 507 at 2 GiB
// while the dashboard advertised ~1 GiB of headroom. Both surfaces must use
// one basis: doc tables + blob tables, engine bookkeeping excluded (the change
// log is bounded by its own row-count retention, so the byte quota excluding
// it does not unbound disk). The test pins the exact set difference: the
// pre-fix basis minus the new basis is exactly changes + change_head +
// workflows.
#[tokio::test]
async fn quota_basis_excludes_change_log_and_matches_admin_stats() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let db = fresh_db(&state).await;

    // Grow the change log: every commit appends full document copies to
    // `changes`, so padded titles put a measurable retained history in it.
    for i in 0..40 {
        let doc = serde_json::json!({
            "projectId": "0".repeat(32),
            "title": format!("item-{i}{}", "x".repeat(4096)),
            "status": "backlog",
            "order": i as f64,
            "completedAt": null
        });
        state
            .realtime
            .committers
            .mutate(
                &db,
                None,
                Transaction {
                    steps: vec![Step::Insert {
                        table: "workItems".to_string(),
                        doc: doc.as_object().expect("json object").clone(),
                    }],
                },
                PrincipalCtx::bypass(),
            )
            .await?;
    }

    // Ordinary-relation sums via `pg_total_relation_size`, schema `$1`-bound.
    // The dynamic fragments are audited constants (table-name lists); only the
    // schema name is runtime data and it is `$1`-bound.
    let sum_sql = |extra: &str| {
        format!(
            "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint \
                 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind = 'r' {extra}"
        )
    };
    let schema = format!("db_{db}");
    let sql = sum_sql(
        "AND c.relname NOT IN ('meta','mutations','mutation_cache_v2','scheduled_txns','schema_history')",
    );
    let old_basis: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(&schema)
        .fetch_one(&state.pool)
        .await?;
    let sql = sum_sql("AND c.relname IN ('changes','change_head','workflows')");
    let log_tables: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(&schema)
        .fetch_one(&state.pool)
        .await?;
    // RT-005: blobs moved to the LOGICAL basis (SUM(size) — what the file
    // listing reports); their disk footprint is excluded from the doc-side
    // sum instead.
    let sql = sum_sql("AND c.relname IN ('storage','storage_chunks')");
    let blob_disk: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(&schema)
        .fetch_one(&state.pool)
        .await?;
    let blob_logical: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(SUM(size), 0)::bigint FROM \"db_{db}\".storage"
    )))
    .fetch_one(&state.pool)
    .await?;

    let basis = rtdb_server::quota::UsageCache::measure(&state.pool, &db).await?;
    assert!(
        old_basis > i64::try_from(basis)?,
        "change log must have charged the old basis: {old_basis} vs {basis}"
    );
    assert_eq!(
        i64::try_from(basis)? + log_tables + blob_disk,
        old_basis + blob_logical,
        "basis = doc-disk + blob-logical; excluded set is exactly the log tables + blob disk"
    );

    // Admin stats must report the same basis enforcement acts on.
    let addr = crate::common::spawn_app(state.clone()).await;
    let resp = crate::common::admin_get(addr, &format!("/admin/dbs/{db}/stats")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(
        body["storageUsedBytes"].as_u64(),
        Some(basis),
        "admin stats must match the enforcement basis"
    );
    Ok(())
}

// =====================================================================
// RT-005 regression (adversarial round 1, high): concurrent uploads each
// sampled the same stale `used` baseline and checked only their OWN
// running bytes, so parallel uploads stored many times the cap. Each
// upload now publishes its running total into a shared per-db in-flight
// counter and the per-chunk check reads baseline + shared total, so an
// upload whose bytes cross the cap aborts mid-stream and commits nothing.
// =====================================================================
#[tokio::test]
async fn parallel_uploads_cannot_overshoot_the_storage_quota() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;
    let addr = crate::common::spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    let cap: u64 = 1024 * 1024;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: cap,
        ..crate::common::test_hot()
    }));

    // Five parallel 2.4 MB uploads (4 x 600 KB body halves so the streamed
    // total crosses the 1 MiB cap mid-upload even when the server processes
    // the requests back-to-back) with distinct random bodies, so the
    // content-hash dedup cannot collapse them.
    let client = reqwest::Client::new();
    let db_name = db.as_str().to_string();
    let mut handles = Vec::new();
    for i in 0..5u8 {
        let client = client.clone();
        let token = token.clone();
        let db = db_name.clone();
        let url = format!("http://{addr}/api/storage/{db}");
        let mut body = vec![0u8; 4 * 600 * 1024];
        let seed = uuid::Uuid::new_v4();
        for (j, byte) in body.iter_mut().enumerate() {
            *byte = i
                .wrapping_mul(31)
                .wrapping_add((j / 64) as u8)
                .wrapping_add(seed.as_bytes()[j % 16]);
        }
        handles.push(tokio::spawn(async move {
            client
                .post(url)
                .bearer_auth(token)
                .header("content-type", "application/octet-stream")
                .body(body)
                .send()
                .await
                .expect("upload request completes")
        }));
    }
    let mut accepted = 0usize;
    for h in handles {
        let resp = h.await?;
        if resp.status() == StatusCode::OK {
            accepted += 1;
        }
    }
    assert!(
        accepted == 0,
        "every upload is 2.4x the cap — none may complete, got {accepted} accepted"
    );

    let used = rtdb_server::quota::UsageCache::measure(&state.pool, &db).await?;
    // Aborted uploads commit nothing; at most the accepted prefix bytes of
    // the first chunks land.
    assert!(
        (used as u64) <= cap,
        "stored {used} bytes against a {cap} cap — overshoot commits nothing"
    );
    Ok(())
}

// RT-005 sequential bound: three back-to-back 400 KB uploads against a
// 1 MiB cap — the third must 507 (baseline refresh + shared counter).
#[tokio::test]
async fn sequential_uploads_are_bounded_by_the_refreshed_baseline() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("warn"))
        .with_test_writer()
        .try_init();
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;
    let addr = crate::common::spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1024 * 1024,
        ..crate::common::test_hot()
    }));
    let client = reqwest::Client::new();
    let db_name = db.as_str().to_string();
    for i in 0..3 {
        let mut body = vec![0u8; 400 * 1024];
        let seed = uuid::Uuid::new_v4();
        for (j, byte) in body.iter_mut().enumerate() {
            *byte = (i as u8)
                .wrapping_mul(31)
                .wrapping_add((j / 64) as u8)
                .wrapping_add(seed.as_bytes()[j % 16]);
        }
        let resp = client
            .post(format!("http://{addr}/api/storage/{db_name}"))
            .bearer_auth(&token)
            .header("content-type", "application/octet-stream")
            .body(body)
            .send()
            .await?;
        let status = resp.status();
        eprintln!("DEBUG upload {i}: {status}");
        if i == 2 {
            assert_eq!(
                status,
                reqwest::StatusCode::INSUFFICIENT_STORAGE,
                "the third 400 KB upload must cross the 1 MiB cap and 507"
            );
        }
    }
    let used = rtdb_server::quota::UsageCache::measure(&state.pool, &db).await?;
    assert!(
        used <= 1024 * 1024,
        "sequential uploads must be bounded by the cap, stored {used}"
    );
    Ok(())
}

// RT-005 cross-upload sharing: two concurrent 600 KB uploads against a
// 1 MiB cap — combined in-flight bytes (1.2 MB) exceed the cap, and in the
// serialized ordering the second upload's refreshed baseline (600 KB) plus
// its own 600 KB also exceeds it. Either way at most ONE may complete.
#[tokio::test]
async fn concurrent_under_cap_uploads_trip_the_shared_counter() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("warn"))
        .with_test_writer()
        .try_init();
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;
    let addr = crate::common::spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1024 * 1024,
        ..crate::common::test_hot()
    }));
    let client = reqwest::Client::new();
    let db_name = db.as_str().to_string();
    let make_body = |i: u8| {
        let seed = uuid::Uuid::new_v4();
        let mut body = vec![0u8; 600 * 1024];
        for (j, byte) in body.iter_mut().enumerate() {
            *byte = i
                .wrapping_mul(37)
                .wrapping_add((j / 64) as u8)
                .wrapping_add(seed.as_bytes()[j % 16]);
        }
        body
    };
    let upload = |i: u8| {
        let client = client.clone();
        let token = token.clone();
        let db = db_name.clone();
        async move {
            client
                .post(format!("http://{addr}/api/storage/{db}"))
                .bearer_auth(&token)
                .header("content-type", "application/octet-stream")
                .body(make_body(i))
                .send()
                .await
                .expect("upload completes")
                .status()
        }
    };
    let (s0, s1) = tokio::join!(upload(1), upload(2));
    eprintln!("DEBUG statuses: {s0} {s1}");
    let accepted = [s0, s1].iter().filter(|s| **s == StatusCode::OK).count();
    assert!(
        accepted <= 1,
        "two 600 KB uploads cannot both fit a 1 MiB cap, got {accepted} accepted"
    );
    Ok(())
}

/// The retry of a write that committed replays it even when the database has
/// since gone over its storage cap.
#[tokio::test]
async fn a_keyed_retry_replays_over_the_storage_cap() -> anyhow::Result<()> {
    let state = crate::common::test_state().await;
    let db = crate::common::fresh_db(&state).await;
    let committers = &state.realtime.committers;
    let send = |key: &str, order: f64| {
        committers.mutate(
            &db,
            Some(key.to_string()),
            insert_work_item("backlog", order),
            PrincipalCtx::bypass(),
        )
    };
    let first = send("k1", 1.0).await?;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1,
        ..crate::common::test_hot()
    }));

    assert_eq!(send("k1", 1.0).await?.results, first.results);
    let err = send("k1", 2.0).await.expect_err("same key, new payload");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::IdempotencyMismatch);
    let err = send("k2", 3.0).await.expect_err("new key over the cap");
    assert_eq!(err.code, rtdb_server::error::ErrorCode::QuotaExceeded);
    assert_eq!(work_item_rows(&state.pool, db.as_str()).await?, 1);
    Ok(())
}

/// r2-lifecycle-2-01: a job that fires over the storage cap fails like any
/// other fire (a recurring job keeps its schedule, a one-shot ends in error),
/// and a delete-only job or workflow step runs, as `/api/mutate` would.
#[tokio::test]
async fn over_cap_fires_keep_recurrence_and_admit_delete_only_work() -> anyhow::Result<()> {
    use rtdb_server::protocol::{ScheduleStatus, WorkflowSpec, WorkflowStatus};
    use rtdb_server::{scheduler, workflows};

    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: 1,
        ..test_hot()
    }));
    let grow = insert_work_item("backlog", 1.0);
    let shrink: Transaction = serde_json::from_value(serde_json::json!({ "steps": [ {
        "op": "deleteByQuery", "table": "projects",
        "filter": { "op": "eq", "field": "name", "value": "none" }, "limit": 1 } ] }))?;
    let add = async |kind: &str, txn: &Transaction| {
        let cron = (kind == "cron").then_some("* * * * *");
        let every = (kind == "interval").then_some(3_600_000);
        scheduler::insert(
            &pool, &db, kind, 1, txn, cron, every, None, false, None, None,
        )
        .await
    };
    let cron = add("cron", &grow).await?;
    let interval = add("interval", &grow).await?;
    let once = add("oneshot", &grow).await?;
    let delete = add("interval", &shrink).await?;
    workflows::ensure_table(&pool, &db).await?;
    let spec: WorkflowSpec = serde_json::from_value(serde_json::json!({
        "name": "free", "steps": [ { "txn": shrink, "retry": { "maxAttempts": 1 } } ]
    }))?;
    let run = workflows::insert(&pool, &db, &spec, None).await?;
    // Starts the committer and with it the per-db scheduler.
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            Transaction { steps: vec![] },
            PrincipalCtx::bypass(),
        )
        .await?;

    // The list that satisfied the wait: the cron job may be `running` again in
    // a later read.
    let seen = std::cell::RefCell::new(Vec::new());
    let settled = crate::common::wait_until(std::time::Duration::from_secs(120), || async {
        let jobs = scheduler::list(&pool, &db).await.unwrap_or_default();
        let ran = jobs.len() == 4
            && jobs.iter().all(|j| {
                j.status != ScheduleStatus::Running && (j.last_error.is_some() || j.fired_count > 0)
            });
        *seen.borrow_mut() = jobs;
        let done = workflows::get(&pool, &db, &run).await.ok().flatten();
        ran && done.is_some_and(|w| {
            matches!(
                w.info.status,
                WorkflowStatus::Success | WorkflowStatus::Failed
            )
        })
    })
    .await;
    let jobs = seen.into_inner();
    assert!(settled, "{jobs:?}");
    let job = |id: &str| jobs.iter().find(|j| j.id == id).expect("job");
    for id in [&cron, &interval] {
        assert_eq!(job(id).status, ScheduleStatus::Pending, "{:?}", job(id));
        assert!(job(id).due_at > 1 && job(id).last_error.is_some());
    }
    assert_eq!(job(&once).status, ScheduleStatus::Error);
    assert_eq!(job(&delete).fired_count, 1, "{:?}", job(&delete));
    let done = workflows::get(&pool, &db, &run).await?.expect("run");
    assert_eq!(done.info.status, WorkflowStatus::Success);
    Ok(())
}
