use crate::common::{fresh_db, test_state};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::mutation_log;
use rtdb_server::txn::{Step, Transaction};

fn valid_project_doc() -> serde_json::Map<String, serde_json::Value> {
    serde_json::json!({
        "name": "Alpha",
        "description": null,
        "status": "active",
        "tags": ["a", "b"],
        "updatedAt": 1.0
    })
    .as_object()
    .expect("json object")
    .clone()
}

#[tokio::test]
async fn check_returns_none_when_absent() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let result = mutation_log::check(&state.pool, &db, "mut-1", HASH).await?;
    assert_eq!(result, mutation_log::IdemLookup::Absent);

    Ok(())
}

/// The fingerprint every store/check pair in this file uses — the
/// semantics under test never compare two DIFFERENT hashes.
const HASH: &str = "test-payload-hash";

#[tokio::test]
async fn store_then_check_returns_cached_results() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let results = vec![serde_json::json!({"id": "abc123"})];
    mutation_log::store(
        &state.pool,
        &db,
        "mut-2",
        HASH,
        &results,
        mutation_log::DEFAULT_DEDUP_TTL_MS,
    )
    .await?;

    let cached = mutation_log::check(&state.pool, &db, "mut-2", HASH).await?;
    assert_eq!(cached, mutation_log::IdemLookup::Hit(results));

    Ok(())
}

#[tokio::test]
async fn expired_entry_returns_none() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let results = vec![serde_json::json!({"id": "xyz789"})];
    mutation_log::store(&state.pool, &db, "mut-3", HASH, &results, 1).await?;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let cached = mutation_log::check(&state.pool, &db, "mut-3", HASH).await?;
    assert_eq!(cached, mutation_log::IdemLookup::Absent);

    Ok(())
}

#[tokio::test]
async fn same_mut_id_dedups_and_replays_cached_result() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };

    let first = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("retry-key-1".to_string()),
            txn.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;
    let second = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("retry-key-1".to_string()),
            txn.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;

    assert_eq!(first.results, second.results);

    let pg_schema = format!("db_{db}");
    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(count.0, 1);

    Ok(())
}

#[tokio::test]
async fn no_mut_id_does_not_dedup() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };

    state
        .realtime
        .committers
        .mutate(&db, None, txn.clone(), PrincipalCtx::bypass())
        .await?;
    state
        .realtime
        .committers
        .mutate(&db, None, txn.clone(), PrincipalCtx::bypass())
        .await?;

    let pg_schema = format!("db_{db}");
    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(count.0, 2);

    Ok(())
}

#[tokio::test]
async fn empty_string_idempotency_key_is_treated_as_absent() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };

    state
        .realtime
        .committers
        .mutate(
            &db,
            Some(String::new()),
            txn.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            Some(String::new()),
            txn.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;

    let pg_schema = format!("db_{db}");
    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(count.0, 2);

    Ok(())
}

#[tokio::test]
async fn expired_mut_id_re_executes() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };

    mutation_log::store(&state.pool, &db, "retry-key-2", HASH, &[], 0).await?;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    state
        .realtime
        .committers
        .mutate(
            &db,
            Some("retry-key-2".to_string()),
            txn.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;

    let pg_schema = format!("db_{db}");
    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(count.0, 1);

    Ok(())
}

// ARC-003: the dedup row commits in the SAME transaction as the write, so
// the `mutations` row is visible the instant the write is — no post-commit
// cache-fill window a crash or takeover resubmit could fall into. A retry
// under the same key replays the cached results and applies nothing.
#[tokio::test]
async fn dedup_row_commits_atomically_with_the_write() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };

    let first = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("atomic-key".to_string()),
            txn.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;

    // No delay, no cleanup tick: the row must already be committed alongside
    // the document write.
    let pg_schema = format!("db_{db}");
    let row: (serde_json::Value, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT result, expires_at FROM \"{pg_schema}\".mutation_cache_v2 WHERE mut_id = '[null,null,\"atomic-key\"]'"
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(row.0, serde_json::to_value(&first.results)?);
    assert!(row.1 > rtdb_server::db::now_ms());

    // Retry with no second write; version unchanged.
    let second = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("atomic-key".to_string()),
            txn,
            PrincipalCtx::bypass(),
        )
        .await?;
    assert_eq!(first.results, second.results);
    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(count.0, 1);

    Ok(())
}

// ARC-003: a pre-existing dedup row makes a concurrent execution replay
// instead of double-applying. `execute_txn` is called directly with the
// `idem` tuple (bypassing the arm's `check` fast path) to prove the in-
// transaction conflict detection rolls the second execution back.
#[tokio::test]
async fn pre_existing_key_row_replays_instead_of_double_applying() -> anyhow::Result<()> {
    use rtdb_server::schema::SchemaDef;

    let state = test_state().await;
    let db = fresh_db(&state).await;
    let schema: SchemaDef =
        serde_json::from_value(crate::common::kanban_schema_json()).expect("parse kanban schema");

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };

    // Seed a still-live sentinel row for the key — as if another execution
    // already committed under it.
    let sentinel = vec![serde_json::json!({"replayed": true})];
    mutation_log::store(
        &state.pool,
        &db,
        "race-key",
        HASH,
        &sentinel,
        mutation_log::DEFAULT_DEDUP_TTL_MS,
    )
    .await?;

    let err = rtdb_server::txn::test_support::execute_txn(
        &state.pool,
        &db,
        &schema,
        &txn,
        &PrincipalCtx::bypass(),
        Some(("race-key", mutation_log::DEFAULT_DEDUP_TTL_MS)),
    )
    .await
    .expect_err("must be rejected as a replay");
    assert!(
        rtdb_server::txn::is_idempotency_replay(&err),
        "expected the idempotency-replay marker, got {err:?}"
    );

    // The second execution's write rolled back: still zero documents, and the
    // sentinel row is untouched.
    let pg_schema = format!("db_{db}");
    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(count.0, 0);
    let cached = mutation_log::check(&state.pool, &db, "race-key", HASH).await?;
    assert_eq!(cached, mutation_log::IdemLookup::Hit(sentinel));

    Ok(())
}

// IMP-004: an idempotency key reused with a DIFFERENT payload answers the
// IDEMPOTENCY_MISMATCH envelope (HTTP 409) — never the stale result. The
// same key with the SAME payload still replays, executing nothing.
#[tokio::test]
async fn same_key_different_payload_answers_mismatch_never_stale_result() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let txn_a = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };
    let first = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("k1".into()),
            txn_a.clone(),
            PrincipalCtx::bypass(),
        )
        .await?;

    // Same key, different payload: the mismatch envelope names the key and
    // never replays the first result.
    let txn_b = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: {
                let mut doc = valid_project_doc();
                doc.insert("name".to_string(), serde_json::json!("Beta"));
                doc
            },
        }],
    };
    let err = state
        .realtime
        .committers
        .mutate(&db, Some("k1".into()), txn_b, PrincipalCtx::bypass())
        .await
        .expect_err("key reuse with a different payload must be a mismatch");
    assert_eq!(
        err.code,
        rtdb_server::error::ErrorCode::IdempotencyMismatch,
        "got: {err}"
    );
    assert!(err.message.contains("k1"), "message names the key: {err}");

    // Same key, SAME payload: the stored result replays verbatim (fingerprint
    // equal) and nothing re-executed — still exactly one document.
    let replay = state
        .realtime
        .committers
        .mutate(&db, Some("k1".into()), txn_a, PrincipalCtx::bypass())
        .await?;
    assert_eq!(replay.results, first.results);

    let (n,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"db_{db}\".\"t_projects\""
    )))
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(n, 1, "neither the mismatch nor the replay re-executed");
    Ok(())
}

// IMP-004: a dedup row written BEFORE the fingerprint column (stored hash
// NULL) still replays — the first post-upgrade reuse under that key keeps
// the pre-upgrade semantics instead of manufacturing a mismatch.
#[tokio::test]
async fn legacy_row_without_fingerprint_still_replays() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let results = vec![serde_json::json!({"legacy": true})];
    // The arm namespaces every caller key as [hostCapability, token/user id,
    // rawKey] — a bypass principal encodes to [null,null,"legacy-key"].
    let encoded_key = serde_json::json!([
        serde_json::Value::Null,
        serde_json::Value::Null,
        "legacy-key"
    ])
    .to_string();
    mutation_log::store(
        &state.pool,
        &db,
        &encoded_key,
        "",
        &results,
        mutation_log::DEFAULT_DEDUP_TTL_MS,
    )
    .await?;
    // Store wrote an empty-string hash; blank it to synthesize the
    // pre-fingerprint row shape.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"db_{db}\".mutation_cache_v2 SET payload_hash = NULL WHERE mut_id = $1"
    )))
    .bind(&encoded_key)
    .execute(&state.pool)
    .await?;

    let row: Option<(Option<String>,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT payload_hash FROM \"db_{db}\".mutation_cache_v2 WHERE mut_id = $1"
    )))
    .bind(&encoded_key)
    .fetch_optional(&state.pool)
    .await?;
    assert_eq!(row, Some((None,)), "sentinel row exists with a NULL hash");

    let probe: (Option<serde_json::Value>, Option<String>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT result, payload_hash FROM \"db_{db}\".mutation_cache_v2 WHERE mut_id = $1 AND expires_at > $2"
    )))
    .bind(&encoded_key)
    .bind(rtdb_server::db::now_ms())
    .fetch_one(&state.pool)
    .await?;
    assert!(
        probe.0.is_some(),
        "the preamble's exact SELECT must hit: {probe:?}"
    );

    let txn = Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        }],
    };
    let outcome = state
        .realtime
        .committers
        .mutate(&db, Some("legacy-key".into()), txn, PrincipalCtx::bypass())
        .await?;
    assert_eq!(outcome.results, results, "legacy row replays");
    Ok(())
}

/// A TTL near `i64::MAX` is a valid "keep forever": the expiry must saturate
/// instead of wrapping into the past.
#[tokio::test]
async fn a_huge_ttl_keeps_the_entry() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let results = vec![serde_json::json!({"id": "forever"})];

    mutation_log::store(&state.pool, &db, "mut-pool", HASH, &results, i64::MAX).await?;
    let mut conn = state.pool.acquire().await?;
    mutation_log::store_on(&mut conn, &db, "mut-conn", HASH, &results, i64::MAX).await?;
    // The test pool is small: hand the connection back before reading.
    drop(conn);

    for key in ["mut-pool", "mut-conn"] {
        let cached = mutation_log::check(&state.pool, &db, key, HASH).await?;
        assert_eq!(
            cached,
            mutation_log::IdemLookup::Hit(results.clone()),
            "{key}"
        );
    }
    Ok(())
}

/// A retention above `i64::MAX` must not wrap negative and empty the log.
#[tokio::test]
async fn a_huge_change_log_retention_keeps_the_log() {
    assert_eq!(mutation_log::retention_rows(usize::MAX), i64::MAX);
    assert_eq!(mutation_log::retention_rows(100_000), 100_000);
    assert_eq!(mutation_log::retention_rows(0), 0);
}
