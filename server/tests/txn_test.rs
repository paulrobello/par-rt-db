use std::collections::BTreeSet;
use std::sync::Arc;

use crate::common::{fresh_db, kanban_schema_json, test_state};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl;
use rtdb_server::error::ErrorCode;
use rtdb_server::query::{FilterExpr, Query, QueryResult, execute_query};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{MAX_AFFECTED_ROWS_PER_TXN, MAX_BY_QUERY_STEPS_PER_TXN, Step, Transaction};
use sqlx::PgPool;

fn kanban_schema() -> SchemaDef {
    serde_json::from_value(kanban_schema_json()).expect("parse kanban schema")
}

fn doc(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().expect("json object").clone()
}

fn valid_project_doc() -> serde_json::Map<String, serde_json::Value> {
    doc(serde_json::json!({
        "name": "Alpha",
        "description": null,
        "status": "active",
        "tags": ["a", "b"],
        "updatedAt": 1.0
    }))
}

// (a) insert row + typed columns populated.
#[tokio::test]
async fn insert_populates_typed_columns() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    assert_eq!(
        outcome.write_set.tables,
        BTreeSet::from(["projects".to_string()])
    );
    let id = outcome.results[0]["id"]
        .as_str()
        .expect("id string")
        .to_string();

    let pg_schema = format!("db_{db}");
    let row: (String, String, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"f_name\", \"f_status\", \"created_at\" FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.0, "Alpha");
    assert_eq!(row.1, "active");
    assert!(row.2 > 0);

    Ok(())
}

// (b) patch merges + bumps version + updates f_status.
#[tokio::test]
async fn patch_merges_bumps_version_and_updates_indexed_column() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut fields = serde_json::Map::new();
    fields.insert("status".to_string(), serde_json::json!("paused"));
    fields.insert("updatedAt".to_string(), serde_json::json!(2.0));

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "projects".to_string(),
                id: id.clone(),
                fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    assert_eq!(outcome.results, vec![serde_json::Value::Null]);

    let pg_schema = format!("db_{db}");
    let row: (String, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"f_status\", \"version\" FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.0, "paused");
    assert_eq!(row.1, 2);

    Ok(())
}

// (c) patch null clears optional completedAt (not an indexed field: check `doc` jsonb only).
#[tokio::test]
async fn patch_null_clears_optional_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "workItems".to_string(),
                doc: doc(serde_json::json!({
                    "projectId": "0".repeat(32),
                    "title": "Do it",
                    "status": "backlog",
                    "order": 1.0,
                    "completedAt": 5.0
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut fields = serde_json::Map::new();
    fields.insert("completedAt".to_string(), serde_json::Value::Null);

    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "workItems".to_string(),
                id: id.clone(),
                fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let pg_schema = format!("db_{db}");
    let row: (serde_json::Value,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"doc\" FROM \"{pg_schema}\".\"t_workitems\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert!(
        !row.0
            .as_object()
            .expect("doc obj")
            .contains_key("completedAt")
    );

    Ok(())
}

// (c2) C6: an inserted explicit null for an optional field is stripped, not stored — the
// same "absent" shape a patch-to-null produces (see (c) above), both in the stored doc and
// in query results.
#[tokio::test]
async fn insert_strips_explicit_null_optional_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(), // "description": null
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let pg_schema = format!("db_{db}");
    let row: (serde_json::Value,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"doc\" FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert!(
        !row.0
            .as_object()
            .expect("doc obj")
            .contains_key("description")
    );

    let query_result = rtdb_server::query::execute_query(
        &pool,
        &db,
        &schema,
        &rtdb_server::query::Query {
            lookups: Vec::new(),
            table: "projects".to_string(),
            get: Some(id),
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: false,
            count: false,
            distinct: false,
            paginate: None,
            filter: None,
            search: None,
            vector_search: None,
            hybrid_search: None,
            fields: None,
            aggregate: None,
        },
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match query_result {
        rtdb_server::query::QueryResult::Doc(Some(value)) => {
            assert!(
                value
                    .as_object()
                    .expect("doc obj")
                    .get("description")
                    .is_none()
            );
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }

    Ok(())
}

// (d) patch unknown field -> SchemaViolation (422).
#[tokio::test]
async fn patch_unknown_field_is_schema_violation() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut fields = serde_json::Map::new();
    fields.insert("bogus".to_string(), serde_json::json!(true));

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "projects".to_string(),
                id,
                fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected schema violation");
    assert_eq!(err.code, ErrorCode::SchemaViolation);

    Ok(())
}

// (d2) replace fully overwrites doc, recomputes every typed column, bumps version. The
// replacement omits the optional `description` the original doc had, to prove this is a true
// full-document overwrite and not a merge: a `patch`-style merge would leave an untouched field
// alone, but `replace` must drop it since it isn't part of the new document.
#[tokio::test]
async fn replace_overwrites_doc_updates_typed_columns_and_bumps_version() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: doc(serde_json::json!({
                    "name": "Alpha",
                    "description": "original description",
                    "status": "active",
                    "tags": ["a", "b"],
                    "updatedAt": 1.0
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let replacement = doc(serde_json::json!({
        "name": "Beta",
        "status": "paused",
        "tags": ["z"],
        "updatedAt": 9.0
    }));

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Replace {
                table: "projects".to_string(),
                id: id.clone(),
                doc: replacement,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    assert_eq!(outcome.results, vec![serde_json::Value::Null]);
    assert_eq!(
        outcome.write_set.tables,
        BTreeSet::from(["projects".to_string()])
    );

    let pg_schema = format!("db_{db}");
    let row: (String, String, i64, serde_json::Value) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"f_name\", \"f_status\", \"version\", \"doc\" FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.0, "Beta");
    assert_eq!(row.1, "paused");
    assert_eq!(row.2, 2);
    assert!(
        !row.3
            .as_object()
            .expect("doc obj")
            .contains_key("description")
    );

    Ok(())
}

// (d3) replace on a missing id -> NotFound (404).
#[tokio::test]
async fn replace_missing_id_returns_not_found() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Replace {
                table: "projects".to_string(),
                id: "0".repeat(32),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected not found");
    assert_eq!(err.code, ErrorCode::NotFound);

    Ok(())
}

// (d4) replace with a doc violating the schema -> SchemaViolation (422).
#[tokio::test]
async fn replace_schema_violation_is_rejected() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let bad_doc = doc(serde_json::json!({
        "name": "Beta",
        "description": null,
        "status": "not-a-valid-status",
        "tags": ["z"],
        "updatedAt": 9.0
    }));

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Replace {
                table: "projects".to_string(),
                id,
                doc: bad_doc,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected schema violation");
    assert_eq!(err.code, ErrorCode::SchemaViolation);

    Ok(())
}

// (d5) replace inside a multi-step txn rolled back by a later failed step.
#[tokio::test]
async fn replace_rolled_back_by_later_failed_step() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let replacement = doc(serde_json::json!({
        "name": "Beta",
        "description": null,
        "status": "paused",
        "tags": ["z"],
        "updatedAt": 9.0
    }));

    let txn = Transaction {
        steps: vec![
            Step::Replace {
                table: "projects".to_string(),
                id: id.clone(),
                doc: replacement,
            },
            Step::Delete {
                table: "projects".to_string(),
                id: "0".repeat(32),
            },
        ],
    };

    let result = execute_txn(&pool, &db, &schema, &txn, &PrincipalCtx::bypass(), None).await;
    let err = result.expect_err("missing target doc must fail the step");
    assert_eq!(err.code, ErrorCode::NotFound);

    let pg_schema = format!("db_{db}");
    let row: (String, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"f_name\", \"version\" FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.0, "Alpha");
    assert_eq!(row.1, 1);

    Ok(())
}

// (e) delete.
#[tokio::test]
async fn delete_removes_row() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Delete {
                table: "projects".to_string(),
                id: id.clone(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    assert_eq!(outcome.results, vec![serde_json::Value::Null]);
    assert_eq!(
        outcome.write_set.tables,
        BTreeSet::from(["projects".to_string()])
    );

    let pg_schema = format!("db_{db}");
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, 0);

    Ok(())
}

// (f) delete missing -> NotFound (404).
#[tokio::test]
async fn delete_missing_returns_not_found() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Delete {
                table: "projects".to_string(),
                id: "0".repeat(32),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected not found");
    assert_eq!(err.code, ErrorCode::NotFound);

    Ok(())
}

// (g) atomicity: [insert projects, patch(bad id)] -> error AND projects table has zero rows.
#[tokio::test]
async fn failed_step_rolls_back_earlier_steps_in_same_txn() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let txn = Transaction {
        steps: vec![
            Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            },
            Step::Patch {
                table: "projects".to_string(),
                id: "0".repeat(32),
                fields: serde_json::Map::new(),
            },
        ],
    };

    let result = execute_txn(&pool, &db, &schema, &txn, &PrincipalCtx::bypass(), None).await;
    let err = result.expect_err("missing target doc must fail the step");
    assert_eq!(err.code, ErrorCode::NotFound);

    let pg_schema = format!("db_{db}");
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{pg_schema}\".\"t_projects\""
    )))
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, 0);

    Ok(())
}

// (h) expectVersion ok / mismatch (409).
#[tokio::test]
async fn expect_version_ok_and_mismatch() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::ExpectVersion {
                table: "projects".to_string(),
                id: id.clone(),
                version: 1,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::ExpectVersion {
                table: "projects".to_string(),
                id,
                version: 2,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected precondition failed");
    assert_eq!(err.code, ErrorCode::PreconditionFailed);

    Ok(())
}

// (i) expectAbsent on by_name: free, then occupied.
#[tokio::test]
async fn expect_absent_free_then_occupied() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::ExpectAbsent {
                table: "projects".to_string(),
                index: "by_name".to_string(),
                eq: vec![serde_json::json!("Alpha")],
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::ExpectAbsent {
                table: "projects".to_string(),
                index: "by_name".to_string(),
                eq: vec![serde_json::json!("Alpha")],
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected precondition failed");
    assert_eq!(err.code, ErrorCode::PreconditionFailed);

    Ok(())
}

// (j) upsert insert-path then patch-path on by_name.
#[tokio::test]
async fn upsert_inserts_then_patches_on_by_name() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_doc = valid_project_doc();

    let outcome1 = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Upsert {
                table: "projects".to_string(),
                index: "by_name".to_string(),
                eq: vec![serde_json::json!("Alpha")],
                insert: insert_doc.clone(),
                patch: serde_json::Map::new(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    assert_eq!(outcome1.results[0]["inserted"], serde_json::json!(true));
    let id = outcome1.results[0]["id"].as_str().expect("id").to_string();

    let mut patch_fields = serde_json::Map::new();
    patch_fields.insert("status".to_string(), serde_json::json!("paused"));

    let outcome2 = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Upsert {
                table: "projects".to_string(),
                index: "by_name".to_string(),
                eq: vec![serde_json::json!("Alpha")],
                insert: insert_doc,
                patch: patch_fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    assert_eq!(outcome2.results[0]["inserted"], serde_json::json!(false));
    assert_eq!(outcome2.results[0]["id"], serde_json::json!(id));

    let pg_schema = format!("db_{db}");
    let status: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"f_status\" FROM \"{pg_schema}\".\"t_projects\" WHERE \"id\" = $1"
    )))
    .bind(&id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(status, "paused");

    Ok(())
}

// (k) eq arity mismatch (1 value on a 2-field index) -> BadRequest (400).
#[tokio::test]
async fn eq_arity_mismatch_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::ExpectAbsent {
                table: "workItems".to_string(),
                index: "by_project_and_status".to_string(),
                eq: vec![serde_json::json!("0".repeat(32))],
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (l) write_set correctness across a mixed txn.
#[tokio::test]
async fn write_set_reports_all_touched_tables() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let insert_project = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: valid_project_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let project_id = insert_project.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut patch_fields = serde_json::Map::new();
    patch_fields.insert("status".to_string(), serde_json::json!("paused"));

    let txn = Transaction {
        steps: vec![
            Step::Patch {
                table: "projects".to_string(),
                id: project_id.clone(),
                fields: patch_fields,
            },
            Step::Insert {
                table: "workItems".to_string(),
                doc: doc(serde_json::json!({
                    "projectId": project_id,
                    "title": "T",
                    "status": "backlog",
                    "order": 1.0,
                    "completedAt": null
                })),
            },
        ],
    };

    let outcome = execute_txn(&pool, &db, &schema, &txn, &PrincipalCtx::bypass(), None).await?;
    assert_eq!(
        outcome.write_set.tables,
        BTreeSet::from(["projects".to_string(), "workItems".to_string()])
    );

    Ok(())
}

// (m) upsert matching more than one row -> PreconditionFailed, exact message. `by_name` is a
// plain (non-unique) index, so two ordinary inserts can legitimately share a name.
#[tokio::test]
async fn upsert_multiple_matches_is_precondition_failed() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    for _ in 0..2 {
        execute_txn(
            &pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "projects".to_string(),
                    doc: valid_project_doc(),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await?;
    }

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Upsert {
                table: "projects".to_string(),
                index: "by_name".to_string(),
                eq: vec![serde_json::json!("Alpha")],
                insert: valid_project_doc(),
                patch: serde_json::Map::new(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected precondition failed");
    assert_eq!(err.code, ErrorCode::PreconditionFailed);
    assert_eq!(err.message, "upsert matched multiple documents");

    Ok(())
}

// (n) MAX_STEPS boundary: 1024 steps ok, 1025 -> BadRequest.
#[tokio::test]
async fn max_steps_boundary() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    // MAX_STEPS is 1024: a 1024-step txn commits, a 1025-step txn is rejected
    // up front (before any DB write) with BadRequest.
    let steps_256: Vec<Step> = (0..1024)
        .map(|_| Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        })
        .collect();
    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction { steps: steps_256 },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    assert_eq!(outcome.results.len(), 1024);

    let steps_257: Vec<Step> = (0..1025)
        .map(|_| Step::Insert {
            table: "projects".to_string(),
            doc: valid_project_doc(),
        })
        .collect();
    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction { steps: steps_257 },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// ---------------------------------------------------------------------------
// int64 index column recomputation on patch/replace — mirrors the
// Number→double precision path. Deviation from the brief: `fresh_db` always
// pushes the kanban schema, and pushing int64-only on top would be rejected
// as a destructive change, so we create the DB and push the int64 schema
// directly (same pattern as `search_test.rs::fresh_search_db`).
// ---------------------------------------------------------------------------

fn int64_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": {
            "events": {
                "fields": {
                    "ts": { "type": "int64" },
                    "kind": { "type": "string" }
                },
                "indexes": [{ "name": "by_ts", "fields": ["ts"] }]
            }
        }
    }))
    .expect("parse int64 schema")
}

async fn fresh_int64_db(state: &Arc<AppState>) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    ddl::push_schema(&state.pool, &name, int64_schema())
        .await
        .expect("push int64 schema");
    crate::common::wrap_test_db(name)
}

// patch must recompute the bigint column: insert ts:"5" (outside the gte 20
// window), patch to ts:"50" (inside), and a `gte("20")` query must then match.
#[tokio::test]
async fn patch_recomputes_int64_indexed_column() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "events".to_string(),
                doc: doc(serde_json::json!({ "ts": "5", "kind": "a" })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    // Pre-patch: ts=5, below the gte 20 window -> no match.
    let pre = rtdb_server::query::execute_query(
        &pool,
        &db,
        &schema,
        &rtdb_server::query::Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![],
            gt: None,
            gte: Some(serde_json::json!("20")),
            lt: None,
            lte: None,
            order: None,
            take: Some(10),
            unique: false,
            first: false,
            count: false,
            distinct: false,
            paginate: None,
            filter: None,
            search: None,
            vector_search: None,
            hybrid_search: None,
            fields: None,
            aggregate: None,
        },
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert!(matches!(
        pre,
        rtdb_server::query::QueryResult::Docs(ref ds) if ds.is_empty()
    ));

    // Patch ts -> 50; the f_ts bigint column must be recomputed.
    let mut fields = serde_json::Map::new();
    fields.insert("ts".to_string(), serde_json::json!("50"));
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "events".to_string(),
                id: id.clone(),
                fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    // Post-patch: ts=50, inside the gte 20 window -> match.
    let post = rtdb_server::query::execute_query(
        &pool,
        &db,
        &schema,
        &rtdb_server::query::Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![],
            gt: None,
            gte: Some(serde_json::json!("20")),
            lt: None,
            lte: None,
            order: None,
            take: Some(10),
            unique: false,
            first: false,
            count: false,
            distinct: false,
            paginate: None,
            filter: None,
            search: None,
            vector_search: None,
            hybrid_search: None,
            fields: None,
            aggregate: None,
        },
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match post {
        rtdb_server::query::QueryResult::Docs(ds) => {
            assert_eq!(ds.len(), 1);
            assert_eq!(ds[0]["kind"].as_str().expect("kind"), "a");
            assert_eq!(ds[0]["ts"].as_str().expect("ts"), "50");
        }
        other => panic!("expected Docs, got {other:?}"),
    }
    Ok(())
}

// replace must recompute the bigint column from the new doc body.
#[tokio::test]
async fn replace_recomputes_int64_indexed_column() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();

    let insert_outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "events".to_string(),
                doc: doc(serde_json::json!({ "ts": "5", "kind": "a" })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("id")
        .to_string();

    // Replace with ts=50; the f_ts bigint column must be recomputed.
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Replace {
                table: "events".to_string(),
                id: id.clone(),
                doc: doc(serde_json::json!({ "ts": "50", "kind": "b" })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let post = rtdb_server::query::execute_query(
        &pool,
        &db,
        &schema,
        &rtdb_server::query::Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![],
            gt: None,
            gte: Some(serde_json::json!("20")),
            lt: None,
            lte: None,
            order: None,
            take: Some(10),
            unique: false,
            first: false,
            count: false,
            distinct: false,
            paginate: None,
            filter: None,
            search: None,
            vector_search: None,
            hybrid_search: None,
            fields: None,
            aggregate: None,
        },
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match post {
        rtdb_server::query::QueryResult::Docs(ds) => {
            assert_eq!(ds.len(), 1);
            assert_eq!(ds[0]["kind"].as_str().expect("kind"), "b");
            assert_eq!(ds[0]["ts"].as_str().expect("ts"), "50");
        }
        other => panic!("expected Docs, got {other:?}"),
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// unique + partial-unique index enforcement (Task 5): proves a uniqueness
// violation on a runtime write (insert/patch against an already-created
// UNIQUE index) surfaces as CONFLICT (409) via the blanket `From<sqlx::Error>`
// 23505 mapping, and atomically rolls back the whole transaction. Mirrors the
// `fresh_int64_db` pattern (custom schema pushed directly — `fresh_db` always
// pushes the kanban schema). Task 4 already covered DDL-time introspection,
// the destructive-flip rejection, and the push-time dup pre-check; these target
// the runtime write path exclusively.
// ---------------------------------------------------------------------------

/// `email` + `n` fields with a UNIQUE btree index on `email`. Used by the
/// duplicate-insert and patch-collision tests.
fn unique_email_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": {
            "t": {
                "fields": {
                    "email": { "type": "string" },
                    "n": { "type": "number" }
                },
                "indexes": [{ "name": "by_email", "fields": ["email"], "unique": true }]
            }
        }
    }))
    .expect("parse unique_email schema")
}

async fn fresh_unique_email_db(state: &Arc<AppState>) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    ddl::push_schema(&state.pool, &name, unique_email_schema())
        .await
        .expect("push unique_email schema");
    crate::common::wrap_test_db(name)
}

/// `slug` + `deleted` fields with a UNIQUE partial index: uniqueness holds on
/// `(slug, deleted)` only among rows where `deleted = false` (the partial
/// predicate). Since every indexed row has `deleted = false`, this reduces to
/// "at most one non-deleted row per slug." Matches the shape Task 4's
/// introspection test used (`deleted` indexed so the predicate compiles to the
/// typed `f_deleted` column).
fn partial_unique_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": {
            "t": {
                "fields": {
                    "slug": { "type": "string" },
                    "deleted": { "type": "boolean" }
                },
                "indexes": [{
                    "name": "by_slug",
                    "fields": ["slug", "deleted"],
                    "unique": true,
                    "where": { "op": "eq", "field": "deleted", "value": false }
                }]
            }
        }
    }))
    .expect("parse partial_unique schema")
}

async fn fresh_partial_unique_db(state: &Arc<AppState>) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    ddl::push_schema(&state.pool, &name, partial_unique_schema())
        .await
        .expect("push partial_unique schema");
    crate::common::wrap_test_db(name)
}

// (o) duplicate insert on a unique index → CONFLICT (409), and the whole txn
// aborts. Rollback is proven by a direct `SELECT count(*)` afterwards: the
// table still holds exactly the one pre-collision row — the failed insert left
// no partial row behind.
#[tokio::test]
async fn duplicate_insert_on_unique_index_is_conflict_and_rolls_back() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_unique_email_db(&state).await;
    let schema = unique_email_schema();

    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "email": "a@x", "n": 1 })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    // Second insert with the same email -> CONFLICT, and the whole txn aborts.
    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "email": "a@x", "n": 2 })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected conflict");
    assert_eq!(err.code, ErrorCode::Conflict);

    // Rollback proof: the table still has exactly 1 row.
    let pg_schema = format!("db_{db}");
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{pg_schema}\".\"t_t\""
    )))
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, 1);

    Ok(())
}

// (p) partial unique: two excluded (predicate-failing) rows with the same key
// are allowed, but two predicate-matching rows collide → CONFLICT.
#[tokio::test]
async fn partial_unique_allows_excluded_duplicate() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_partial_unique_db(&state).await;
    let schema = partial_unique_schema();

    // Two rows, same slug, BOTH deleted (excluded by the predicate) -> allowed.
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "slug": "x", "deleted": true })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "slug": "x", "deleted": true })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    // A non-deleted row with the same slug is fine on its own.
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "slug": "x", "deleted": false })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    // A second non-deleted row with the same slug -> CONFLICT.
    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "slug": "x", "deleted": false })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected conflict");
    assert_eq!(err.code, ErrorCode::Conflict);

    Ok(())
}

// (q) patch that would create a collision → CONFLICT (409).
#[tokio::test]
async fn patch_creating_collision_is_conflict() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_unique_email_db(&state).await;
    let schema = unique_email_schema();

    let outcome_a = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "email": "a@x", "n": 1 })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let outcome_b = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "t".to_string(),
                doc: doc(serde_json::json!({ "email": "b@x", "n": 2 })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id_b = outcome_b.results[0]["id"].as_str().expect("id").to_string();
    let _ = outcome_a; // row a is the collision target; its id is not needed.

    // Patch b's email to collide with a's -> CONFLICT.
    let mut fields = serde_json::Map::new();
    fields.insert("email".to_string(), serde_json::json!("a@x"));

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "t".to_string(),
                id: id_b,
                fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected conflict");
    assert_eq!(err.code, ErrorCode::Conflict);

    Ok(())
}

// =============================================================================
// PatchByQuery / DeleteByQuery — predicate-driven bulk write steps.
// =============================================================================

/// Inserts one workItem with the given status/order under a fixed project id and
/// returns its id. `projectId` is a 32-hex id type (format-validated, not FK-enforced).
async fn insert_work_item_with(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    status: &str,
    order: f64,
) -> anyhow::Result<String> {
    let outcome = execute_txn(
        pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "workItems".to_string(),
                doc: doc(serde_json::json!({
                    "projectId": "a".repeat(32),
                    "title": "x",
                    "status": status,
                    "order": order,
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    Ok(outcome.results[0]["id"].as_str().expect("id").to_string())
}

/// `count` terminal over the `by_status` index — the cheapest verify read.
async fn count_by_status(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    status: &str,
) -> anyhow::Result<i64> {
    let q = Query {
        lookups: Vec::new(),
        table: "workItems".to_string(),
        get: None,
        index: Some("by_status".to_string()),
        eq: vec![serde_json::json!(status)],
        gt: None,
        gte: None,
        lt: None,
        lte: None,
        order: None,
        take: None,
        unique: false,
        first: false,
        count: true,
        distinct: false,
        aggregate: None,
        paginate: None,
        filter: None,
        search: None,
        vector_search: None,
        hybrid_search: None,
        fields: None,
    };
    match execute_query(pool, db, schema, &q, &PrincipalCtx::bypass(), false).await? {
        QueryResult::Count(n) => Ok(n),
        other => panic!("expected Count, got {other:?}"),
    }
}

// (byq-a) PatchByQuery patches every matching row and reports the count.
#[tokio::test]
async fn patch_by_query_updates_matching_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    insert_work_item_with(&pool, &db, &schema, "backlog", 1.0).await?;
    insert_work_item_with(&pool, &db, &schema, "backlog", 2.0).await?;
    insert_work_item_with(&pool, &db, &schema, "done", 3.0).await?;
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 2);

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::PatchByQuery {
                table: "workItems".to_string(),
                filter: FilterExpr::Eq {
                    field: "status".to_string(),
                    value: serde_json::json!("backlog"),
                },
                patch: doc(serde_json::json!({ "status": "done" })),
                limit: None,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    assert_eq!(outcome.results.len(), 1);
    assert_eq!(outcome.results[0]["patched"].as_u64(), Some(2));
    assert_eq!(outcome.results[0]["truncated"].as_bool(), Some(false));
    // Both backlog rows moved to done; none remain.
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 0);
    assert_eq!(count_by_status(&pool, &db, &schema, "done").await?, 3);
    Ok(())
}

// (byq-b) PatchByQuery caps at `limit` and reports `truncated` when more match.
#[tokio::test]
async fn patch_by_query_respects_limit_and_truncated() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    for i in 0..5 {
        insert_work_item_with(&pool, &db, &schema, "backlog", i as f64).await?;
    }

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::PatchByQuery {
                table: "workItems".to_string(),
                filter: FilterExpr::Eq {
                    field: "status".to_string(),
                    value: serde_json::json!("backlog"),
                },
                patch: doc(serde_json::json!({ "status": "done" })),
                limit: Some(3),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    assert_eq!(outcome.results[0]["patched"].as_u64(), Some(3));
    assert_eq!(outcome.results[0]["truncated"].as_bool(), Some(true));
    // 3 patched to done, 2 still backlog.
    assert_eq!(count_by_status(&pool, &db, &schema, "done").await?, 3);
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 2);
    Ok(())
}

// (byq-c) DeleteByQuery removes every matching row and reports the count.
#[tokio::test]
async fn delete_by_query_removes_matching_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    insert_work_item_with(&pool, &db, &schema, "backlog", 1.0).await?;
    insert_work_item_with(&pool, &db, &schema, "backlog", 2.0).await?;
    insert_work_item_with(&pool, &db, &schema, "done", 3.0).await?;

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::DeleteByQuery {
                table: "workItems".to_string(),
                filter: FilterExpr::Eq {
                    field: "status".to_string(),
                    value: serde_json::json!("backlog"),
                },
                limit: None,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    assert_eq!(outcome.results[0]["deleted"].as_u64(), Some(2));
    assert_eq!(outcome.results[0]["truncated"].as_bool(), Some(false));
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 0);
    assert_eq!(count_by_status(&pool, &db, &schema, "done").await?, 1);
    Ok(())
}

// (byq-d) DeleteByQuery respects `limit`/`truncated`.
#[tokio::test]
async fn delete_by_query_respects_limit_and_truncated() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    for i in 0..4 {
        insert_work_item_with(&pool, &db, &schema, "backlog", i as f64).await?;
    }

    let outcome = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::DeleteByQuery {
                table: "workItems".to_string(),
                filter: FilterExpr::Eq {
                    field: "status".to_string(),
                    value: serde_json::json!("backlog"),
                },
                limit: Some(2),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    assert_eq!(outcome.results[0]["deleted"].as_u64(), Some(2));
    assert_eq!(outcome.results[0]["truncated"].as_bool(), Some(true));
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 2);
    Ok(())
}

// =============================================================================
// SEC-104 — aggregate by-query budget. The two composite caps (by-query step
// count + worst-case affected-document total) close the ~1,000,000-row single-
// writer stall the audit describes (1024 by-query steps × MAX_BY_QUERY_ROWS).
// Both reject before any step executes, so an over-cap txn commits nothing.
// =============================================================================

// (byq-e) SEC-104: a txn exceeding MAX_BY_QUERY_STEPS_PER_TXN by-query steps is
// rejected pre-execution and commits nothing. This is the audit's worst case —
// 1024 PatchByQuery steps — now bounded at the step-count cap (16), which fires
// ahead of the affected-row budget.
#[tokio::test]
async fn sec104_rejects_over_budget_by_query_step_count() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    // Seed one row so "committed nothing" is observable: a rejected txn must
    // leave it intact (count stays 1, not 0).
    insert_work_item_with(&pool, &db, &schema, "backlog", 1.0).await?;
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 1);

    let over = MAX_BY_QUERY_STEPS_PER_TXN + 1;
    let steps: Vec<Step> = (0..over)
        .map(|_| Step::PatchByQuery {
            table: "workItems".to_string(),
            filter: FilterExpr::Eq {
                field: "status".to_string(),
                value: serde_json::json!("backlog"),
            },
            patch: doc(serde_json::json!({ "order": 9.0 })),
            limit: None,
        })
        .collect();

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction { steps },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("over-budget by-query step count must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);

    // Nothing committed: the seeded row is unchanged.
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 1);
    Ok(())
}

// (byq-f) SEC-104: a txn under the by-query step-count cap but over the
// aggregate affected-row budget is also rejected pre-execution. With the default
// per-step row cap (MAX_BY_QUERY_ROWS = 1000), 11 by-query steps at the default
// limit gives a worst case of 11_000 documents — over the 10_000 budget — while
// staying under the 16-step cap, so this exercises the affected-row guard
// specifically.
#[tokio::test]
async fn sec104_rejects_over_budget_aggregate_affected() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    insert_work_item_with(&pool, &db, &schema, "backlog", 1.0).await?;
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 1);

    // 11 by-query steps: under MAX_BY_QUERY_STEPS_PER_TXN (16), but
    // 11 * MAX_BY_QUERY_ROWS (1000) = 11_000 > MAX_AFFECTED_ROWS_PER_TXN (10_000).
    let by_query_steps = 11;
    assert!(by_query_steps <= MAX_BY_QUERY_STEPS_PER_TXN);
    assert!(
        by_query_steps * 1000 > MAX_AFFECTED_ROWS_PER_TXN,
        "fixture must actually exceed the aggregate budget"
    );

    let steps: Vec<Step> = (0..by_query_steps)
        .map(|_| Step::DeleteByQuery {
            table: "workItems".to_string(),
            filter: FilterExpr::Eq {
                field: "status".to_string(),
                value: serde_json::json!("backlog"),
            },
            limit: None,
        })
        .collect();

    let err = execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction { steps },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("over-budget aggregate affected-row total must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);

    // Nothing committed: the seeded row is unchanged.
    assert_eq!(count_by_status(&pool, &db, &schema, "backlog").await?, 1);
    Ok(())
}

// A registered db whose backing schema was dropped outside `delete-db`
// (leaked test rows, an operator DROP SCHEMA, a restore gone wrong) must
// answer NOT_FOUND, not the generic INTERNAL a raw 3F000 maps to — clients
// cannot tell a broken db from a broken server on a 500.
#[tokio::test]
async fn ops_on_schema_less_registered_db_are_not_found() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = crate::common::wrap_test_db(name);
    // Torn state: keep the registry row, drop the backing schema (what an
    // aborted run or a manual DROP SCHEMA leaves behind).
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{}\" CASCADE",
        ddl::pg_schema(&db)
    )))
    .execute(&state.pool)
    .await?;

    // Schema load answers "no schema" — same as a never-pushed db.
    let err = state
        .schemas
        .get(&state.pool, &db)
        .await
        .expect_err("schema load on a schema-less db must fail");
    assert_eq!(err.code, ErrorCode::NotFound);

    // The committer mutate arm surfaces the same NotFound, not INTERNAL.
    let err = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            Transaction {
                steps: vec![Step::Insert {
                    table: "t_workitems".to_string(),
                    doc: doc(serde_json::json!({ "name": "x", "status": "backlog" })),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await
        .expect_err("mutate on a schema-less db must fail");
    assert_eq!(err.code, ErrorCode::NotFound);
    Ok(())
}

// ---------------------------------------------------------------------------
// A broken or silent Postgres connection under a write, through a TCP relay.

mod relay {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[derive(Default)]
    pub struct Faults {
        /// Connections accepted before the last bump carry nothing any more.
        pub silent_before: AtomicU64,
        /// The COMMIT after the next `t_projects` insert reaches Postgres and its
        /// connection is then cut.
        pub cut_commit: AtomicBool,
        accepted: AtomicU64,
    }

    impl Faults {
        pub fn silence_open_connections(&self) {
            self.silent_before
                .store(self.accepted.load(Ordering::SeqCst), Ordering::SeqCst);
        }
    }

    /// A relay to the server of `url`, and the URL that goes through it.
    pub async fn start(url: &str) -> (String, Arc<Faults>) {
        let (head, tail) = url.rsplit_once('@').expect("user@host in the URL");
        let (host, path) = tail.split_once('/').expect("database in the URL");
        let upstream = host.to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let faults = Arc::new(Faults::default());
        let shared = faults.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(&upstream).await.unwrap();
                let number = shared.accepted.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(carry(client, server, number, shared.clone()));
            }
        });
        (format!("{head}@127.0.0.1:{port}/{path}"), faults)
    }

    async fn carry(mut client: TcpStream, mut server: TcpStream, number: u64, faults: Arc<Faults>) {
        let (mut up, mut down) = (vec![0; 65536], vec![0; 65536]);
        // Background tasks commit too, so only this write's COMMIT is cut.
        let mut inserted = false;
        loop {
            let silent = || number < faults.silent_before.load(Ordering::SeqCst);
            tokio::select! {
                read = client.read(&mut up) => {
                    let Ok(n @ 1..) = read else { return };
                    if silent() {
                        continue;
                    }
                    let has = |text: &[u8]| up[..n].windows(text.len()).any(|w| w == text);
                    inserted |= has(b"INSERT INTO") && has(b"t_projects");
                    let commit = inserted && has(b"COMMIT\0");
                    if server.write_all(&up[..n]).await.is_err() {
                        return;
                    }
                    if commit && faults.cut_commit.swap(false, Ordering::SeqCst) {
                        // Postgres has answered, so the write is durable.
                        let _ = server.read(&mut down).await;
                        return;
                    }
                }
                read = server.read(&mut down) => {
                    let Ok(n @ 1..) = read else { return };
                    if silent() {
                        continue;
                    }
                    if client.write_all(&down[..n]).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

async fn relayed_state() -> (Arc<AppState>, Arc<relay::Faults>) {
    let mut config = crate::common::test_config();
    let (url, faults) = relay::start(&config.database_url).await;
    config.database_url = url;
    let pool = crate::common::connect_and_bootstrap_pooled(&config.database_url, 8)
        .await
        .expect("connect through the relay");
    (
        AppState::new(pool, config, crate::common::test_hot()),
        faults,
    )
}

#[tokio::test]
async fn a_write_on_a_silent_connection_ends_and_frees_the_database() -> anyhow::Result<()> {
    let direct = test_state().await;
    let db = fresh_db(&direct).await;
    let schema = rtdb_server::ddl::pg_schema(&db);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION \"{schema}\".slow() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN IF NEW.doc->>'name' = 'slow' THEN
                   PERFORM pg_advisory_xact_lock(hashtext('{schema}'), 0);
               END IF;
               RETURN NEW; END $$;
         CREATE TRIGGER slow BEFORE INSERT ON \"{schema}\".\"t_projects\"
           FOR EACH ROW EXECUTE FUNCTION \"{schema}\".slow()"
    )))
    .execute(&direct.pool)
    .await?;
    // Holds the slow write inside its transaction until the relay is silent.
    let mut gate = <sqlx::PgConnection as sqlx::Connection>::connect(
        &crate::common::test_config().database_url,
    )
    .await?;
    sqlx::query("SELECT pg_advisory_lock(hashtext($1), 0)")
        .bind(&schema)
        .execute(&mut gate)
        .await?;
    let (state, faults) = relayed_state().await;
    let write = |name: &str| {
        let mut project = valid_project_doc();
        project.insert("name".into(), name.into());
        let txn = Transaction {
            steps: vec![Step::Insert {
                table: "projects".into(),
                doc: project,
            }],
        };
        let committers = state.realtime.committers.clone();
        let db = db.to_string();
        async move {
            committers
                .mutate(&db, None, txn, PrincipalCtx::bypass())
                .await
        }
    };
    let stuck = tokio::spawn(write("slow"));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
         AND classid = hashtext($1)::oid AND objid = 0 AND objsubid = 2)",
    )
    .bind(&schema)
    .fetch_one(&mut gate)
    .await?
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the write never reached the trigger"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    faults.silence_open_connections();
    sqlx::Connection::close(gate).await?;
    // The write itself may take 75 s by design.
    let limit = std::time::Duration::from_secs(300);
    let err = tokio::time::timeout(limit, stuck)
        .await??
        .expect_err("the silent write cannot have succeeded");
    assert_eq!(err.code, ErrorCode::Overloaded, "{err}");
    tokio::time::timeout(limit, write("after")).await??;
    Ok(())
}

#[tokio::test]
async fn a_commit_with_an_unknown_outcome_still_reaches_subscribers() -> anyhow::Result<()> {
    use rtdb_server::ws::FrameRecvExt;

    let direct = test_state().await;
    let db = fresh_db(&direct).await;
    let (state, faults) = relayed_state().await;
    let committers = &state.realtime.committers;
    let query: Query = serde_json::from_value(serde_json::json!({"table": "projects"}))?;
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    committers
        .subscribe(
            &db,
            rtdb_server::subs::next_conn_id(),
            "q".to_string(),
            query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    let first = format!("{:?}", rx.try_recv_msg());
    assert!(!first.contains("Alpha"), "{first}");

    faults
        .cut_commit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = committers
        .mutate(
            &db,
            None,
            Transaction {
                steps: vec![Step::Insert {
                    table: "projects".into(),
                    doc: valid_project_doc(),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await
        .expect_err("the commit reply was cut");
    assert_eq!(err.code, ErrorCode::Overloaded, "{err}");
    assert!(err.message.contains("unknown"), "{err}");
    let pushed = crate::common::wait_until(std::time::Duration::from_secs(60), || {
        let seen = format!("{:?}", rx.try_recv_msg()).contains("Alpha");
        async move { seen }
    })
    .await;
    assert!(pushed, "the subscriber never saw the committed row");
    Ok(())
}
