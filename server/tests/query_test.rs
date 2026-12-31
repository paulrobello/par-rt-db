use std::sync::Arc;
use std::time::Duration;

use crate::common::{fresh_db, kanban_schema_json, test_state, wrap_test_db};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl;
use rtdb_server::dsl::EqBind;
use rtdb_server::error::ErrorCode;
use rtdb_server::pagination::encode_cursor;
use rtdb_server::query::{
    AggregateGroup, AggregateOp, AggregateSpec, GroupBy, Order, Paginate, Query, QueryResult,
    canonical, execute_query,
};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{Step, Transaction};
use sqlx::PgPool;

fn kanban_schema() -> SchemaDef {
    serde_json::from_value(kanban_schema_json()).expect("parse kanban schema")
}

fn doc(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().expect("json object").clone()
}

async fn insert_project(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    name: &str,
) -> anyhow::Result<String> {
    let outcome = execute_txn(
        pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "projects".to_string(),
                doc: doc(serde_json::json!({
                    "name": name,
                    "description": null,
                    "status": "active",
                    "tags": [],
                    "updatedAt": 1.0
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    Ok(outcome.results[0]["id"]
        .as_str()
        .expect("id string")
        .to_string())
}

async fn insert_work_item(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    project_id: &str,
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
                    "projectId": project_id,
                    "title": format!("item {order}"),
                    "status": status,
                    "order": order,
                    "completedAt": null
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    // Guarantee strictly increasing `created_at` between inserts so
    // (created_at, id) ordering assertions below are deterministic.
    tokio::time::sleep(Duration::from_millis(2)).await;
    Ok(outcome.results[0]["id"]
        .as_str()
        .expect("id string")
        .to_string())
}

/// Seeds one project and 5 workItems (2 backlog, 2 in_progress, 1 done; distinct
/// `order` values), in this creation order. Returns `(project_id, [item0..item4])`.
async fn seed_kanban(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
) -> anyhow::Result<(String, Vec<String>)> {
    let project_id = insert_project(pool, db, schema, "Alpha").await?;

    let mut items = Vec::new();
    for (status, order) in [
        ("backlog", 1.0),
        ("in_progress", 2.0),
        ("backlog", 3.0),
        ("done", 4.0),
        ("in_progress", 5.0),
    ] {
        items.push(insert_work_item(pool, db, schema, &project_id, status, order).await?);
    }

    Ok((project_id, items))
}

fn docs_ids(result: &QueryResult) -> Vec<String> {
    match result {
        QueryResult::Docs(docs) => docs
            .iter()
            .map(|d| d["_id"].as_str().expect("_id string").to_string())
            .collect(),
        other => panic!("expected Docs variant, got {other:?}"),
    }
}

fn count_value(result: &QueryResult) -> i64 {
    match result {
        QueryResult::Count(n) => *n,
        other => panic!("expected Count variant, got {other:?}"),
    }
}

// (a) get by id -> doc with _id/_creationTime/_version.
#[tokio::test]
async fn get_by_id_returns_doc_with_system_fields() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;
    let target = items[0].clone();

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some(target.clone()),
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

    match result {
        QueryResult::Doc(Some(value)) => {
            assert_eq!(value["_id"], serde_json::json!(target));
            assert!(value["_creationTime"].is_number());
            assert_eq!(value["_version"], serde_json::json!(1));
            assert_eq!(value["projectId"], serde_json::json!(project_id));
            assert_eq!(value["status"], serde_json::json!("backlog"));
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }

    Ok(())
}

// (b) get missing -> null.
#[tokio::test]
async fn get_missing_returns_null() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some("0".repeat(32)),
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

    assert!(matches!(result, QueryResult::Doc(None)));
    Ok(())
}

// (b2) get combined with index -> BadRequest ("get present with any of
// index/eq/order/take/unique -> BadRequest").
#[tokio::test]
async fn get_combined_with_index_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some(items[0].clone()),
            index: Some("by_project".to_string()),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (b2b) get combined with paginate -> BadRequest.
#[tokio::test]
async fn get_combined_with_paginate_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some(items[0].clone()),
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
            paginate: Some(Paginate {
                cursor: None,
                num_items: 10,
            }),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (b3) unique combined with take -> BadRequest.
#[tokio::test]
async fn unique_combined_with_take_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    insert_project(&pool, &db, &schema, "Alpha").await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "projects".to_string(),
            get: None,
            index: Some("by_name".to_string()),
            eq: vec![serde_json::json!("Alpha")],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: Some(10),
            unique: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (c) full-eq compound by_project_and_status ["<pid>","backlog"] take 10 -> exactly the 2
// backlog items ordered by created_at asc.
#[tokio::test]
async fn full_eq_compound_index_orders_by_created_at_asc() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id), serde_json::json!("backlog")],
            gt: None,
            gte: None,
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

    assert_eq!(docs_ids(&result), vec![items[0].clone(), items[2].clone()]);
    Ok(())
}

// (d) same query with order: desc -> reversed.
#[tokio::test]
async fn full_eq_compound_index_order_desc_reverses() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id), serde_json::json!("backlog")],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: Some(Order::Desc),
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

    assert_eq!(docs_ids(&result), vec![items[2].clone(), items[0].clone()]);
    Ok(())
}

// (e) prefix eq ["<pid>"] on the compound index -> all 5, ordered by (status, created_at);
// status groups contiguous and alphabetically ascending (backlog < done < in_progress).
#[tokio::test]
async fn prefix_eq_on_compound_index_sorts_by_remaining_index_field_then_created_at()
-> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id)],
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

    assert_eq!(
        docs_ids(&result),
        vec![
            items[0].clone(),
            items[2].clone(),
            items[3].clone(),
            items[1].clone(),
            items[4].clone(),
        ]
    );
    Ok(())
}

// (f) unique on by_name -> 1 doc.
#[tokio::test]
async fn unique_on_by_name_returns_single_doc() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let project_id = insert_project(&pool, &db, &schema, "Alpha").await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "projects".to_string(),
            get: None,
            index: Some("by_name".to_string()),
            eq: vec![serde_json::json!("Alpha")],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: true,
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

    match result {
        QueryResult::Doc(Some(value)) => {
            assert_eq!(value["_id"], serde_json::json!(project_id));
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }
    Ok(())
}

// (g) unique after inserting a duplicate name -> 409 PreconditionFailed.
#[tokio::test]
async fn unique_with_duplicate_name_is_precondition_failed() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    insert_project(&pool, &db, &schema, "Alpha").await?;
    insert_project(&pool, &db, &schema, "Alpha").await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "projects".to_string(),
            get: None,
            index: Some("by_name".to_string()),
            eq: vec![serde_json::json!("Alpha")],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: true,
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
    .await
    .expect_err("expected precondition failed");
    assert_eq!(err.code, ErrorCode::PreconditionFailed);
    assert_eq!(err.message, "unique query matched multiple documents");

    Ok(())
}

// (h) no-index collect on workItems -> 5 docs in created_at order.
#[tokio::test]
async fn no_index_collect_returns_all_docs_in_created_at_order() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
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

    assert_eq!(docs_ids(&result), items);
    Ok(())
}

// (i) take cap: take 5000 -> BadRequest.
#[tokio::test]
async fn take_over_cap_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: Some(5000),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (j) unknown index -> BadRequest.
#[tokio::test]
async fn unknown_index_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("no_such_index".to_string()),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (k) eq longer than index fields -> BadRequest.
#[tokio::test]
async fn eq_longer_than_index_fields_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    insert_project(&pool, &db, &schema, "Alpha").await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "projects".to_string(),
            get: None,
            index: Some("by_name".to_string()),
            eq: vec![serde_json::json!("Alpha"), serde_json::json!("extra")],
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (l) unknown table -> NotFound.
#[tokio::test]
async fn unknown_table_is_not_found() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "bogus".to_string(),
            get: None,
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
    .await
    .expect_err("expected not found");
    assert_eq!(err.code, ErrorCode::NotFound);

    Ok(())
}

// (n) C5a: take: 0 -> empty Docs([]), not an error.
#[tokio::test]
async fn take_zero_returns_empty_docs() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: Some(0),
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

    match result {
        QueryResult::Docs(docs) => assert!(docs.is_empty()),
        other => panic!("expected Docs variant, got {other:?}"),
    }
    Ok(())
}

// (o) C5b: unique without an index scans the whole table: 0 rows -> null, 1 row -> the
// doc, >1 rows -> PreconditionFailed.
#[tokio::test]
async fn unique_without_index_scans_whole_table() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let unique_query = Query {
        lookups: Vec::new(),
        table: "projects".to_string(),
        get: None,
        index: None,
        eq: vec![],
        gt: None,
        gte: None,
        lt: None,
        lte: None,
        order: None,
        take: None,
        unique: true,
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
    };

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &unique_query,
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert!(matches!(result, QueryResult::Doc(None)));

    let project_id = insert_project(&pool, &db, &schema, "Alpha").await?;
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &unique_query,
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match result {
        QueryResult::Doc(Some(value)) => assert_eq!(value["_id"], serde_json::json!(project_id)),
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }

    insert_project(&pool, &db, &schema, "Beta").await?;
    let err = execute_query(
        &pool,
        &db,
        &schema,
        &unique_query,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected precondition failed");
    assert_eq!(err.code, ErrorCode::PreconditionFailed);

    Ok(())
}

// (m) canonical() is a stable string form usable for change detection.
#[tokio::test]
async fn canonical_is_stable_for_identical_results() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let query = Query {
        lookups: Vec::new(),
        table: "workItems".to_string(),
        get: None,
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
    };

    let first = execute_query(&pool, &db, &schema, &query, &PrincipalCtx::bypass(), false).await?;
    let second = execute_query(&pool, &db, &schema, &query, &PrincipalCtx::bypass(), false).await?;
    assert_eq!(canonical(&first), canonical(&second));

    Ok(())
}

// Range queries: gt/gte/lt/lte after the eq prefix.

// (range-a) gt excludes the boundary value; results still sorted by (status, created_at).
#[tokio::test]
async fn range_gt_excludes_boundary_and_sorts_by_bound_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!("backlog")),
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

    assert_eq!(
        docs_ids(&result),
        vec![items[3].clone(), items[1].clone(), items[4].clone()]
    );
    Ok(())
}

// (range-b) gte is inclusive: with the minimum status as the bound, every doc matches.
#[tokio::test]
async fn range_gte_includes_boundary() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: None,
            gte: Some(serde_json::json!("backlog")),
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

    assert_eq!(
        docs_ids(&result),
        vec![
            items[0].clone(),
            items[2].clone(),
            items[3].clone(),
            items[1].clone(),
            items[4].clone(),
        ]
    );
    Ok(())
}

// (range-c) numeric gt+lt bounded range on `order`, combined with the eq prefix.
#[tokio::test]
async fn range_gt_and_lt_bounded_numeric_range() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!(1.0)),
            gte: None,
            lt: Some(serde_json::json!(5.0)),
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

    assert_eq!(
        docs_ids(&result),
        vec![items[1].clone(), items[2].clone(), items[3].clone()]
    );
    Ok(())
}

// (range-d) same bounded range with order: desc reverses, and take limits further.
#[tokio::test]
async fn range_bounded_numeric_range_with_order_desc_and_take() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!(1.0)),
            gte: None,
            lt: Some(serde_json::json!(5.0)),
            lte: None,
            order: Some(Order::Desc),
            take: Some(2),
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

    assert_eq!(docs_ids(&result), vec![items[3].clone(), items[2].clone()]);
    Ok(())
}

// (range-e) range bound with no eq prefix applies directly to the index's first field.
#[tokio::test]
async fn range_without_eq_prefix_applies_to_first_index_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_status".to_string()),
            eq: vec![],
            gt: Some(serde_json::json!("backlog")),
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

    assert_eq!(
        docs_ids(&result),
        vec![items[3].clone(), items[1].clone(), items[4].clone()]
    );
    Ok(())
}

// (range-f) gt and gte both set -> BadRequest.
#[tokio::test]
async fn range_gt_and_gte_both_set_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_status".to_string()),
            eq: vec![],
            gt: Some(serde_json::json!("backlog")),
            gte: Some(serde_json::json!("backlog")),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (range-g) lt and lte both set -> BadRequest.
#[tokio::test]
async fn range_lt_and_lte_both_set_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_status".to_string()),
            eq: vec![],
            gt: None,
            gte: None,
            lt: Some(serde_json::json!("in_progress")),
            lte: Some(serde_json::json!("in_progress")),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (range-h) range bound without an index -> BadRequest.
#[tokio::test]
async fn range_without_index_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: Some(serde_json::json!(1.0)),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (range-i) eq already consumes every index field -> no remaining field for the range bound.
#[tokio::test]
async fn range_with_no_remaining_index_field_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id), serde_json::json!("backlog")],
            gt: Some(serde_json::json!("x")),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (range-j) get combined with a range bound -> BadRequest.
#[tokio::test]
async fn range_combined_with_get_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some(items[0].clone()),
            index: None,
            eq: vec![],
            gt: Some(serde_json::json!(1.0)),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (range-k) a range value of the wrong type for the field is BadRequest, same as eq typing.
#[tokio::test]
async fn range_value_wrong_type_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!("not-a-number")),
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (range-l) lte is inclusive: the boundary value itself is included.
#[tokio::test]
async fn range_lte_includes_boundary_value() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: None,
            gte: None,
            lt: None,
            lte: Some(serde_json::json!(3.0)),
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

    assert_eq!(
        docs_ids(&result),
        vec![items[0].clone(), items[1].clone(), items[2].clone()]
    );
    Ok(())
}

// `.first()`: sugar over take(1) returning Doc(Some) or Doc(None) instead of Docs.

// (first-a) no matching docs -> Doc(None).
#[tokio::test]
async fn first_on_no_matching_docs_returns_null() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id), serde_json::json!("blocked")],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: true,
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

    assert!(matches!(result, QueryResult::Doc(None)));
    Ok(())
}

// (first-b) exactly one matching doc -> Doc(Some(that doc)).
#[tokio::test]
async fn first_with_single_matching_doc_returns_it() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id), serde_json::json!("done")],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: true,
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

    match result {
        QueryResult::Doc(Some(value)) => {
            assert_eq!(value["_id"], serde_json::json!(items[3].clone()));
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }
    Ok(())
}

// (first-c) combined with a range bound and the default asc order -> the smallest
// matching doc by the bound field.
#[tokio::test]
async fn first_combined_with_range_bound_returns_smallest_in_ascending_order() -> anyhow::Result<()>
{
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!(1.0)),
            gte: None,
            lt: Some(serde_json::json!(5.0)),
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: true,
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

    match result {
        QueryResult::Doc(Some(value)) => {
            assert_eq!(value["_id"], serde_json::json!(items[1].clone()));
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }
    Ok(())
}

// (first-d) same range bound with order: desc -> the largest matching doc instead.
#[tokio::test]
async fn first_combined_with_range_bound_and_order_desc_returns_largest() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!(1.0)),
            gte: None,
            lt: Some(serde_json::json!(5.0)),
            lte: None,
            order: Some(Order::Desc),
            take: None,
            unique: false,
            first: true,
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

    match result {
        QueryResult::Doc(Some(value)) => {
            assert_eq!(value["_id"], serde_json::json!(items[3].clone()));
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }
    Ok(())
}

// (first-e) first combined with take -> BadRequest.
#[tokio::test]
async fn first_combined_with_take_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: Some(10),
            unique: false,
            first: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (first-f) first combined with unique -> BadRequest.
#[tokio::test]
async fn first_combined_with_unique_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: true,
            first: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (first-g) first combined with get -> BadRequest.
#[tokio::test]
async fn first_combined_with_get_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some(items[0].clone()),
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// `.count()`: terminal running SELECT COUNT(*) over the same eq/range WHERE clause as every
// other terminal, returning Count(n) instead of Docs/Doc; mutually exclusive with
// get/take/unique/first/order.

// (count-a) empty table -> Count(0).
#[tokio::test]
async fn count_on_empty_table_returns_zero() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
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
            count: true,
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

    assert_eq!(count_value(&result), 0);
    Ok(())
}

// (count-b) filtered subset via an eq index prefix -> count of just the matching rows.
#[tokio::test]
async fn count_with_eq_prefix_counts_matching_subset() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_status".to_string()),
            eq: vec![serde_json::json!(project_id), serde_json::json!("backlog")],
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

    assert_eq!(count_value(&result), 2);
    Ok(())
}

// (count-c) filtered subset via a range bound after the eq prefix -> count of matching rows.
#[tokio::test]
async fn count_with_range_bound_counts_matching_subset() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: Some("by_project_and_order".to_string()),
            eq: vec![serde_json::json!(project_id)],
            gt: Some(serde_json::json!(1.0)),
            gte: None,
            lt: Some(serde_json::json!(5.0)),
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: false,
            count: true,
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

    assert_eq!(count_value(&result), 3);
    Ok(())
}

// (count-d) count combined with order -> BadRequest (a count has no rows to order).
#[tokio::test]
async fn count_combined_with_order_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: Some(Order::Desc),
            take: None,
            unique: false,
            first: false,
            count: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (count-e) count combined with take -> BadRequest.
#[tokio::test]
async fn count_combined_with_take_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: Some(10),
            unique: false,
            first: false,
            count: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (count-f) count combined with unique -> BadRequest.
#[tokio::test]
async fn count_combined_with_unique_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: true,
            first: false,
            count: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (count-g) count combined with first -> BadRequest.
#[tokio::test]
async fn count_combined_with_first_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: None,
            index: None,
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: None,
            take: None,
            unique: false,
            first: true,
            count: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (count-h) count combined with get -> BadRequest.
#[tokio::test]
async fn count_combined_with_get_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "workItems".to_string(),
            get: Some(items[0].clone()),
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
            count: true,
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
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// =============================================================================
// Distinct terminal (`distinct: bool`) — unique values of the index field
// immediately after the eq prefix, over the same eq/range WHERE every other
// terminal builds. Mirrors `count`'s terminal-style tests.
// =============================================================================

fn distinct_values(result: &QueryResult) -> Vec<serde_json::Value> {
    match result {
        QueryResult::Distinct(values) => values.clone(),
        other => panic!("expected Distinct variant, got {other:?}"),
    }
}

/// Base query builder for distinct tests: every field defaulted except the
/// distinct-relevant ones.
fn distinct_query(
    index: Option<&str>,
    eq: Vec<serde_json::Value>,
    range: impl FnOnce(&mut Query),
) -> Query {
    let mut q = Query {
        lookups: Vec::new(),
        table: "workItems".to_string(),
        get: None,
        index: index.map(str::to_string),
        eq,
        gt: None,
        gte: None,
        lt: None,
        lte: None,
        order: None,
        take: None,
        unique: false,
        first: false,
        count: false,
        distinct: true,
        paginate: None,
        filter: None,
        search: None,
        vector_search: None,
        hybrid_search: None,
        fields: None,
        aggregate: None,
    };
    range(&mut q);
    q
}

// (distinct-a) unique values of the next index field, sorted ascending.
#[tokio::test]
async fn distinct_returns_unique_values_of_next_index_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status has [projectId, status]; consuming projectId in the
    // eq prefix leaves `status` as the field to distinct on. The 5 seeded items
    // cover backlog, in_progress, done — sorted ascending as JSON strings.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &distinct_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id)],
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(
        distinct_values(&result),
        vec![
            serde_json::json!("backlog"),
            serde_json::json!("done"),
            serde_json::json!("in_progress"),
        ]
    );
    Ok(())
}

// (distinct-b) distinct over a numeric index field, with the eq prefix
// narrowing to one project. The kanban schema has no 3-field index, so the
// 1-element eq prefix on this 2-field index is the max we can consume while
// still leaving a field to distinct on; this case still demonstrates the
// numeric distinct path (vs. test (a)'s string distinct).
#[tokio::test]
async fn distinct_with_eq_prefix_narrows_distinct_set() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_order has [projectId, order]; consuming projectId in the
    // eq prefix leaves `order` as the distinct field. Each of the 5 seeded
    // items has a distinct order (1..5), so all 5 surface, ascending.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &distinct_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    // Compare via as_f64 — JSONB numeric representation of an integral float8
    // value is decoded by sqlx as an i64-backed serde_json::Number (canonical
    // JSONB text drops the `.0`), and serde_json::Number equality is variant-
    // strict (i64 ≠ f64 even when numerically equal).
    let orders: Vec<f64> = distinct_values(&result)
        .iter()
        .map(|v| v.as_f64().expect("order is numeric"))
        .collect();
    assert_eq!(orders, vec![1.0, 2.0, 3.0, 4.0, 5.0]);
    Ok(())
}

// (distinct-c) range bounds on the distinct field restrict the matching set.
#[tokio::test]
async fn distinct_with_range_bound_restricts_matching_set() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_order with eq=[projectId] leaves `order` as the distinct
    // field; gt 1 / lt 5 narrow the matching set to orders 2, 3, 4.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &distinct_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            |q| {
                q.gt = Some(serde_json::json!(1.0));
                q.lt = Some(serde_json::json!(5.0));
            },
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    // Compare via as_f64; see test (b) for the JSONB-numeric rationale.
    let orders: Vec<f64> = distinct_values(&result)
        .iter()
        .map(|v| v.as_f64().expect("order is numeric"))
        .collect();
    assert_eq!(orders, vec![2.0, 3.0, 4.0]);
    Ok(())
}

// (distinct-d) honors MAX_TAKE: more distinct values than the cap yield at most
// MAX_TAKE rows (the SQL LIMIT).
#[tokio::test]
async fn distinct_capped_by_max_take() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let project_id = insert_project(&pool, &db, &schema, "Alpha").await?;
    // Insert MAX_TAKE + 10 distinct orders under one project; the by_project_and_order
    // index has order as the post-prefix field, so distinct yields one row per order.
    for i in 0..(4096 + 10) {
        let order = i as f64;
        insert_work_item(&pool, &db, &schema, &project_id, "backlog", order).await?;
    }

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &distinct_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    let values = distinct_values(&result);
    assert_eq!(values.len(), 4096);
    Ok(())
}

// (distinct-e) no index → BadRequest.
#[tokio::test]
async fn distinct_without_index_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &distinct_query(None, vec![], |_| {}),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (distinct-f) eq prefix consumes every index field (no field to distinct on)
// → BadRequest.
#[tokio::test]
async fn distinct_with_no_field_beyond_eq_prefix_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status has exactly two fields; consuming both leaves none.
    let err = execute_query(
        &pool,
        &db,
        &schema,
        &distinct_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id), serde_json::json!("backlog")],
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (distinct-g) distinct combined with count → BadRequest.
#[tokio::test]
async fn distinct_combined_with_count_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let mut q = distinct_query(Some("by_status"), vec![], |_| {});
    q.count = true;
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// (distinct-h) distinct combined with take → BadRequest.
#[tokio::test]
async fn distinct_combined_with_take_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let mut q = distinct_query(Some("by_status"), vec![], |_| {});
    q.take = Some(10);
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);

    Ok(())
}

// =============================================================================
// Aggregate terminal (`aggregate: {op, groupBy?}`) — SUM/AVG/MIN/MAX over the
// index field after the eq prefix, optionally grouped by that field.
// =============================================================================

/// Aggregate spec without groupBy (most common shape in the tests below).
fn agg(op: AggregateOp) -> AggregateSpec {
    AggregateSpec {
        op: Some(op),
        group_by: GroupBy::Bool(false),
        aggregates: None,
        having: None,
    }
}

/// Base query builder for aggregate tests: every field defaulted except the
/// aggregate-relevant ones. `eq` consumes a prefix of the named index; the
/// aggregate runs over the index field immediately after that prefix (or, with
/// `groupBy`, groups by that field and aggregates the one after it).
fn aggregate_query(
    index: Option<&str>,
    eq: Vec<serde_json::Value>,
    spec: AggregateSpec,
    range: impl FnOnce(&mut Query),
) -> Query {
    let mut q = Query {
        lookups: Vec::new(),
        table: "workItems".to_string(),
        get: None,
        index: index.map(str::to_string),
        eq,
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
        aggregate: Some(spec),
        paginate: None,
        filter: None,
        search: None,
        vector_search: None,
        hybrid_search: None,
        fields: None,
    };
    range(&mut q);
    q
}

/// Pulls the scalar out of an `Aggregate` result, panicking on any other variant.
fn aggregate_scalar(result: &QueryResult) -> serde_json::Value {
    match result {
        QueryResult::Aggregate(v) => v.clone(),
        other => panic!("expected Aggregate variant, got {other:?}"),
    }
}

/// Pulls the `{key, value}` rows out of an `AggregateGroups` result.
fn aggregate_groups(result: &QueryResult) -> Vec<AggregateGroup> {
    match result {
        QueryResult::AggregateGroups(groups) => groups.clone(),
        other => panic!("expected AggregateGroups variant, got {other:?}"),
    }
}

// (agg-a) SUM of the next index field over the matching set.
#[tokio::test]
async fn aggregate_sum_over_matching_set() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_order has [projectId, order]; consuming projectId in the eq
    // prefix leaves `order` as the aggregate field. Seeded orders are 1+2+3+4+5 = 15.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Sum),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(aggregate_scalar(&result).as_f64(), Some(15.0));
    Ok(())
}

// (agg-b) AVG of the next index field over the matching set.
#[tokio::test]
async fn aggregate_avg_over_matching_set() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Avg),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    // AVG of orders 1..=5 = 3.0.
    assert_eq!(aggregate_scalar(&result).as_f64(), Some(3.0));
    Ok(())
}

// (agg-c) MIN and MAX over the matching set (numeric order field).
#[tokio::test]
async fn aggregate_min_max_over_matching_set() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    let min = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Min),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert_eq!(aggregate_scalar(&min).as_f64(), Some(1.0));

    let max = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Max),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert_eq!(aggregate_scalar(&max).as_f64(), Some(5.0));
    Ok(())
}

// (agg-d) range bound on the aggregate field narrows the matching set.
#[tokio::test]
async fn aggregate_respects_range_bound() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // gt 1 / lt 5 narrows the matching set to orders 2, 3, 4 → SUM = 9.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Sum),
            |q| {
                q.gt = Some(serde_json::json!(1.0));
                q.lt = Some(serde_json::json!(5.0));
            },
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert_eq!(aggregate_scalar(&result).as_f64(), Some(9.0));
    Ok(())
}

// (agg-e) MIN over a string index field (status) — Min/Max work on any orderable field.
#[tokio::test]
async fn aggregate_min_over_string_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status: [projectId, status]. Seeded statuses are
    // {backlog, in_progress, done}; MIN lexicographically is "backlog".
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Min),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert_eq!(aggregate_scalar(&result), serde_json::json!("backlog"));
    Ok(())
}

// (agg-f) SUM on a non-numeric index field → BadRequest.
#[tokio::test]
async fn aggregate_sum_on_non_numeric_field_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status's post-prefix field is `status` (string); SUM/AVG
    // require a numeric field.
    let err = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Sum),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message.contains("requires a numeric index field"),
        "unexpected message: {}",
        err.message
    );
    Ok(())
}

// (agg-g) no index → BadRequest.
#[tokio::test]
async fn aggregate_without_index_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(None, vec![], agg(AggregateOp::Sum), |_| {}),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// (agg-h) eq prefix consumes every index field (no field to aggregate over)
// → BadRequest.
#[tokio::test]
async fn aggregate_with_no_field_beyond_eq_prefix_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status has exactly two fields; consuming both leaves none.
    let err = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id), serde_json::json!("backlog")],
            agg(AggregateOp::Sum),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// (agg-i) NULL result when no rows match (SUM/AVG/MIN/MAX over zero rows is SQL NULL).
#[tokio::test]
async fn aggregate_over_empty_matching_set_returns_null() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // eq prefix narrows to a project that has no work items (32-hex id never seeded).
    let unused_project_id = "f".repeat(32);
    let _ = project_id; // suppress unused warning in case the binding is dropped
    let err_or_value = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(unused_project_id)],
            agg(AggregateOp::Sum),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await;
    let result = err_or_value?;
    assert_eq!(aggregate_scalar(&result), serde_json::Value::Null);
    Ok(())
}

// (agg-j) aggregate combined with take → BadRequest (matrix: take is incompatible).
#[tokio::test]
async fn aggregate_combined_with_take_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let mut q = aggregate_query(
        Some("by_project_and_order"),
        vec![serde_json::json!("0".repeat(32))],
        agg(AggregateOp::Sum),
        |_| {},
    );
    q.take = Some(10);
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// (agg-k) groupBy: groups by `status`, sums `order` over a 3-field index.
#[tokio::test]
async fn aggregate_group_by_returns_one_row_per_group() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_status_order has [projectId, status, order]; consuming projectId
    // in the eq prefix leaves `status` as the group key and `order` as the
    // aggregate field. Seeded orders by status:
    //   backlog     -> 1 + 3 = 4
    //   in_progress -> 2 + 5 = 7
    //   done        -> 4
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_status_order"),
            vec![serde_json::json!(project_id)],
            AggregateSpec {
                op: Some(AggregateOp::Sum),
                group_by: GroupBy::Bool(true),
                aggregates: None,
                having: None,
            },
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    let groups = aggregate_groups(&result);
    // Ordered by group key ascending — backlog, done, in_progress.
    let pairs: Vec<(String, f64)> = groups
        .iter()
        .map(|g| {
            (
                g.key.as_str().expect("status string").to_string(),
                g.value.as_f64().expect("sum is numeric"),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("backlog".to_string(), 4.0),
            ("done".to_string(), 4.0),
            ("in_progress".to_string(), 7.0),
        ]
    );
    Ok(())
}

// (agg-l) groupBy requires two fields beyond the eq prefix → BadRequest otherwise.
#[tokio::test]
async fn aggregate_group_by_with_one_field_beyond_prefix_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status has exactly two fields; consuming one leaves one —
    // groupBy needs two (one to group by, one to aggregate).
    let err = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id)],
            AggregateSpec {
                op: Some(AggregateOp::Sum),
                group_by: GroupBy::Bool(true),
                aggregates: None,
                having: None,
            },
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message
            .contains("requires two index fields beyond the eq prefix"),
        "unexpected message: {}",
        err.message
    );
    Ok(())
}

// (agg-count-a) scalar COUNT over the matching set (no aggregate field consumed).
#[tokio::test]
async fn aggregate_count_over_matching_set() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // 5 work items seeded for this project; count consumes no aggregate field,
    // so eq consuming `projectId` (index by_project_and_order) leaves nothing to
    // aggregate over — fine for count, which counts rows.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(project_id)],
            agg(AggregateOp::Count),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(aggregate_scalar(&result).as_f64(), Some(5.0));
    Ok(())
}

// (agg-count-b) COUNT over an empty matching set is 0 (COUNT(*) never yields NULL,
// unlike SUM/MIN/MAX).
#[tokio::test]
async fn aggregate_count_over_empty_set_returns_zero() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // A 32-hex project id that was never seeded matches nothing.
    let unused_project_id = "f".repeat(32);
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_order"),
            vec![serde_json::json!(unused_project_id)],
            agg(AggregateOp::Count),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(aggregate_scalar(&result).as_f64(), Some(0.0));
    Ok(())
}

// (agg-count-c) grouped COUNT: count per status within a project. This is the
// dashboard "items by status" use case that previously needed a sum-over-1 workaround.
#[tokio::test]
async fn aggregate_count_grouped_by_status() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_status_order is [projectId, status, order]; eq consumes
    // projectId, leaving `status` as the group key. count consumes no aggregate
    // field, so the `order` field is unused. Seeded counts:
    //   backlog=2, in_progress=2, done=1.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_status_order"),
            vec![serde_json::json!(project_id)],
            AggregateSpec {
                op: Some(AggregateOp::Count),
                group_by: GroupBy::Bool(true),
                aggregates: None,
                having: None,
            },
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    let groups = aggregate_groups(&result);
    // Ordered by group key ascending — backlog, done, in_progress.
    let pairs: Vec<(String, f64)> = groups
        .iter()
        .map(|g| {
            (
                g.key.as_str().expect("status string").to_string(),
                g.value.as_f64().expect("count is numeric"),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("backlog".to_string(), 2.0),
            ("done".to_string(), 1.0),
            ("in_progress".to_string(), 2.0),
        ]
    );
    Ok(())
}

// (agg-count-d) count needs no aggregate field beyond the eq prefix — eq may
// consume every index field. (Sum/Min/Max would BadRequest here; count does not.)
#[tokio::test]
async fn aggregate_count_with_no_field_beyond_eq_prefix_works() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _items) = seed_kanban(&pool, &db, &schema).await?;

    // by_project_and_status is [projectId, status]; consuming both leaves none.
    // Two seeded backlog items for this project.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &aggregate_query(
            Some("by_project_and_status"),
            vec![serde_json::json!(project_id), serde_json::json!("backlog")],
            agg(AggregateOp::Count),
            |_| {},
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(aggregate_scalar(&result).as_f64(), Some(2.0));
    Ok(())
}

// =============================================================================
// Cursor-based pagination (`paginate` terminal).
// =============================================================================

/// Base query builder for paginate tests: a `workItems` query with everything
/// defaulted and only the paginate-relevant fields overridable.
fn paginate_query(
    index: Option<&str>,
    eq: Vec<serde_json::Value>,
    order: Option<Order>,
    paginate: Paginate,
) -> Query {
    Query {
        lookups: Vec::new(),
        table: "workItems".to_string(),
        get: None,
        index: index.map(str::to_string),
        eq,
        gt: None,
        gte: None,
        lt: None,
        lte: None,
        order,
        take: None,
        unique: false,
        first: false,
        count: false,
        distinct: false,
        paginate: Some(paginate),
        filter: None,
        search: None,
        vector_search: None,
        hybrid_search: None,
        fields: None,
        aggregate: None,
    }
}

fn paginated(result: QueryResult) -> (Vec<serde_json::Value>, Option<String>) {
    match result {
        QueryResult::Paginated(pr) => (pr.docs, pr.next_cursor),
        other => panic!("expected Paginated variant, got {other:?}"),
    }
}

fn ids_of(docs: &[serde_json::Value]) -> Vec<String> {
    docs.iter()
        .map(|d| d["_id"].as_str().expect("_id string").to_string())
        .collect()
}

// (p1) First page without a cursor: returns the first `num_items` docs by
// (created_at, id) ascending and a non-null cursor when more rows exist.
#[tokio::test]
async fn paginate_first_page_no_index() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let (docs, next_cursor) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                None,
                vec![],
                None,
                Paginate {
                    cursor: None,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );

    assert_eq!(ids_of(&docs), vec![items[0].clone(), items[1].clone()]);
    assert!(next_cursor.is_some());
    Ok(())
}

// (p2) Walking the cursor across all pages returns every doc exactly once, in
// (created_at, id) order, and terminates with a null cursor.
#[tokio::test]
async fn paginate_walks_all_pages_without_gaps_or_dupes() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let mut seen: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let (docs, next) = paginated(
            execute_query(
                &pool,
                &db,
                &schema,
                &paginate_query(
                    None,
                    vec![],
                    None,
                    Paginate {
                        cursor,
                        num_items: 2,
                    },
                ),
                &PrincipalCtx::bypass(),
                false,
            )
            .await?,
        );
        seen.extend(ids_of(&docs));
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }

    assert_eq!(seen, items);
    Ok(())
}

// (p3) The last page carries no next cursor. 5 items / num_items 2 -> last page
// has 1 doc and a null cursor.
#[tokio::test]
async fn paginate_last_page_has_no_cursor() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let mut cursor: Option<String> = None;
    let mut last_docs: Vec<serde_json::Value>;
    loop {
        let (docs, next) = paginated(
            execute_query(
                &pool,
                &db,
                &schema,
                &paginate_query(
                    None,
                    vec![],
                    None,
                    Paginate {
                        cursor,
                        num_items: 2,
                    },
                ),
                &PrincipalCtx::bypass(),
                false,
            )
            .await?,
        );
        last_docs = docs;
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }

    assert_eq!(ids_of(&last_docs), vec![items[4].clone()]);
    Ok(())
}

// (p4) paginate honors an index + eq prefix: page is scoped to the eq matches
// and ordered by (unbound index fields, created_at, id).
#[tokio::test]
async fn paginate_with_index_and_eq_prefix() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let (docs, next) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                Some("by_project"),
                vec![serde_json::json!(project_id)],
                None,
                Paginate {
                    cursor: None,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs), vec![items[0].clone(), items[1].clone()]);
    assert!(next.is_some());

    let (docs2, next2) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                Some("by_project"),
                vec![serde_json::json!(project_id)],
                None,
                Paginate {
                    cursor: next,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs2), vec![items[2].clone(), items[3].clone()]);
    assert!(next2.is_some());
    Ok(())
}

// (p5) DESC order paginates in reverse: first page is the two newest docs.
#[tokio::test]
async fn paginate_desc_reverses_order() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let (docs, next) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                None,
                vec![],
                Some(Order::Desc),
                Paginate {
                    cursor: None,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs), vec![items[4].clone(), items[3].clone()]);
    assert!(next.is_some());

    let (docs2, _) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                None,
                vec![],
                Some(Order::Desc),
                Paginate {
                    cursor: next,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs2), vec![items[2].clone(), items[1].clone()]);
    Ok(())
}

// (p6) Compound index with a 2-field eq prefix leaves no unbound index field,
// so the keyset runs over (created_at, id) only and still resumes correctly.
#[tokio::test]
async fn paginate_compound_index_eq_consumes_all_fields() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;
    // backlog items are items[0] and items[2].
    let backlog_eq = vec![serde_json::json!(project_id), serde_json::json!("backlog")];

    let (docs, next) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                Some("by_project_and_status"),
                backlog_eq.clone(),
                None,
                Paginate {
                    cursor: None,
                    num_items: 1,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs), vec![items[0].clone()]);
    assert!(next.is_some());

    let (docs2, next2) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                Some("by_project_and_status"),
                backlog_eq.clone(),
                None,
                Paginate {
                    cursor: next,
                    num_items: 1,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs2), vec![items[2].clone()]);
    assert!(next2.is_none());
    Ok(())
}

// (p7) A num_items larger than the matching set returns everything and no cursor.
#[tokio::test]
async fn paginate_num_items_exceeds_total() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let (docs, next) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                None,
                vec![],
                None,
                Paginate {
                    cursor: None,
                    num_items: 100,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs), items);
    assert!(next.is_none());
    Ok(())
}

// (p8) num_items above MAX_TAKE is silently capped (per the brief) rather than
// rejected like `take` is.
#[tokio::test]
async fn paginate_caps_num_items_at_max_take() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let (docs, next) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                None,
                vec![],
                None,
                Paginate {
                    cursor: None,
                    num_items: 100_000,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs), items);
    assert!(next.is_none());
    Ok(())
}

// (p9) A cursor whose arity does not match the sort columns is a BadRequest.
#[tokio::test]
async fn paginate_bad_cursor_arity_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    // No index => sort cols are (created_at, id) => 2 values. Send 3.
    let bad = encode_cursor(&[
        serde_json::json!(0i64),
        serde_json::json!("id"),
        serde_json::json!("extra"),
    ])?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &paginate_query(
            None,
            vec![],
            None,
            Paginate {
                cursor: Some(bad),
                num_items: 10,
            },
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// (p10) A cursor that is not valid base64/JSON is a BadRequest.
#[tokio::test]
async fn paginate_garbage_cursor_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &paginate_query(
            None,
            vec![],
            None,
            Paginate {
                cursor: Some("!!!not-base64!!!".to_string()),
                num_items: 10,
            },
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// (p11) A non-system sort column (the unbound `order` field of a compound
// index) round-trips through the cursor: the keyset resumes correctly across
// pages ordered by (order, created_at, id).
#[tokio::test]
async fn paginate_index_field_value_round_trips_in_cursor() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;
    // by_project_and_order leaves `order` unbound after the eq prefix; sort
    // cols are (order, created_at, id). All 5 workItems have distinct `order`
    // values 1.0..5.0, so ascending order is items[0..4].
    let eq = vec![serde_json::json!(project_id)];

    let (docs, next) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                Some("by_project_and_order"),
                eq.clone(),
                None,
                Paginate {
                    cursor: None,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs), vec![items[0].clone(), items[1].clone()]);
    assert!(next.is_some());

    let (docs2, next2) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &paginate_query(
                Some("by_project_and_order"),
                eq.clone(),
                None,
                Paginate {
                    cursor: next,
                    num_items: 2,
                },
            ),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(ids_of(&docs2), vec![items[2].clone(), items[3].clone()]);
    assert!(next2.is_some());
    Ok(())
}

// (p12) Paginate composed with a `gte` range bound: the cursor bind-offset
// math must account for the range bind — cursor binds start AFTER eq + range
// (`cursor_start = eq_len + range_binds.len() + 1`). Walks every page of
// `by_project_and_order` with `order >= 2.0` and asserts every returned row
// stays in range, in ascending (order, created_at, id) order, with no gaps or
// duplicates — and that the below-range row (order 1.0) never appears.
#[tokio::test]
async fn paginate_composes_with_gte_range_bound_across_pages() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;
    // gte 2.0 drops items[0] (order 1.0); in-range rows are items[1..4] with
    // distinct orders 2.0..5.0. num_items 2 forces two pages so the cursor
    // resume predicate and the range bound are both applied on page 2.
    let eq = vec![serde_json::json!(project_id)];

    let mut seen: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut q = paginate_query(
            Some("by_project_and_order"),
            eq.clone(),
            None,
            Paginate {
                cursor,
                num_items: 2,
            },
        );
        q.gte = Some(serde_json::json!(2.0));
        let (docs, next) = paginated(
            execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?,
        );

        for d in &docs {
            let order = d["order"].as_f64().expect("order is a number");
            assert!(
                order >= 2.0,
                "row below gte lower bound returned: order={order}"
            );
        }
        seen.extend(ids_of(&docs));
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }

    // Every in-range row returned exactly once, ascending, no gaps or dupes;
    // items[0] (order 1.0) is excluded by the range bound on every page.
    assert_eq!(
        seen,
        vec![
            items[1].clone(),
            items[2].clone(),
            items[3].clone(),
            items[4].clone(),
        ]
    );
    Ok(())
}

// === db-side filter() expressions ===
//
// `seed_kanban` orders workItems by strictly-increasing created_at, so the
// (created_at, id) tiebreak ordering is the insert order items[0..4]:
//   items[0] backlog   order 1   "item 1"
//   items[1] in_progress order 2 "item 2"
//   items[2] backlog   order 3   "item 3"
//   items[3] done      order 4   "item 4"
//   items[4] in_progress order 5 "item 5"

/// Parses a Query from JSON so filter tests also exercise the wire shape.
fn filter_query(json: serde_json::Value) -> Query {
    serde_json::from_value(json).expect("parse filter query")
}

// filter eq on a declared-but-not-indexed field (title) -> jsonb extraction path.
#[tokio::test]
async fn filter_eq_on_jsonb_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "eq", "field": "title", "value": "item 3"}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(docs_ids(&result), vec![items[2].clone()]);
    Ok(())
}

// filter range (gte) on a non-indexed numeric field -> jsonb `(doc->>'f')::float8` path.
#[tokio::test]
async fn filter_range_on_jsonb_numeric_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let project_id = insert_project(&pool, &db, &schema, "Alpha").await?;
    // completedAt is optional<number> and not indexed; insert three with
    // distinct values so a jsonb range selects a clear subset.
    let mut inserted = Vec::new();
    for (title, completed) in [("c10", 10.0_f64), ("c20", 20.0), ("c30", 30.0)] {
        let outcome = execute_txn(
            &pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "workItems".to_string(),
                    doc: doc(serde_json::json!({
                        "projectId": project_id,
                        "title": title,
                        "status": "backlog",
                        "order": completed,
                        "completedAt": completed
                    })),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(2)).await;
        inserted.push(
            outcome.results[0]["id"]
                .as_str()
                .expect("id string")
                .to_string(),
        );
    }

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "gte", "field": "completedAt", "value": 20}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(
        docs_ids(&result),
        vec![inserted[1].clone(), inserted[2].clone()]
    );
    Ok(())
}

// filter eq on an indexed field (status) -> typed column path.
#[tokio::test]
async fn filter_eq_on_typed_indexed_column() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "eq", "field": "status", "value": "backlog"}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(docs_ids(&result), vec![items[0].clone(), items[2].clone()]);
    Ok(())
}

// filter range (gt) on an indexed numeric field (order) -> typed column path.
#[tokio::test]
async fn filter_range_on_typed_indexed_column() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "gt", "field": "order", "value": 3}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(docs_ids(&result), vec![items[3].clone(), items[4].clone()]);
    Ok(())
}

// filter composes with order + take: orders > 2 (3 rows), desc, take 2.
#[tokio::test]
async fn filter_composes_with_order_and_take() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "gt", "field": "order", "value": 2},
            "order": "desc",
            "take": 2
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(docs_ids(&result), vec![items[4].clone(), items[3].clone()]);
    Ok(())
}

// `in` on an indexed field selects a union of values.
#[tokio::test]
async fn filter_in_on_indexed_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "in", "field": "status", "values": ["backlog", "done"]}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(
        docs_ids(&result),
        vec![items[0].clone(), items[2].clone(), items[3].clone()]
    );
    Ok(())
}

// `and` combinator nests two conditions; `or` is exercised the same way.
#[tokio::test]
async fn filter_and_combinator() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {
                "op": "and",
                "exprs": [
                    {"op": "eq", "field": "status", "value": "in_progress"},
                    {"op": "gt", "field": "order", "value": 2}
                ]
            }
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(docs_ids(&result), vec![items[4].clone()]);
    Ok(())
}

// filter also composes with an index eq prefix.
#[tokio::test]
async fn filter_composes_with_index_eq() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "index": "by_project",
            "eq": [project_id],
            "filter": {"op": "eq", "field": "status", "value": "in_progress"}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;

    assert_eq!(docs_ids(&result), vec![items[1].clone(), items[4].clone()]);
    Ok(())
}

// malformed: unknown field -> BadRequest, never a 500 / raw SQL error.
#[tokio::test]
async fn filter_unknown_field_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "eq", "field": "bogus", "value": 1}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// malformed: get + filter -> BadRequest.
#[tokio::test]
async fn filter_with_get_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (_project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "get": items[0],
            "filter": {"op": "eq", "field": "status", "value": "backlog"}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// malformed: a wrong-typed value against an indexed column -> BadRequest.
#[tokio::test]
async fn filter_wrong_typed_value_on_indexed_column_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &filter_query(serde_json::json!({
            "table": "workItems",
            "filter": {"op": "eq", "field": "order", "value": "not a number"}
        })),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// ---------------------------------------------------------------------------
// int64 indexable as bigint — mirrors the Number→double precision path.
// Deviation from the task brief: the brief wrote `let db = fresh_db(&state).await`,
// but `fresh_db` always pushes the kanban schema, and a subsequent `push_schema`
// of the int64-only schema would be rejected as "removed table 'projects'".
// Instead we mirror `search_test.rs`'s `fresh_search_db`: create the DB and
// push the int64 schema directly.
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

async fn insert_event(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    ts: &str,
    kind: &str,
) -> anyhow::Result<String> {
    let outcome = execute_txn(
        pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "events".to_string(),
                doc: doc(serde_json::json!({ "ts": ts, "kind": kind })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    Ok(outcome.results[0]["id"]
        .as_str()
        .expect("id string")
        .to_string())
}

fn docs_kinds(result: QueryResult) -> Vec<String> {
    match result {
        QueryResult::Docs(docs) => docs
            .iter()
            .map(|d| d["kind"].as_str().expect("kind").to_string())
            .collect(),
        _ => panic!("expected Docs, got {result:?}"),
    }
}

#[tokio::test]
async fn int64_index_range_and_eq_compare_numerically() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();
    insert_event(&pool, &db, &schema, "100", "a").await?;
    insert_event(&pool, &db, &schema, "20", "b").await?;
    insert_event(&pool, &db, &schema, "3", "c").await?;

    // Numeric range [20, +inf) asc -> ["b" (20), "a" (100)] — NOT lexicographic
    // ("100" would sort before "20" as strings).
    let r = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![],
            gt: None,
            gte: Some(serde_json::json!("20")),
            lt: None,
            lte: None,
            order: Some(Order::Asc),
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
    assert_eq!(docs_kinds(r), vec!["b".to_string(), "a".to_string()]);

    // eq on the int64 field matches the decimal-string value.
    let r = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![serde_json::json!("100")],
            gt: None,
            gte: None,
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
    assert_eq!(docs_kinds(r), vec!["a".to_string()]);
    Ok(())
}

#[tokio::test]
async fn int64_index_count_and_aggregate() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();
    insert_event(&pool, &db, &schema, "10", "a").await?;
    insert_event(&pool, &db, &schema, "20", "b").await?;
    insert_event(&pool, &db, &schema, "30", "c").await?;

    let r = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![],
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
    assert!(matches!(r, QueryResult::Count(3)));

    let r = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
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
            aggregate: Some(AggregateSpec {
                op: Some(AggregateOp::Sum),
                group_by: GroupBy::Bool(false),
                aggregates: None,
                having: None,
            }),
        },
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    // SUM over an int64 field projects via ::text -> decimal string (exact).
    assert!(matches!(r, QueryResult::Aggregate(ref v) if v.as_str() == Some("60")));
    Ok(())
}

/// Query builder for the int64 aggregate tests: aggregate over the full
/// `by_ts` index (empty eq prefix), mirroring `aggregate_query` but on the
/// int64-schema `events` table.
fn int64_aggregate_query(spec: AggregateSpec) -> Query {
    Query {
        lookups: Vec::new(),
        table: "events".to_string(),
        get: None,
        index: Some("by_ts".to_string()),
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
        aggregate: Some(spec),
    }
}

// int64 sum/min/max project through the field's decimal-string convention, so
// aggregates past 2^53 — or past u64 entirely — are exact, where the old bare
// to_jsonb projection was an f64 JSON number (silently wrong for every JS
// consumer past 2^53, and wrong on the server itself past u64::MAX, where
// serde_json's integer paths give out). The wire-v2 multi-op map keeps the
// same exactness per alias.
#[tokio::test]
async fn int64_aggregate_sum_min_max_exact_past_2p53() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();
    // Three i64::MAX rows: sum = 27670116110564327421 — past u64::MAX
    // (18446744073709551615), so the old JSON-number path returned an f64
    // (2.7670116110564327e19) for it.
    insert_event(&pool, &db, &schema, "9223372036854775807", "a").await?;
    insert_event(&pool, &db, &schema, "9223372036854775807", "b").await?;
    insert_event(&pool, &db, &schema, "9223372036854775807", "c").await?;

    let sum = aggregate_scalar(
        &execute_query(
            &pool,
            &db,
            &schema,
            &int64_aggregate_query(agg(AggregateOp::Sum)),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(sum, serde_json::json!("27670116110564327421"));

    let min = aggregate_scalar(
        &execute_query(
            &pool,
            &db,
            &schema,
            &int64_aggregate_query(agg(AggregateOp::Min)),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(min, serde_json::json!("9223372036854775807"));

    let max = aggregate_scalar(
        &execute_query(
            &pool,
            &db,
            &schema,
            &int64_aggregate_query(agg(AggregateOp::Max)),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(max, serde_json::json!("9223372036854775807"));

    // Wire-v2 multi-op: one query, aliased ops, every field op exact-string;
    // count keeps its integer form.
    let multi_spec = AggregateSpec {
        op: None,
        group_by: GroupBy::Bool(false),
        aggregates: Some(std::collections::BTreeMap::from([
            ("total".to_string(), AggregateOp::Sum),
            ("lo".to_string(), AggregateOp::Min),
            ("hi".to_string(), AggregateOp::Max),
            ("n".to_string(), AggregateOp::Count),
        ])),
        having: None,
    };
    let r = execute_query(
        &pool,
        &db,
        &schema,
        &int64_aggregate_query(multi_spec),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    let multi = match r {
        QueryResult::AggregateMulti(v) => v,
        other => panic!("expected AggregateMulti variant, got {other:?}"),
    };
    assert_eq!(
        multi,
        serde_json::json!({
            "total": "27670116110564327421",
            "lo": "9223372036854775807",
            "hi": "9223372036854775807",
            "n": 3
        })
    );
    Ok(())
}

// avg over an int64 field stays a JSON number — the documented f64 form. A
// fractional mean has no int64 representation, so the decimal-string
// convention cannot apply without inventing a numeric-string type for it.
#[tokio::test]
async fn int64_aggregate_avg_stays_number() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();
    insert_event(&pool, &db, &schema, "3", "a").await?;
    insert_event(&pool, &db, &schema, "4", "b").await?;

    let avg = aggregate_scalar(
        &execute_query(
            &pool,
            &db,
            &schema,
            &int64_aggregate_query(agg(AggregateOp::Avg)),
            &PrincipalCtx::bypass(),
            false,
        )
        .await?,
    );
    assert_eq!(avg, serde_json::json!(3.5));
    Ok(())
}

// =====================================================================
// Field projection (Query.fields)
// =====================================================================

/// Builds a query via the wire shape (the same serde path clients exercise)
/// with only the projection-relevant pieces set.
fn projection_query(table: &str, extra: serde_json::Value, fields: &[&str]) -> Query {
    let mut value = serde_json::json!({"table": table});
    let obj = value.as_object_mut().expect("object");
    if let Some(extra_obj) = extra.as_object() {
        for (k, v) in extra_obj {
            obj.insert(k.clone(), v.clone());
        }
    }
    obj.insert(
        "fields".to_string(),
        serde_json::Value::Array(fields.iter().map(|f| serde_json::json!(f)).collect()),
    );
    serde_json::from_value(value).expect("parse projection query")
}

/// Sorted key set of a result doc, for exact projected-shape assertions.
fn sorted_doc_keys(doc: &serde_json::Value) -> Vec<&str> {
    let mut keys: Vec<&str> = doc
        .as_object()
        .expect("doc object")
        .keys()
        .map(|k| k.as_str())
        .collect();
    keys.sort_unstable();
    keys
}

async fn fetch_raw_compiled_docs(
    pool: &PgPool,
    compiled: rtdb_server::query::CompiledQuery,
) -> anyhow::Result<Vec<serde_json::Value>> {
    let mut query = sqlx::query_as::<_, (String, serde_json::Value, i64, i64)>(
        sqlx::AssertSqlSafe(compiled.sql.clone()),
    );
    for bind in compiled.binds {
        query = match bind {
            EqBind::Text(value) => query.bind(value),
            EqBind::Num(value) => query.bind(value),
            EqBind::Bool(value) => query.bind(value),
            EqBind::I64(value) => query.bind(value),
        };
    }
    Ok(query
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|(_, doc, _, _)| doc)
        .collect())
}

// (a) collect + fields: docs carry exactly the system fields + the listed
// user fields; every unlisted user field is dropped.
#[tokio::test]
async fn projection_collect_subsets_user_fields_and_keeps_system() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query("workItems", serde_json::json!({}), &["title", "status"]),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match result {
        QueryResult::Docs(docs) => {
            assert_eq!(docs.len(), 5);
            for doc in &docs {
                assert_eq!(
                    sorted_doc_keys(doc),
                    vec!["_creationTime", "_id", "_version", "status", "title"]
                );
                assert!(
                    doc["title"]
                        .as_str()
                        .is_some_and(|t| t.starts_with("item "))
                );
                assert!(doc["status"].is_string());
            }
        }
        other => panic!("expected Docs variant, got {other:?}"),
    }
    Ok(())
}

// (b) fields: [] is meaningful — system fields only (an ids-only view).
#[tokio::test]
async fn projection_empty_fields_list_is_system_fields_only() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let result = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query("workItems", serde_json::json!({}), &[]),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match result {
        QueryResult::Docs(docs) => {
            assert_eq!(docs.len(), 5);
            for doc in &docs {
                assert_eq!(
                    sorted_doc_keys(doc),
                    vec!["_creationTime", "_id", "_version"]
                );
            }
        }
        other => panic!("expected Docs variant, got {other:?}"),
    }
    Ok(())
}

// (c) projection composes with get and paginate: point reads and every page
// of a pagination carry the projected shape, and cursors still work.
#[tokio::test]
async fn projection_composes_with_get_and_paginate() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, items) = seed_kanban(&pool, &db, &schema).await?;

    // get: Doc(Some) carries only system fields + title.
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query(
            "workItems",
            serde_json::json!({"get": items[0]}),
            &["title"],
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match result {
        QueryResult::Doc(Some(doc)) => {
            assert_eq!(
                sorted_doc_keys(&doc),
                vec!["_creationTime", "_id", "_version", "title"]
            );
            assert_eq!(doc["_id"], serde_json::json!(items[0]));
        }
        other => panic!("expected Doc(Some(_)), got {other:?}"),
    }

    // paginate page 1: projected docs + a next cursor minted from the
    // unprojected row (cursor building runs inside the terminal, before
    // projection).
    let page1 = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query(
            "workItems",
            serde_json::json!({"index": "by_project", "eq": [project_id], "paginate": {"numItems": 2}}),
            &["status"],
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    let cursor = match &page1 {
        QueryResult::Paginated(page) => {
            assert_eq!(page.docs.len(), 2);
            for doc in &page.docs {
                assert_eq!(
                    sorted_doc_keys(doc),
                    vec!["_creationTime", "_id", "_version", "status"]
                );
            }
            page.next_cursor.clone().expect("page 1 has a next cursor")
        }
        other => panic!("expected Paginated variant, got {other:?}"),
    };

    // Page 2 follows that cursor and is projected too.
    let page2 = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query(
            "workItems",
            serde_json::json!({"index": "by_project", "eq": [project_id], "paginate": {"numItems": 2, "cursor": cursor}}),
            &["status"],
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    match page2 {
        QueryResult::Paginated(page) => {
            assert_eq!(page.docs.len(), 2);
            for doc in &page.docs {
                assert_eq!(
                    sorted_doc_keys(doc),
                    vec!["_creationTime", "_id", "_version", "status"]
                );
            }
        }
        other => panic!("expected Paginated variant, got {other:?}"),
    }
    Ok(())
}

// (d) unknown projection field -> BadRequest; listing the system fields
// explicitly is an accepted no-op.
#[tokio::test]
async fn projection_unknown_field_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    seed_kanban(&pool, &db, &schema).await?;

    let err = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query("workItems", serde_json::json!({}), &["title", "bogus"]),
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("unknown projection field must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);

    // The system fields may be listed explicitly (always kept anyway).
    let result = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query(
            "workItems",
            serde_json::json!({}),
            &["_id", "_creationTime", "_version", "title"],
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert!(matches!(result, QueryResult::Docs(ref docs) if docs.len() == 5));
    Ok(())
}

// (e) doc-less terminals are unaffected by construction: count still counts,
// aggregate still aggregates — projection neither errors nor changes them.
#[tokio::test]
async fn projection_doc_less_terminals_unaffected() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();

    let (project_id, _) = seed_kanban(&pool, &db, &schema).await?;

    let count = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query(
            "workItems",
            serde_json::json!({"index": "by_status", "eq": ["backlog"], "count": true}),
            &["title"],
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert_eq!(count_value(&count), 2);

    // order values 1..=5 sum to 15.
    let agg = execute_query(
        &pool,
        &db,
        &schema,
        &projection_query(
            "workItems",
            serde_json::json!({"index": "by_project_and_order", "eq": [project_id], "aggregate": {"op": "sum"}}),
            &["title"],
        ),
        &PrincipalCtx::bypass(),
        false,
    )
    .await?;
    assert!(matches!(agg, QueryResult::Aggregate(ref v) if v.as_f64() == Some(15.0)));
    Ok(())
}

#[tokio::test]
async fn projection_collect_sql_returns_only_requested_fields() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_db(&state).await;
    let schema = kanban_schema();
    let project_id = insert_project(&pool, &db, &schema, "Projection").await?;
    let large_title = "x".repeat(10_000);

    for (title, status, order, completed_at) in [
        (
            large_title.as_str(),
            "backlog",
            1.0,
            Some(serde_json::Value::Null),
        ),
        ("small", "done", 2.0, None),
        ("skip", "blocked", 3.0, None),
    ] {
        let mut item = serde_json::json!({
            "projectId": project_id,
            "title": title,
            "status": status,
            "order": order
        });
        if let Some(value) = completed_at {
            item["completedAt"] = value;
        }
        execute_txn(
            &pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "workItems".to_string(),
                    doc: doc(item),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await?;
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".\"{}\" SET \"doc\" = jsonb_set(\"doc\", '{{completedAt}}', 'null'::jsonb, true) WHERE \"doc\"->>'title' = $1",
        rtdb_server::ddl::pg_schema(&db),
        rtdb_server::ddl::pg_table("workItems")
    )))
    .bind(&large_title)
    .execute(&pool)
    .await?;

    let query = projection_query(
        "workItems",
        serde_json::json!({
            "index": "by_project_and_order",
            "eq": [project_id],
            "order": "desc",
            "filter": {"op": "neq", "field": "title", "value": "skip"}
        }),
        &["status", "completedAt", "status"],
    );
    let (compiled, _) =
        rtdb_server::query::compile_query(&db, &schema, &query, &PrincipalCtx::bypass(), false)?;
    assert!(compiled.sql.contains("\"doc\" - ARRAY("));
    assert!(compiled.sql.contains("jsonb_object_keys(\"doc\")"));
    assert!(compiled.sql.contains("<> ALL(ARRAY["));
    assert!(!compiled.sql.contains("jsonb_each(\"doc\")"));
    assert!(compiled.binds.ends_with(&[
        EqBind::Text("completedAt".to_string()),
        EqBind::Text("status".to_string()),
    ]));
    let raw_docs = fetch_raw_compiled_docs(&pool, compiled).await?;

    assert_eq!(raw_docs.len(), 2);
    assert_eq!(raw_docs[0], serde_json::json!({"status": "done"}));
    assert_eq!(
        raw_docs[1],
        serde_json::json!({"completedAt": null, "status": "backlog"})
    );
    assert!(!raw_docs[0].as_object().unwrap().contains_key("title"));
    assert!(!raw_docs[1].as_object().unwrap().contains_key("title"));

    let first_query = Query {
        lookups: Vec::new(),
        first: true,
        order: Some(Order::Asc),
        ..query.clone()
    };
    let (first, _) = rtdb_server::query::compile_query(
        &db,
        &schema,
        &first_query,
        &PrincipalCtx::bypass(),
        false,
    )?;
    assert_eq!(first.terminal, "first");
    let first_docs = fetch_raw_compiled_docs(&pool, first).await?;
    assert_eq!(
        first_docs,
        vec![serde_json::json!({"completedAt": null, "status": "backlog"})]
    );
    assert!(!first_docs[0].as_object().unwrap().contains_key("title"));

    let unique_query = Query {
        lookups: Vec::new(),
        unique: true,
        eq: vec![serde_json::json!(project_id), serde_json::json!(1.0)],
        order: None,
        ..query.clone()
    };
    let (unique, _) = rtdb_server::query::compile_query(
        &db,
        &schema,
        &unique_query,
        &PrincipalCtx::bypass(),
        false,
    )?;
    assert_eq!(unique.terminal, "unique");
    let unique_docs = fetch_raw_compiled_docs(&pool, unique).await?;
    assert_eq!(
        unique_docs,
        vec![serde_json::json!({"completedAt": null, "status": "backlog"})]
    );
    assert!(!unique_docs[0].as_object().unwrap().contains_key("title"));

    let unprojected = rtdb_server::query::compile_query(
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            fields: None,
            ..query
        },
        &PrincipalCtx::bypass(),
        false,
    )?
    .0;
    assert!(
        unprojected
            .sql
            .contains("SELECT \"id\", \"doc\", \"created_at\"")
    );
    Ok(())
}

#[tokio::test]
async fn projection_keeps_owner_and_collaborator_authorization() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = crate::common::wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    db::create_database(&pool, &db).await?;
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "notes": {
                "fields": {
                    "title": {"type": "string"},
                    "userId": {"type": "string"},
                    "collaborators": {
                        "type": "optional",
                        "inner": {"type": "array", "element": {"type": "string"}}
                    }
                },
                "ownerField": "userId",
                "collaboratorsField": "collaborators"
            }
        }
    }))?;
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "notes".to_string(),
                doc: doc(serde_json::json!({
                    "title": "shared",
                    "userId": "alice",
                    "collaborators": ["bob"]
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let owner_ctx = PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some("alice".to_string()),
        ..Default::default()
    };
    let auth_query = projection_query("notes", serde_json::json!({}), &[]);
    let (compiled, _) =
        rtdb_server::query::compile_query(&db, &schema, &auth_query, &owner_ctx, false)?;
    assert!(
        compiled
            .sql
            .contains("SELECT \"id\", '{}'::jsonb, \"created_at\"")
    );
    assert!(compiled.sql.contains("doc->>'userId'"));
    assert!(!compiled.sql.contains("jsonb_each(\"doc\")"));

    for (user_id, expected_count) in [("alice", 1), ("bob", 1), ("carol", 0)] {
        let result = execute_query(
            &pool,
            &db,
            &schema,
            &projection_query("notes", serde_json::json!({}), &[]),
            &PrincipalCtx {
                owner_scope: None,
                insert_values: None,
                user_id: Some(user_id.to_string()),
                ..Default::default()
            },
            false,
        )
        .await?;
        match result {
            QueryResult::Docs(docs) => {
                assert_eq!(docs.len(), expected_count);
                for projected in docs {
                    assert_eq!(
                        sorted_doc_keys(&projected),
                        vec!["_creationTime", "_id", "_version"]
                    );
                }
            }
            other => panic!("expected Docs variant, got {other:?}"),
        }
    }
    Ok(())
}

// =====================================================================
// RT-002 regression (adversarial round 1, high): int64 filters compared
// via ::float8 on the jsonb path — `eq 9007199254740993` matched (and
// deleteByQuery destroyed) the row holding 9007199254740992, and the
// exact int64 string form was rejected on that path while the indexed
// path required it. Both paths now compile int64 comparisons to exact
// int8/i64 binds and accept the same value kinds.
// =====================================================================
fn nodes_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": {"nodes": {
                             "fields": {"name": {"type": "string"},
                                        "i": {"type": "int64"},
                                        "ii": {"type": "int64"}},
                             "indexes": [{"name": "by_ii", "fields": ["ii"]}]}}
    }))
    .expect("parse nodes schema")
}

async fn seed_int64_pair(pool: &PgPool, db: &str, schema: &SchemaDef) {
    ddl::push_schema(pool, db, schema.clone())
        .await
        .expect("push nodes schema");
    for (name, v) in [
        ("keep", 9007199254740992i64),
        ("target", 9007199254740993i64),
    ] {
        execute_txn(
            pool,
            db,
            schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "nodes".to_string(),
                    doc: doc(serde_json::json!({
                        "name": name,
                        "i": v.to_string(),
                        "ii": v.to_string()
                    })),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("seed node");
    }
}

#[tokio::test]
async fn int64_filters_are_exact_and_kind_consistent_across_paths() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .with_test_writer()
        .try_init();
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&pool, &name).await?;
    let db = crate::common::wrap_test_db(name);
    let schema = nodes_schema();
    seed_int64_pair(&pool, db.as_str(), &schema).await;
    let ctx = PrincipalCtx::bypass();

    let names = |result: &QueryResult| -> Vec<String> {
        match result {
            QueryResult::Docs(docs) => docs
                .iter()
                .filter_map(|d| d.get("name").and_then(|n| n.as_str()).map(String::from))
                .collect(),
            other => panic!("expected Docs result, got {other:?}"),
        }
    };
    async fn run(
        pool: &PgPool,
        db: &str,
        schema: &SchemaDef,
        filter: serde_json::Value,
    ) -> QueryResult {
        let q: Query = serde_json::from_value(serde_json::json!({
            "table": "nodes", "filter": filter
        }))
        .expect("parse query");
        execute_query(pool, db, schema, &q, &PrincipalCtx::bypass(), false)
            .await
            .expect("query runs")
    }

    // Exactness past 2^53, both paths, string form (the documented wire
    // convention).
    for field in ["i", "ii"] {
        let got = run(
            &pool,
            db.as_str(),
            &schema,
            serde_json::json!({"op": "eq", "field": field, "value": "9007199254740993"}),
        )
        .await;
        assert_eq!(names(&got), ["target"], "eq {field} string form");
        // Number form is accepted on BOTH paths now (kind consistency).
        let got = run(
            &pool,
            db.as_str(),
            &schema,
            serde_json::json!({"op": "eq", "field": field, "value": 9007199254740993u64}),
        )
        .await;
        assert_eq!(names(&got), ["target"], "eq {field} number form");
    }

    // Ordering is exact too: gt 9007199254740992 must return target, not
    // both rows.
    let got = run(
        &pool,
        db.as_str(),
        &schema,
        serde_json::json!({"op": "gt", "field": "i", "value": "9007199254740992"}),
    )
    .await;
    assert_eq!(names(&got), ["target"], "gt past 2^53");

    // deleteByQuery destroys exactly the matching row; `keep` survives.
    let outcome = execute_txn(
        &pool,
        db.as_str(),
        &schema,
        &Transaction {
            steps: vec![Step::DeleteByQuery {
                table: "nodes".to_string(),
                filter: serde_json::from_value(serde_json::json!(
                    {"op": "eq", "field": "i", "value": "9007199254740993"}
                ))
                .expect("parse filter"),
                limit: None,
            }],
        },
        &ctx,
        None,
    )
    .await
    .expect("deleteByQuery");
    assert_eq!(outcome.results[0]["deleted"], serde_json::json!(1));
    let got = run(
        &pool,
        db.as_str(),
        &schema,
        serde_json::json!({"op": "eq", "field": "i", "value": "9007199254740992"}),
    )
    .await;
    assert_eq!(names(&got), ["keep"], "keep survives");
    Ok(())
}

// =====================================================================
// RT-003 regression (adversarial round 1, high): paginate over an index
// on an optional field. ASC silently dropped the NULL sort group (rows
// lost, no error — `col > $v` never matches a stored NULL); DESC minted
// the cursor from an absent field with `.ok_or(internal)`, so the first
// page 500'd with an internal message in the body. Minting now emits
// JSON null for absent fields and the ASC resume predicate opens into
// the NULL group with an explicit `OR col IS NULL` arm.
// =====================================================================
#[tokio::test]
async fn paginate_over_an_optional_indexed_field_pages_every_row_both_directions()
-> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&pool, &name).await?;
    let db = crate::common::wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {"r": {
                         "fields": {"b": {"type": "optional", "inner": {"type": "string"}},
                                    "k": {"type": "number"}},
                         "indexes": [{"name": "by_b", "fields": ["b"]}]}}
    }))
    .expect("parse r schema");
    ddl::push_schema(&pool, db.as_str(), schema.clone()).await?;
    execute_txn(
        &pool,
        db.as_str(),
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "r".to_string(),
                doc: doc(serde_json::json!({"k": 0.0, "b": "x"})),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    execute_txn(
        &pool,
        db.as_str(),
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "r".to_string(),
                doc: doc(serde_json::json!({"k": 1.0, "b": "y"})),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    execute_txn(
        &pool,
        db.as_str(),
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "r".to_string(),
                doc: doc(serde_json::json!({"k": 2.0, "b": serde_json::Value::Null})),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    execute_txn(
        &pool,
        db.as_str(),
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "r".to_string(),
                doc: doc(serde_json::json!({"k": 3.0})),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    // `take` with no index returns all four rows in insertion order; the
    // paginated order per direction comes from the engine contract: nulls
    // last ascending, first descending, ties broken by k? No — by
    // created_at/id. We assert COVERAGE (all four rows, no dupes) per
    // direction plus a non-trivial split across pages, and that the same
    // take over the index agrees with the concatenation.
    async fn page_all(
        pool: &PgPool,
        db: &str,
        schema: &SchemaDef,
        order: &str,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        let mut cursor: Option<String> = None;
        let mut seen: Vec<serde_json::Value> = Vec::new();
        loop {
            let q: Query = serde_json::from_value(serde_json::json!({
                "table": "r", "index": "by_b", "order": order,
                "paginate": {"numItems": 2, "cursor": cursor}
            }))
            .expect("parse paginate query");
            let result =
                execute_query(pool, db, schema, &q, &PrincipalCtx::bypass(), false).await?;
            let QueryResult::Paginated(page) = result else {
                panic!("expected paginated result");
            };
            let got = page.docs.len();
            seen.extend(page.docs);
            match page.next_cursor {
                Some(c) => cursor = Some(c),
                None => break,
            }
            assert!(got > 0, "empty page with a next cursor");
        }
        Ok(seen)
    }

    let asc = page_all(&pool, db.as_str(), &schema, "asc").await?;
    let asc_ks: Vec<serde_json::Value> = asc.iter().map(|d| d["k"].clone()).collect();
    assert_eq!(asc_ks.len(), 4, "asc must page every row, got {asc:?}");
    assert_eq!(
        asc_ks,
        vec![
            serde_json::json!(0.0),
            serde_json::json!(1.0),
            serde_json::json!(2.0),
            serde_json::json!(3.0)
        ],
        "asc order nulls last"
    );

    let desc = page_all(&pool, db.as_str(), &schema, "desc").await?;
    let desc_ks: Vec<serde_json::Value> = desc.iter().map(|d| d["k"].clone()).collect();
    assert_eq!(desc_ks.len(), 4, "desc must page every row, got {desc:?}");
    assert_eq!(
        desc_ks,
        vec![
            serde_json::json!(3.0),
            serde_json::json!(2.0),
            serde_json::json!(1.0),
            serde_json::json!(0.0)
        ],
        "desc order nulls first"
    );
    Ok(())
}

// ===== RT-012: NUL (U+0000) in query values is rejected as BadRequest
// before it reaches a Postgres bind (adversarial round 1). =====

fn bare_string_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({"tables":{
      "d":{
        "fields":{
          "s": {"type": "string"},
          "plain": {"type": "string"}
        },
        "indexes": [{"name": "by_s", "fields": ["s"]},
                    {"name": "fts", "fields": ["plain"], "search": true}]
      }
    }}))
    .expect("parse schema")
}

fn bare_query() -> Query {
    Query {
        lookups: Vec::new(),
        table: "d".to_string(),
        get: None,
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
    }
}

#[tokio::test]
async fn nul_in_index_eq_value_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema = bare_string_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;

    let mut q = bare_query();
    q.index = Some("by_s".to_string());
    q.eq = vec![serde_json::json!("a\u{0}")];
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(err.message.contains("NUL"));
    Ok(())
}

#[tokio::test]
async fn nul_in_filter_value_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema = bare_string_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;

    let mut q = bare_query();
    q.filter = Some(rtdb_server::query::FilterExpr::Eq {
        field: "plain".to_string(),
        value: serde_json::json!("a\u{0}"),
    });
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(err.message.contains("NUL"));
    Ok(())
}

#[tokio::test]
async fn nul_in_search_text_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema = bare_string_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;

    let mut q = bare_query();
    q.search = Some(rtdb_server::query::SearchQuery {
        index: "fts".into(),
        query: "\u{0}".into(),
        filter: None,
        mode: None,
        snippet: None,
        rank_mode: None,
        min_similarity: None,
    });
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(err.message.contains("NUL"));
    Ok(())
}

// ===== RT-013: trgm search treats the query text literally — '%' and '_'
// are not LIKE wildcards (adversarial round 1). =====

fn trgm_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({"tables":{
      "d":{
        "fields":{"body": {"type": "string"}},
        "indexes":[{"name": "s", "fields": ["body"], "search": true, "trgm": true}]
      }
    }}))
    .expect("parse schema")
}

async fn trgm_seed(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    bodies: &[&str],
) -> anyhow::Result<()> {
    execute_txn(
        pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::InsertMany {
                table: "d".to_string(),
                docs: bodies
                    .iter()
                    .map(|b| doc(serde_json::json!({"body": b})))
                    .collect(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    Ok(())
}

async fn trgm_search(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    query: &str,
) -> anyhow::Result<Vec<String>> {
    let q = Query {
        search: Some(rtdb_server::query::SearchQuery {
            index: "s".into(),
            query: query.into(),
            filter: None,
            mode: Some(rtdb_server::query::SearchMode::Trgm),
            snippet: None,
            rank_mode: None,
            min_similarity: None,
        }),
        ..bare_query()
    };
    let result = execute_query(pool, db, schema, &q, &PrincipalCtx::bypass(), false).await?;
    match result {
        QueryResult::Docs(docs) => Ok(docs
            .into_iter()
            .filter_map(|d| d.get("body").and_then(|v| v.as_str()).map(String::from))
            .collect()),
        other => anyhow::bail!("expected Docs, got {other:?}"),
    }
}

#[tokio::test]
async fn trgm_percent_is_literal_not_wildcard() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = trgm_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    trgm_seed(&pool, &db, &schema, &["abc", "hello", "100% sure"]).await?;

    let hits = trgm_search(&pool, &db, &schema, "%").await?;
    assert_eq!(hits, vec!["100% sure".to_string()]);
    Ok(())
}

#[tokio::test]
async fn trgm_underscore_is_literal_not_wildcard() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = trgm_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    trgm_seed(&pool, &db, &schema, &["abc", "hello", "100% sure"]).await?;

    let hits = trgm_search(&pool, &db, &schema, "_").await?;
    assert!(hits.is_empty(), "expected no hits, got {hits:?}");
    let hits = trgm_search(&pool, &db, &schema, "a_c").await?;
    assert!(hits.is_empty(), "expected no hits, got {hits:?}");
    Ok(())
}

// ===== RT-014: distinct over an int64 index uses the decimal-string wire
// convention, and a double-precision aggregate overflow is BadRequest
// (adversarial round 1). =====

fn int64_number_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({"tables":{
      "d":{
        "fields":{"i": {"type": "int64"}, "n": {"type": "number"}},
        "indexes":[{"name": "by_i", "fields": ["i"]}, {"name": "by_n", "fields": ["n"]}]
      }
    }}))
    .expect("parse schema")
}

#[tokio::test]
async fn distinct_over_int64_returns_decimal_strings() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = int64_number_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::InsertMany {
                table: "d".to_string(),
                docs: vec![
                    doc(serde_json::json!({"i": "9007199254740993", "n": 1e300})),
                    doc(serde_json::json!({"i": "9223372036854775807", "n": 1e308})),
                    doc(serde_json::json!({"i": "1", "n": 1e308})),
                ],
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let q = Query {
        index: Some("by_i".to_string()),
        distinct: true,
        ..bare_query()
    };
    let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?;
    match result {
        QueryResult::Distinct(values) => assert_eq!(
            values,
            vec![
                serde_json::json!("1"),
                serde_json::json!("9007199254740993"),
                serde_json::json!("9223372036854775807"),
            ]
        ),
        other => anyhow::bail!("expected Distinct, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn aggregate_avg_number_overflow_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = int64_number_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::InsertMany {
                table: "d".to_string(),
                docs: vec![
                    doc(serde_json::json!({"i": "1", "n": 1e300})),
                    doc(serde_json::json!({"i": "2", "n": 1e308})),
                    doc(serde_json::json!({"i": "3", "n": 1e308})),
                ],
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let q = Query {
        index: Some("by_n".to_string()),
        aggregate: Some(AggregateSpec {
            op: Some(AggregateOp::Avg),
            group_by: GroupBy::Bool(false),
            having: None,
            aggregates: None,
        }),
        ..bare_query()
    };
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("expected bad request");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// ===== Adversarial round 4 (build 0868f236): RT-162, RT-163, RT-105, RT-152.
// Four query-compilation defects: a 500 on `contains` with a non-string
// operand, a 500 on boolean min/max, JSON-number group keys over int64, and
// range-bound type errors reported as "eq value ..." =====

fn array_and_bool_schema() -> SchemaDef {
    // `s`/`b` are optional so the contains test can seed rows with only the
    // array fields; the boolean-aggregate test fills them.
    serde_json::from_value(serde_json::json!({"tables":{
      "items":{
        "fields":{
          "v": {"type": "array", "element": {"type": "string"}},
          "ids": {"type": "array", "element": {"type": "id", "table": "items"}},
          "s": {"type": "optional", "inner": {"type": "string"}},
          "b": {"type": "optional", "inner": {"type": "boolean"}}
        },
        "indexes":[{"name": "by_s_b", "fields": ["s", "b"]}]
      }
    }}))
    .expect("parse schema")
}

/// RT-162: a number/fraction/boolean `contains` operand on an unindexed
/// array<string>/array<id> field rode the jsonb `?` path with its JSON type,
/// and Postgres answered `operator does not exist: jsonb ? double precision`
/// / `jsonb ? boolean` — a 500 INTERNAL for a trivially reachable query.
/// Non-string operands now compile to `@>` with a one-element-array operand,
/// so the JSON kind is preserved and the query answers 200 (no match: the
/// stored elements are strings, and 3 != "3").
#[tokio::test]
async fn contains_non_string_operand_on_string_array_answers_not_500() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = array_and_bool_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "items".to_string(),
                doc: doc(serde_json::json!({"v": ["a", "b"], "ids": []})),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    for value in [
        serde_json::json!(3),
        serde_json::json!(3.5),
        serde_json::json!(true),
    ] {
        for field in ["v", "ids"] {
            let q: Query = serde_json::from_value(serde_json::json!({
                "table": "items",
                "filter": {"op": "contains", "field": field, "value": value}
            }))
            .expect("parse contains query");
            let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
                .await
                .expect("contains query must answer, not 500");
            let QueryResult::Docs(docs) = result else {
                anyhow::bail!("expected Docs, got {result:?}");
            };
            assert!(
                docs.is_empty(),
                "a {value} operand cannot match string elements"
            );
        }
    }

    // Control: the string operand still matches through the `?` path.
    let q: Query = serde_json::from_value(serde_json::json!({
        "table": "items",
        "filter": {"op": "contains", "field": "v", "value": "a"}
    }))
    .expect("parse contains query");
    let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?;
    let QueryResult::Docs(docs) = result else {
        anyhow::bail!("expected Docs");
    };
    assert_eq!(docs.len(), 1);
    Ok(())
}

/// RT-163: Postgres has no `min(boolean)`/`max(boolean)` aggregate — the
/// aggregate terminal emitted bare `MIN("col")` and Postgres rejected it at
/// execution (500 INTERNAL). Boolean min/max now route through `BOOL_AND`/
/// `BOOL_OR`, which is exactly min/max under the false < true ordering the
/// corpus pins (`min-boolean-false-beats-true` / `max-boolean-true-wins`).
#[tokio::test]
async fn aggregate_min_max_over_boolean_index_field_answers_false_and_true() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = array_and_bool_schema();
    ddl::push_schema(&pool, &db, schema.clone()).await?;
    execute_txn(
        &pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::InsertMany {
                table: "items".to_string(),
                docs: vec![
                    doc(serde_json::json!({"s": "todo", "b": true, "v": [], "ids": []})),
                    doc(serde_json::json!({"s": "todo", "b": false, "v": [], "ids": []})),
                ],
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    for (op, expected) in [
        (AggregateOp::Min, serde_json::json!(false)),
        (AggregateOp::Max, serde_json::json!(true)),
    ] {
        let q = Query {
            table: "items".to_string(),
            index: Some("by_s_b".to_string()),
            eq: vec![serde_json::json!("todo")],
            aggregate: Some(agg(op)),
            ..bare_query()
        };
        let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?;
        assert_eq!(aggregate_scalar(&result), expected);
    }
    Ok(())
}

/// RT-105: grouped aggregate keys over an int64 index field were bare JSON
/// numbers (`to_jsonb(col)` on a bigint column) — every f64-parsing client
/// collapses 9007199254740993 and 9007199254740992 onto the same key. The
/// key must project through the same int64 decimal-string wire convention
/// `distinct` and `sum`/`min`/`max` already follow, in both the legacy
/// `{key, value}` shape and the wire-v2 `{keys, values}` shape. Ordering
/// stays numeric (ascending), not lexicographic.
#[tokio::test]
async fn aggregate_group_keys_over_int64_are_decimal_strings() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();
    insert_event(&pool, &db, &schema, "9007199254740993", "a").await?;
    insert_event(&pool, &db, &schema, "9007199254740992", "b").await?;

    // Legacy grouped shape (`groupBy: true` groups by the field after eq):
    // {key: "9007...992", value: 1}, {key: "9007...993", value: 1}.
    let q: Query = serde_json::from_value(serde_json::json!({
        "table": "events",
        "index": "by_ts",
        "aggregate": {"op": "count", "groupBy": true}
    }))
    .expect("parse grouped query");
    let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?;
    let QueryResult::AggregateGroups(groups) = result else {
        anyhow::bail!("expected AggregateGroups, got {result:?}");
    };
    assert_eq!(
        groups.iter().map(|g| g.key.clone()).collect::<Vec<_>>(),
        vec![
            serde_json::json!("9007199254740992"),
            serde_json::json!("9007199254740993"),
        ],
        "legacy group keys must be decimal strings, ascending numerically"
    );

    // Wire-v2 grouped shape (`aggregates` map + explicit `groupBy` list):
    // {keys: ["9007...992"], values: {"c": 1}}, then the ...993 group.
    let q: Query = serde_json::from_value(serde_json::json!({
        "table": "events",
        "index": "by_ts",
        "aggregate": {"aggregates": {"c": "count"}, "groupBy": ["ts"]}
    }))
    .expect("parse multi-grouped query");
    let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?;
    let QueryResult::AggregateMultiGroups(rows) = result else {
        anyhow::bail!("expected AggregateMultiGroups, got {result:?}");
    };
    assert_eq!(
        rows.iter().map(|r| r.keys.clone()).collect::<Vec<_>>(),
        vec![
            vec![serde_json::json!("9007199254740992")],
            vec![serde_json::json!("9007199254740993")],
        ],
        "wire-v2 group keys must be decimal strings, ascending numerically"
    );
    Ok(())
}

/// RT-152: a range bound (`gt`/`gte`/`lt`/`lte`) shares its type validator
/// with `eq`, so its failures surfaced as "eq value must be ..." — the wrong
/// frame (bounds are single values, not the one-element arrays `eq` takes).
/// The message must name the offending bound; the scalar form still works.
#[tokio::test]
async fn range_bound_type_errors_name_the_bound_not_eq() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();

    // The defect trigger: the array shape `eq` uses, on `gte`.
    let q: Query = serde_json::from_value(serde_json::json!({
        "table": "events",
        "index": "by_ts",
        "eq": [],
        "gte": ["5"],
        "lte": ["9"],
        "count": true
    }))
    .expect("parse range query");
    let err = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("array-shaped bound must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        !err.message.starts_with("eq value"),
        "the message must not name the eq frame, got: {}",
        err.message
    );
    assert!(
        err.message.starts_with("range bound 'gte'"),
        "the message must name the offending bound, got: {}",
        err.message
    );

    // A scalar bound of the right type still works (control).
    let q: Query = serde_json::from_value(serde_json::json!({
        "table": "events",
        "index": "by_ts",
        "eq": [],
        "gte": "5",
        "lte": "9",
        "count": true
    }))
    .expect("parse range query");
    let result = execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?;
    assert!(matches!(result, QueryResult::Count(0)));
    Ok(())
}

// =============================================================================
// RT-165: int64 cursor values must be decimal strings. spec/pagination.json
// pins this twice: int64-cursor-number-value-rejected answers BAD_REQUEST and
// int64-cursor-mid-numeric (string int64 slot + numeric created_at slot) is
// admitted.
// =============================================================================

// A JSON number in an int64 keyset slot is a garbage cursor: a value past 2^53
// cannot survive the f64 wire type exactly, so coercing it would silently
// resume at the wrong page instead of failing closed.
#[tokio::test]
async fn int64_cursor_number_value_is_rejected() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let db = fresh_int64_db(&state).await;
    let schema = int64_schema();
    insert_event(&pool, &db, &schema, "1", "a").await?;
    insert_event(&pool, &db, &schema, "2", "b").await?;

    // The keyset over by_ts (no eq prefix) is [ts, created_at, id]; the int64
    // slot spelled as a JSON number (9.5e15, past 2^53) must be a kind error.
    let number_slot = Paginate {
        cursor: Some(encode_cursor(&[
            serde_json::json!(9_500_000_000_000_000u64),
            serde_json::json!(0),
            serde_json::json!(""),
        ])?),
        num_items: 2,
    };
    let err = execute_query(
        &pool,
        &db,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "events".to_string(),
            get: None,
            index: Some("by_ts".to_string()),
            eq: vec![],
            gt: None,
            gte: None,
            lt: None,
            lte: None,
            order: Some(Order::Asc),
            take: None,
            unique: false,
            first: false,
            count: false,
            distinct: false,
            paginate: Some(number_slot),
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
    .await
    .expect_err("number-spelled int64 cursor value must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message.contains("decimal string"),
        "the message must name the int64 kind rule, got: {}",
        err.message
    );

    // Control: the same boundary spelled as the canonical decimal string is
    // admitted — the minted form round-trips.
    let string_slot = Paginate {
        cursor: Some(encode_cursor(&[
            serde_json::json!("9500000000000000"),
            serde_json::json!(0),
            serde_json::json!(""),
        ])?),
        num_items: 2,
    };
    let (docs, _) = paginated(
        execute_query(
            &pool,
            &db,
            &schema,
            &Query {
                lookups: Vec::new(),
                table: "events".to_string(),
                get: None,
                index: Some("by_ts".to_string()),
                eq: vec![],
                gt: None,
                gte: None,
                lt: None,
                lte: None,
                order: Some(Order::Asc),
                take: None,
                unique: false,
                first: false,
                count: false,
                distinct: false,
                paginate: Some(string_slot),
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
        .await?,
    );
    assert!(
        docs.is_empty(),
        "9.5e15 sorts past every seeded ts, so the resume page is empty: {docs:?}"
    );
    Ok(())
}

async fn adv_db(schema: serde_json::Value) -> (PgPool, crate::common::TestDb, SchemaDef) {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db_name = wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(schema).expect("parse schema");
    ddl::push_schema(&state.pool, &db_name, schema.clone())
        .await
        .expect("push schema");
    (state.pool.clone(), db_name, schema)
}

async fn adv_insert(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    value: serde_json::Value,
) -> Result<(), rtdb_server::error::RtDbError> {
    execute_txn(
        pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "a".into(),
                doc: doc(value),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .map(|_| ())
}

async fn adv_query(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    q: serde_json::Value,
) -> Result<QueryResult, rtdb_server::error::RtDbError> {
    let q: Query = serde_json::from_value(q).expect("parse query");
    execute_query(pool, db, schema, &q, &PrincipalCtx::bypass(), false).await
}

// r1-sql-schema-09
#[tokio::test]
async fn filter_on_any_and_union_fields_compares_by_json_kind() -> anyhow::Result<()> {
    let (pool, db, schema) = adv_db(serde_json::json!({"tables":{"a":{
        "fields":{"n":{"type":"string"},"x":{"type":"any"},
                  "u":{"type":"union","variants":[{"type":"string"},{"type":"number"}]}},
        "indexes":[]}}}))
    .await;
    for (n, x, u) in [
        ("num", serde_json::json!(5), serde_json::json!(5)),
        ("text", serde_json::json!("abc"), serde_json::json!("abc")),
        ("five", serde_json::json!("5"), serde_json::json!("5")),
        ("bool", serde_json::json!(true), serde_json::json!(7)),
        ("null", serde_json::json!(null), serde_json::json!(8)),
    ] {
        adv_insert(&pool, &db, &schema, serde_json::json!({"n":n,"x":x,"u":u})).await?;
    }
    for (filter, expected) in [
        (
            serde_json::json!({"op":"eq","field":"u","value":5}),
            vec!["num"],
        ),
        (
            serde_json::json!({"op":"eq","field":"u","value":"5"}),
            vec!["five"],
        ),
        (
            serde_json::json!({"op":"eq","field":"x","value":true}),
            vec!["bool"],
        ),
        (
            serde_json::json!({"op":"neq","field":"x","value":5}),
            vec!["bool", "five", "text"],
        ),
        (
            serde_json::json!({"op":"in","field":"x","values":["5","abc"]}),
            vec!["five", "text"],
        ),
    ] {
        let res = adv_query(
            &pool,
            &db,
            &schema,
            serde_json::json!({"table":"a","filter":filter}),
        )
        .await
        .map_err(|e| anyhow::anyhow!("{filter}: {}", e.message))?;
        let QueryResult::Docs(docs) = res else {
            panic!("expected Docs");
        };
        let mut got: Vec<&str> = docs.iter().map(|d| d["n"].as_str().expect("n")).collect();
        got.sort();
        assert_eq!(got, expected, "{filter}");
    }
    let err = adv_query(
        &pool,
        &db,
        &schema,
        serde_json::json!({"table":"a","filter":{"op":"in","field":"x","values":["5",5]}}),
    )
    .await
    .expect_err("mixed in list");
    assert_eq!(err.code, ErrorCode::BadRequest);
    Ok(())
}

// r1-sql-schema-09, partial-index predicate
#[tokio::test]
async fn partial_index_on_any_field_accepts_rows_of_another_kind() -> anyhow::Result<()> {
    let (pool, db, schema) = adv_db(serde_json::json!({"tables":{"a":{
        "fields":{"n":{"type":"string"},"x":{"type":"any"}},
        "indexes":[{"name":"by_n","fields":["n"],"unique":true,
                    "where":{"op":"eq","field":"x","value":5}}]}}}))
    .await;
    for x in [
        serde_json::json!("abc"),
        serde_json::json!("zzz"),
        serde_json::json!(true),
    ] {
        adv_insert(&pool, &db, &schema, serde_json::json!({"n":"a","x":x}))
            .await
            .map_err(|e| anyhow::anyhow!("{x}: {}", e.message))?;
    }
    adv_insert(&pool, &db, &schema, serde_json::json!({"n":"a","x":5})).await?;
    let err = adv_insert(&pool, &db, &schema, serde_json::json!({"n":"a","x":5}))
        .await
        .expect_err("unique among x = 5");
    assert_eq!(err.code, ErrorCode::Conflict);
    Ok(())
}

// r1-sql-schema-17
#[tokio::test]
async fn distinct_over_int64_orders_as_numbers() -> anyhow::Result<()> {
    let (pool, db, schema) = adv_db(serde_json::json!({"tables":{"a":{
        "fields":{"k":{"type":"optional","inner":{"type":"int64"}}},
        "indexes":[{"name":"by_k","fields":["k"]}]}}}))
    .await;
    for k in ["10", "-1", "100", "2", "9", "2"] {
        adv_insert(&pool, &db, &schema, serde_json::json!({"k":k})).await?;
    }
    adv_insert(&pool, &db, &schema, serde_json::json!({})).await?;
    let res = adv_query(
        &pool,
        &db,
        &schema,
        serde_json::json!({"table":"a","index":"by_k","distinct":true}),
    )
    .await?;
    assert_eq!(
        serde_json::to_value(&res)?,
        serde_json::json!(["-1", "2", "9", "10", "100", null])
    );
    Ok(())
}

// r1-sql-schema-23
#[tokio::test]
async fn query_naming_a_vector_index_is_a_bad_request() {
    let (pool, db, schema) = adv_db(serde_json::json!({"tables":{"a":{
        "fields":{"e":{"type":"vector","dimensions":2}},
        "indexes":[{"name":"v","fields":["e"],"vector":{"dimensions":2}}]}}}))
    .await;
    for extra in [
        serde_json::json!({}),
        serde_json::json!({"count":true}),
        serde_json::json!({"distinct":true}),
        serde_json::json!({"eq":["x"]}),
        serde_json::json!({"paginate":{"numItems":1}}),
    ] {
        let mut q = serde_json::json!({"table":"a","index":"v"});
        for (key, value) in extra.as_object().expect("object") {
            q[key] = value.clone();
        }
        let err = adv_query(&pool, &db, &schema, q.clone())
            .await
            .expect_err("vector index in index");
        assert_eq!(err.code, ErrorCode::BadRequest, "{q}: {}", err.message);
        assert_eq!(
            err.message, "index v is a vector index; use vectorSearch",
            "{q}"
        );
    }
}

// r3-sql-schema-03
#[tokio::test]
async fn ordering_a_string_literal_union_with_another_kind_is_a_bad_request() -> anyhow::Result<()>
{
    let (pool, db, schema) = adv_db(serde_json::json!({"tables":{"a":{
        "fields":{"r":{"type":"union","variants":[
            {"type":"literal","value":"a"},{"type":"literal","value":"b"}]}},
        "indexes":[]}}}))
    .await;
    adv_insert(&pool, &db, &schema, serde_json::json!({"r":"a"})).await?;
    let q = |op: &str, value: serde_json::Value| serde_json::json!({"table":"a","filter":{"op":op,"field":"r","value":value}});
    for op in ["gt", "gte", "lt", "lte"] {
        for value in [serde_json::json!(5), serde_json::json!(true)] {
            let err = adv_query(&pool, &db, &schema, q(op, value.clone()))
                .await
                .expect_err("kind mismatch");
            assert_eq!(
                err.code,
                ErrorCode::BadRequest,
                "{op} {value}: {}",
                err.message
            );
        }
    }
    let hit = adv_query(&pool, &db, &schema, q("gt", serde_json::json!("0"))).await?;
    assert_eq!(docs_ids(&hit).len(), 1);
    let none = adv_query(&pool, &db, &schema, q("eq", serde_json::json!(5))).await?;
    assert!(docs_ids(&none).is_empty());
    Ok(())
}

// r3-sql-schema-05
#[tokio::test]
async fn more_than_fifty_aggregates_return_every_alias() -> anyhow::Result<()> {
    let (pool, db, schema) = adv_db(serde_json::json!({"tables":{"a":{
        "fields":{"g":{"type":"string"},"n":{"type":"number"}},
        "indexes":[{"name":"by_g_n","fields":["g","n"]}]}}}))
    .await;
    adv_insert(&pool, &db, &schema, serde_json::json!({"g":"x","n":2})).await?;
    let aggregates: serde_json::Map<String, serde_json::Value> = (0..51)
        .map(|i| (format!("a{i:02}"), serde_json::json!("max")))
        .collect();
    for (eq, grouped) in [(vec!["x"], false), (vec![], true)] {
        let res = adv_query(
            &pool,
            &db,
            &schema,
            serde_json::json!({"table":"a","index":"by_g_n","eq":eq,
                "aggregate":{"aggregates":aggregates,"groupBy":grouped}}),
        )
        .await?;
        let res = serde_json::to_value(&res)?;
        let values = if grouped { &res[0]["values"] } else { &res };
        let values = values.as_object().expect("alias map");
        assert_eq!(values.len(), 51, "grouped={grouped}: {res}");
        assert!(values.values().all(|v| v.as_f64() == Some(2.0)), "{res}");
    }
    Ok(())
}
