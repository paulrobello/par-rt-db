use crate::common::test_state;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::ddl::push_schema;
use rtdb_server::error::ErrorCode;
use rtdb_server::query::{Query, QueryResult, VectorSearchQuery, execute_query};
use rtdb_server::schema::{
    DistanceMetric, FieldType, IndexDef, SchemaDef, TableDef, VectorIndexSpec,
};
use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{Step, Transaction};
use sqlx::Row;
use std::collections::BTreeMap;

fn vector_schema(dim: u32, with_filter: bool) -> SchemaDef {
    vector_schema_with_metric(dim, with_filter, DistanceMetric::Cosine)
}

fn vector_schema_with_metric(dim: u32, with_filter: bool, metric: DistanceMetric) -> SchemaDef {
    let mut fields = BTreeMap::new();
    fields.insert(
        "embedding".to_string(),
        FieldType::Vector { dimensions: dim },
    );
    if with_filter {
        fields.insert("userId".to_string(), FieldType::String);
    }
    let indexes = vec![IndexDef {
        name: "by_embedding".to_string(),
        fields: vec!["embedding".to_string()],
        search: false,
        vector: Some(VectorIndexSpec {
            dimensions: dim,
            filter_fields: if with_filter {
                vec!["userId".to_string()]
            } else {
                vec![]
            },
            metric,
        }),
        unique: false,
        r#where: None,
        language: None,
        trgm: false,
    }];
    let mut tables = BTreeMap::new();
    tables.insert(
        "docs".to_string(),
        TableDef {
            constraints: std::collections::BTreeMap::new(),
            defaults: std::collections::BTreeMap::new(),
            computed: std::collections::BTreeMap::new(),
            fields,
            indexes,
            owner_field: None,
            collaborators_field: None,
            ttl: None,
            updated_at_field: None,
            auto_increment_field: None,
            authorize: None,
            soft_delete: false,

            ..Default::default()
        },
    );
    SchemaDef { tables }
}

#[tokio::test]
async fn pgvector_extension_available_after_db_create() {
    let state = test_state().await;
    // fresh_db creates a database, which now runs CREATE EXTENSION vector.
    let db_name = crate::common::fresh_db(&state).await;

    let row = sqlx::query("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
        .fetch_one(&state.pool)
        .await
        .expect("vector extension row");
    let version: String = row.get("extversion");
    assert!(!version.is_empty(), "vector extension installed: {version}");

    // And the cosine-distance operator resolves (proves the extension is usable).
    let dist: f64 = sqlx::query_scalar("SELECT '[1,0,0]'::vector <=> '[0,1,0]'::vector")
        .fetch_one(&state.pool)
        .await
        .expect("cosine distance");
    assert!(
        (dist - 1.0).abs() < 1e-6,
        "orthogonal vectors have cosine distance 1, got {dist}"
    );

    let _ = db_name; // created; isolation by unique name
}

#[tokio::test]
async fn push_schema_creates_vector_column_and_hnsw_index() {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    push_schema(&state.pool, &db, vector_schema(3, true))
        .await
        .expect("push vector schema");

    // The vector column exists with type vector(3).
    let col: (String,) = sqlx::query_as(
        "SELECT format_type(a.atttypid, a.atttypmod) \
         FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
         JOIN pg_namespace n ON c.relnamespace = n.oid \
         WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = 'v_by_embedding'",
    )
    .bind(format!("db_{db}"))
    .bind("t_docs")
    .fetch_one(&state.pool)
    .await
    .expect("vector column row");
    assert_eq!(col.0, "vector(3)");

    // An HNSW index exists on it — assert both existence and access method.
    let idx: (String,) = sqlx::query_as(
        "SELECT indexdef FROM pg_indexes \
         WHERE schemaname = $1 AND tablename = $2 AND indexname = 'i_docs_by_embedding'",
    )
    .bind(format!("db_{db}"))
    .bind("t_docs")
    .fetch_one(&state.pool)
    .await
    .expect("index row");
    assert!(
        idx.0.contains("USING hnsw"),
        "vector index should be HNSW, got indexdef: {}",
        idx.0
    );

    // A filterField (userId) gets a typed f_ column; the vector field does NOT.
    let filter_col: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM pg_attribute a \
         JOIN pg_class c ON a.attrelid = c.oid \
         JOIN pg_namespace n ON c.relnamespace = n.oid \
         WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = 'f_userid'",
    )
    .bind(format!("db_{db}"))
    .bind("t_docs")
    .fetch_one(&state.pool)
    .await
    .expect("filter column row");
    assert_eq!(
        filter_col.0, 1,
        "vector filterField should get an f_ column"
    );

    let vec_field_col: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM pg_attribute a \
         JOIN pg_class c ON a.attrelid = c.oid \
         JOIN pg_namespace n ON c.relnamespace = n.oid \
         WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = 'f_embedding'",
    )
    .bind(format!("db_{db}"))
    .bind("t_docs")
    .fetch_one(&state.pool)
    .await
    .expect("vector field column row");
    assert_eq!(
        vec_field_col.0, 0,
        "the vector field must NOT get an f_ column (owned by v_)"
    );
}

#[tokio::test]
async fn changing_vector_dims_is_rejected() {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    push_schema(&state.pool, &db, vector_schema(3, false))
        .await
        .expect("push initial vector schema");
    let err = push_schema(&state.pool, &db, vector_schema(4, false))
        .await
        .expect_err("changing dimensions must be rejected");
    assert_eq!(
        err.code,
        ErrorCode::BadRequest,
        "dimension change should be a BadRequest: {:?}",
        err
    );
    // Changing dimensions changes both the `embedding` field type
    // (`Vector{dimensions:N}`) and the index spec. The field-type guard in
    // `detect_destructive_changes` fires first, so the message names the field
    // — either way it's a clean BadRequest naming the offending change, not a 500.
    assert!(
        err.message.contains("changed type of field")
            || err.message.contains("changed vector spec"),
        "message names the dimension change: {}",
        err.message
    );
}

fn vec_doc(emb: Vec<f64>) -> serde_json::Map<String, serde_json::Value> {
    serde_json::json!({ "embedding": emb })
        .as_object()
        .expect("vec_doc object")
        .clone()
}

async fn vec_db(state: &std::sync::Arc<rtdb_server::AppState>) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create database");
    push_schema(&state.pool, &name, vector_schema(3, false))
        .await
        .expect("push vector schema");
    crate::common::wrap_test_db(name)
}

/// Like `vec_db` but with a caller-chosen metric and dimension (ENH-007). The
/// metric-ranking tests need 2-D vectors to construct a case whose ordering
/// differs between cosine and L2/inner-product.
async fn vec_db_with_metric(
    state: &std::sync::Arc<rtdb_server::AppState>,
    dim: u32,
    metric: DistanceMetric,
) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create database");
    push_schema(
        &state.pool,
        &name,
        vector_schema_with_metric(dim, false, metric),
    )
    .await
    .expect("push vector schema");
    crate::common::wrap_test_db(name)
}

/// Task 5: an insert must maintain the `v_<index>` column — writing the doc's
/// vector field into `v_by_embedding` cast as `vector`. The bound value is the
/// JSON array's text form (`[1.0,2.0,3.0]`), which pgvector accepts and
/// normalizes on output to `[1,2,3]` (integer-valued floats render without `.0`).
#[tokio::test]
async fn insert_maintains_vector_column() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    execute_txn(
        &state.pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "docs".into(),
                doc: vec_doc(vec![1.0, 2.0, 3.0]),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert vector doc");
    let row: (Option<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"v_by_embedding\"::text FROM \"db_{db}\".\"t_docs\""
    )))
    .fetch_one(&state.pool)
    .await
    .expect("read vector column");
    assert_eq!(row.0.as_deref(), Some("[1,2,3]"));
}

/// Task 5 follow-up: patching a Vector field must also update the `v_<index>`
/// column. If `apply_update`'s vector handling regressed, inserts would keep
/// working (covered above) while embedding patches silently dropped — so this
/// pins the patch path to the same `v_by_embedding` invariant.
#[tokio::test]
async fn patch_maintains_vector_column() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);

    let insert_outcome = execute_txn(
        &state.pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "docs".into(),
                doc: vec_doc(vec![1.0, 2.0, 3.0]),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert vector doc");
    let id = insert_outcome.results[0]["id"]
        .as_str()
        .expect("inserted id")
        .to_string();

    let mut fields = serde_json::Map::new();
    fields.insert("embedding".to_string(), serde_json::json!([4.0, 5.0, 6.0]));

    execute_txn(
        &state.pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "docs".into(),
                id,
                fields,
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("patch vector embedding");

    let row: (Option<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"v_by_embedding\"::text FROM \"db_{db}\".\"t_docs\""
    )))
    .fetch_one(&state.pool)
    .await
    .expect("read vector column after patch");
    assert_eq!(row.0.as_deref(), Some("[4,5,6]"));
}

/// Task 6: vectorSearch ranks rows by cosine distance (`<=>`) ascending and
/// honors `limit`. With query `[1,0,0]` and rows `[1,0,0]`/`[0,1,0]`/`[0.9,0.4,0]`,
/// the closest two are `[1,0,0]` (distance 0) and `[0.9,0.4,0]` (~0.21); the
/// omitted row is `[0,1,0]` (distance 1) — confirming ranking, not insertion.
#[tokio::test]
async fn vector_search_ranks_by_cosine_and_applies_limit() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    for emb in [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.9, 0.4, 0.0]] {
        execute_txn(
            &state.pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".into(),
                    doc: vec_doc(emb.to_vec()),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert vector doc");
    }
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0, 0.0], "limit": 2}
    }))
    .expect("parse vectorSearch query");
    let res = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect("execute vectorSearch");
    let docs = match res {
        QueryResult::Docs(d) => d,
        _ => panic!("expected Docs"),
    };
    assert_eq!(docs.len(), 2, "limit honored");
    assert_eq!(
        docs[0]["embedding"],
        serde_json::json!([1.0, 0.0, 0.0]),
        "identical vector ranks first"
    );
    assert_eq!(
        docs[1]["embedding"],
        serde_json::json!([0.9, 0.4, 0.0]),
        "second-closest ranks next; the farthest ([0,1,0]) is omitted"
    );
}

/// `vectorSearch` rejects a query vector whose length differs from the index's
/// declared dimensions. Otherwise pgvector would 500 at query time.
#[tokio::test]
async fn vector_search_rejects_length_mismatch() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0], "limit": 1}
    }))
    .expect("parse vectorSearch query");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("length mismatch should be rejected");
    assert!(
        err.message.contains("dimensions"),
        "message names dimensions: {}",
        err.message
    );
}

/// A non-finite query vector (NaN / Infinity) must surface as a clean
/// `BadRequest`, never a 500. serde_json can't carry NaN, so the query is
/// constructed in Rust — the only path that puts a non-finite `f32` into
/// `vs.vector`. The check runs before the vector is bound, so pgvector never
/// sees the value.
#[tokio::test]
async fn vector_search_rejects_non_finite_query_vector() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let q = Query {
            lookups: Vec::new(),
            table: "docs".to_string(),
            vector_search: Some(VectorSearchQuery {
                index: "by_embedding".to_string(),
                vector: vec![1.0, bad, 0.0],
                limit: 1,
                filter: None,
            }),
            ..empty_query()
        };
        let err = execute_query(
            &state.pool,
            &db,
            &schema,
            &q,
            &PrincipalCtx::bypass(),
            false,
        )
        .await
        .expect_err("non-finite query vector should be rejected");
        assert_eq!(
            err.code,
            ErrorCode::BadRequest,
            "non-finite vector should be BadRequest, got {:?}: {}",
            err.code,
            err.message
        );
        assert!(
            err.message.contains("finite"),
            "message calls out finiteness: {}",
            err.message
        );
    }
}

/// Minimal `Query` with only `table` set; used as a base for Rust-constructed
/// vector queries so the test only spells out the vector terminal.
fn empty_query() -> Query {
    Query {
        lookups: Vec::new(),
        table: String::new(),
        get: None,
        index: None,
        eq: Vec::new(),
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

/// Naming an unknown or non-vector index is a clear BadRequest, never a 500.
#[tokio::test]
async fn vector_search_rejects_unknown_index() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "nope", "vector": [1.0, 0.0, 0.0], "limit": 1}
    }))
    .expect("parse vectorSearch query");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("unknown index should be rejected");
    assert!(
        err.message.contains("vector index 'nope' not found"),
        "message names the missing index: {}",
        err.message
    );
}

/// `limit` outside `1..=256` is a BadRequest — pin the constant so a future
/// bump is a conscious decision, not silent drift.
#[tokio::test]
async fn vector_search_rejects_out_of_range_limit() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0, 0.0], "limit": 0}
    }))
    .expect("parse vectorSearch query");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("limit < 1 should be rejected");
    assert!(
        err.message.contains("vectorSearch limit"),
        "message names the limit cap: {}",
        err.message
    );
    let q_hi = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0, 0.0], "limit": 257}
    }))
    .expect("parse vectorSearch query");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q_hi,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("limit > 256 should be rejected");
    assert!(
        err.message.contains("vectorSearch limit"),
        "message names the limit cap: {}",
        err.message
    );
}

/// `filter` (a `FilterExpr`) restricts to rows matching the predicate. Two
/// identical embeddings under different `userId`s, filtered to one, must return
/// exactly that one.
#[tokio::test]
async fn vector_search_applies_eq_filter() {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    push_schema(&state.pool, &db, vector_schema(3, true))
        .await
        .expect("push vector schema with filterField");
    let schema = vector_schema(3, true);
    for (user_id, emb) in [("a", [1.0, 0.0, 0.0]), ("b", [1.0, 0.0, 0.0])] {
        let mut doc = vec_doc(emb.to_vec());
        doc.insert("userId".to_string(), serde_json::json!(user_id));
        execute_txn(
            &state.pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".into(),
                    doc,
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert vector doc with userId");
    }
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {
            "index": "by_embedding",
            "vector": [1.0, 0.0, 0.0],
            "limit": 10,
            "filter": {"op": "eq", "field": "userId", "value": "a"}
        }
    }))
    .expect("parse vectorSearch query");
    let res = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect("execute vectorSearch with filter");
    let docs = match res {
        QueryResult::Docs(d) => d,
        _ => panic!("expected Docs"),
    };
    assert_eq!(docs.len(), 1, "filter restricts to userId=a");
    assert_eq!(docs[0]["userId"], "a");
}

/// `vectorSearch` cannot be combined with any other terminal — the `take`
/// combination is the subtle one (vectorSearch carries its own limit), so pin
/// it explicitly.
#[tokio::test]
async fn vector_search_rejects_combination_with_take() {
    let state = test_state().await;
    let db = vec_db(&state).await;
    let schema = vector_schema(3, false);
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0, 0.0], "limit": 1},
        "take": 5
    }))
    .expect("parse vectorSearch query");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("vectorSearch + take should be rejected");
    assert!(
        err.message.contains("cannot be combined"),
        "message calls out the combination: {}",
        err.message
    );
}

/// Wire shape: `vectorSearch` (camelCase), `vector` as JSON array, optional
/// `filter` map. Round-trips through serde and the snake_case form never
/// appears on the wire.
#[test]
fn vector_search_wire_round_trips() {
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [0.1, 0.2], "limit": 5, "filter": {"op": "eq", "field": "userId", "value": "u1"}}
    }))
    .expect("parse vectorSearch query");
    let back = serde_json::to_value(&q).expect("serialize query");
    assert_eq!(back["vectorSearch"]["index"], "by_embedding");
    assert_eq!(back["vectorSearch"]["limit"], 5);
    assert_eq!(back["vectorSearch"]["filter"]["op"], "eq");
    assert_eq!(back["vectorSearch"]["filter"]["field"], "userId");
    // camelCase on the wire; the snake_case Rust field never appears.
    assert!(back.get("vector_search").is_none());
    // Empty filter is skipped on serialize (default + skip_serializing_if).
    let q_no_filter = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [0.1, 0.2], "limit": 5}
    }))
    .expect("parse vectorSearch query without filter");
    let back_nf = serde_json::to_value(&q_no_filter).expect("serialize query");
    assert!(
        back_nf["vectorSearch"].get("filter").is_none(),
        "empty filter should be omitted on the wire"
    );
}

// ===================== hybridSearch (RRF fusion) =====================

/// A schema with BOTH a full-text search index (`search_body` over title+body)
/// and a vector index (`by_embedding` over the 3-dim embedding field). Required
/// for the `hybridSearch` terminal — it fuses ts_rank and cosine distance.
fn hybrid_schema_json() -> serde_json::Value {
    serde_json::json!({"tables":{"docs":{
        "fields":{
            "title":{"type":"string"},
            "body":{"type":"string"},
            "embedding":{"type":"vector","dimensions":3}
        },
        "indexes":[
            {"name":"search_body","fields":["title","body"],"search":true},
            {"name":"by_embedding","fields":["embedding"],"vector":{"dimensions":3}}
        ]
    }}})
}

fn hybrid_schema() -> SchemaDef {
    serde_json::from_value(hybrid_schema_json()).expect("parse hybrid schema")
}

async fn hybrid_db(
    state: &std::sync::Arc<rtdb_server::AppState>,
) -> (crate::common::TestDb, SchemaDef) {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let schema = hybrid_schema();
    push_schema(&state.pool, &name, schema.clone())
        .await
        .expect("push hybrid schema");
    (crate::common::wrap_test_db(name), schema)
}

fn hybrid_doc(
    title: &str,
    body: &str,
    emb: Vec<f64>,
) -> serde_json::Map<String, serde_json::Value> {
    serde_json::json!({ "title": title, "body": body, "embedding": emb })
        .as_object()
        .expect("hybrid doc object")
        .clone()
}

/// Seed three docs: one that matches both the text query AND is vector-near
/// (`[1,0,0]`-ish), one that matches only the text query, and one that is only
/// vector-near (no text match). Under RRF the doc matching BOTH axes must rank
/// above the two single-axis matches.
#[tokio::test]
async fn hybrid_search_fuses_text_and_vector_via_rrf() {
    let state = test_state().await;
    let (db, schema) = hybrid_db(&state).await;
    let pool = &state.pool;
    // Matches text "database" and is vector-close to [1,0,0].
    execute_txn(
        pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "docs".into(),
                doc: hybrid_doc("database intro", "database database", vec![1.0, 0.0, 0.0]),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert both");
    // Matches text only (vector-far from [1,0,0]).
    execute_txn(
        pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "docs".into(),
                doc: hybrid_doc("database notes", "database", vec![0.0, 0.0, 0.0]),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert text-only");
    // Vector-near only (no text match for "database").
    execute_txn(
        pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "docs".into(),
                doc: hybrid_doc("cooking", "recipes", vec![0.9, 0.4, 0.0]),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert vector-only");

    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {
            "query": "database",
            "vector": [1.0, 0.0, 0.0],
            "limit": 3
        }
    }))
    .expect("parse hybridSearch query");
    let res = execute_query(pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect("execute hybridSearch");
    let docs = match res {
        QueryResult::Docs(d) => d,
        other => panic!("expected Docs, got {other:?}"),
    };
    assert_eq!(docs.len(), 3, "all three candidates surface (union)");
    // The doc matching BOTH text and vector ranks first under RRF.
    assert_eq!(
        docs[0]["title"].as_str(),
        Some("database intro"),
        "both-axis match ranks first: {:?}",
        docs.iter().map(|d| d["title"].as_str()).collect::<Vec<_>>()
    );
}

/// A named search index is honored; an unknown name surfaces as BadRequest.
#[tokio::test]
async fn hybrid_search_auto_selects_and_names_indexes() {
    let state = test_state().await;
    let (db, schema) = hybrid_db(&state).await;
    let pool = &state.pool;
    execute_txn(
        pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "docs".into(),
                doc: hybrid_doc("database", "body", vec![1.0, 0.0, 0.0]),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert");
    // Auto-select both indexes (no names).
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0, 0.0], "limit": 5}
    }))
    .expect("parse auto hybridSearch");
    let res = execute_query(pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect("auto-select hybridSearch");
    assert!(matches!(res, QueryResult::Docs(_)));
    // Explicit names resolve the same indexes.
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {
            "query": "database",
            "vector": [1.0, 0.0, 0.0],
            "limit": 5,
            "searchIndex": "search_body",
            "vectorIndex": "by_embedding"
        }
    }))
    .expect("parse named hybridSearch");
    let res = execute_query(pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect("named hybridSearch");
    assert!(matches!(res, QueryResult::Docs(_)));

    // Unknown search index → BadRequest.
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {
            "query": "database", "vector": [1.0, 0.0, 0.0], "limit": 5,
            "searchIndex": "nope"
        }
    }))
    .expect("parse bad-search-index hybridSearch");
    let err = execute_query(pool, &db, &schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .expect_err("unknown search index rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
}

/// A table with only a vector index (no search index) → BadRequest.
#[tokio::test]
async fn hybrid_search_requires_a_search_index() {
    let state = test_state().await;
    let db = vec_db(&state).await; // vector-only schema
    let schema = vector_schema(3, false);
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0, 0.0], "limit": 5}
    }))
    .expect("parse hybridSearch");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("missing search index rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message.contains("search index"),
        "message names the missing search index: {}",
        err.message
    );
}

/// A table with only a search index (no vector index) → BadRequest.
#[tokio::test]
async fn hybrid_search_requires_a_vector_index() {
    let state = test_state().await;
    // Reuse the search_test schema shape (btree + search index, no vector).
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables":{"notes":{
        "fields":{"title":{"type":"string"},"body":{"type":"string"}},
        "indexes":[
            {"name":"by_title","fields":["title"]},
            {"name":"search_body","fields":["title","body"],"search":true}
        ]
    }}}))
    .expect("parse search-only schema");
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let name = crate::common::wrap_test_db(name);
    push_schema(&state.pool, &name, schema.clone())
        .await
        .expect("push schema");
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "notes",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0, 0.0], "limit": 5}
    }))
    .expect("parse hybridSearch");
    let err = execute_query(
        &state.pool,
        &name,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("missing vector index rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message.contains("vector index"),
        "message names the missing vector index: {}",
        err.message
    );
}

/// `hybridSearch` + `search` → BadRequest (hybrid IS the combination).
#[tokio::test]
async fn hybrid_search_is_mutually_exclusive_with_search() {
    let state = test_state().await;
    let (db, schema) = hybrid_db(&state).await;
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0, 0.0], "limit": 5},
        "search": {"index": "search_body", "query": "database"}
    }))
    .expect("parse hybrid+search query");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("hybrid+search rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
}

/// `hybridSearch` rejects a query vector whose length differs from the index
/// dimensions (mirrors `vectorSearch` length-mismatch guard).
#[tokio::test]
async fn hybrid_search_rejects_length_mismatch() {
    let state = test_state().await;
    let (db, schema) = hybrid_db(&state).await;
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0], "limit": 5}
    }))
    .expect("parse mismatched hybridSearch");
    let err = execute_query(
        &state.pool,
        &db,
        &schema,
        &q,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect_err("length mismatch rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
}

/// `hybridSearch` parses camelCase on the wire and round-trips; snake_case
/// Rust field never appears and optional fields are omitted when absent.
#[test]
fn hybrid_search_wire_round_trips() {
    let q = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "hello", "vector": [0.1, 0.2, 0.3], "limit": 10}
    }))
    .expect("parse hybridSearch query");
    let back = serde_json::to_value(&q).expect("serialize query");
    assert_eq!(back["hybridSearch"]["query"], "hello");
    assert_eq!(back["hybridSearch"]["limit"], 10);
    // Optional fields (searchIndex/vectorIndex/k) omitted when absent.
    assert!(
        back["hybridSearch"].get("searchIndex").is_none(),
        "searchIndex omitted when absent"
    );
    assert!(
        back["hybridSearch"].get("vectorIndex").is_none(),
        "vectorIndex omitted when absent"
    );
    assert!(
        back["hybridSearch"].get("k").is_none(),
        "k omitted when absent (defaults to 60 server-side)"
    );
    // snake_case Rust field never appears on the wire.
    assert!(back.get("hybrid_search").is_none());
    // An explicit k/searchIndex/vectorIndex round-trips.
    let q_full = serde_json::from_value::<Query>(serde_json::json!({
        "table": "docs",
        "hybridSearch": {
            "query": "hello", "vector": [0.1, 0.2, 0.3], "limit": 10,
            "searchIndex": "search_body", "vectorIndex": "by_embedding", "k": 42
        }
    }))
    .expect("parse full hybridSearch");
    let back_full = serde_json::to_value(&q_full).expect("serialize");
    assert_eq!(back_full["hybridSearch"]["k"], 42);
    assert_eq!(back_full["hybridSearch"]["searchIndex"], "search_body");
    assert_eq!(back_full["hybridSearch"]["vectorIndex"], "by_embedding");
}

/// ENH-007: pushing a vector schema compiles the HNSW index with the declared
/// metric's opclass — `vector_cosine_ops` / `vector_l2_ops` / `vector_ip_ops`.
#[tokio::test]
async fn push_schema_compiles_declared_metric_opclass() {
    let state = test_state().await;
    for (metric, opclass) in [
        (DistanceMetric::Cosine, "vector_cosine_ops"),
        (DistanceMetric::L2, "vector_l2_ops"),
        (DistanceMetric::Ip, "vector_ip_ops"),
    ] {
        let raw = format!("t{}", uuid::Uuid::now_v7().simple());
        rtdb_server::db::create_database(&state.pool, &raw)
            .await
            .expect("create database");
        let db = crate::common::wrap_test_db(raw);
        push_schema(
            &state.pool,
            &db,
            vector_schema_with_metric(3, false, metric),
        )
        .await
        .expect("push vector schema");
        let idx: (String,) = sqlx::query_as(
            "SELECT indexdef FROM pg_indexes \
             WHERE schemaname = $1 AND tablename = $2 AND indexname = 'i_docs_by_embedding'",
        )
        .bind(format!("db_{db}"))
        .bind("t_docs")
        .fetch_one(&state.pool)
        .await
        .expect("index row");
        assert!(
            idx.0.contains(opclass),
            "metric {:?} should compile opclass {opclass}, got: {}",
            metric,
            idx.0
        );
    }
}

/// ENH-007: vectorSearch ranks by the index's declared distance metric, not
/// always cosine. With query `[1,0]` and rows `[1,1]` + `[3,0]`, the metrics
/// disagree on the nearest neighbor: cosine picks `[3,0]` (same direction,
/// distance 0); L2 picks `[1,1]` (Euclidean 1 < 2); inner product picks `[3,0]`
/// (largest dot product). Each metric's index must surface its matching row.
#[tokio::test]
async fn vector_search_honors_declared_metric() {
    let state = test_state().await;
    for (metric, nearest) in [
        (DistanceMetric::Cosine, vec![3.0, 0.0]),
        (DistanceMetric::L2, vec![1.0, 1.0]),
        (DistanceMetric::Ip, vec![3.0, 0.0]),
    ] {
        let db = vec_db_with_metric(&state, 2, metric).await;
        let schema = vector_schema_with_metric(2, false, metric);
        for emb in [[1.0, 1.0], [3.0, 0.0]] {
            execute_txn(
                &state.pool,
                &db,
                &schema,
                &Transaction {
                    steps: vec![Step::Insert {
                        table: "docs".into(),
                        doc: vec_doc(emb.to_vec()),
                    }],
                },
                &PrincipalCtx::bypass(),
                None,
            )
            .await
            .expect("insert vector doc");
        }
        let q = serde_json::from_value::<Query>(serde_json::json!({
            "table": "docs",
            "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0], "limit": 1}
        }))
        .expect("parse vectorSearch query");
        let res = execute_query(
            &state.pool,
            &db,
            &schema,
            &q,
            &PrincipalCtx::bypass(),
            false,
        )
        .await
        .expect("execute vectorSearch");
        let docs = match res {
            QueryResult::Docs(d) => d,
            _ => panic!("expected Docs"),
        };
        assert_eq!(docs.len(), 1, "limit honored for {:?}", metric);
        assert_eq!(
            docs[0]["embedding"],
            serde_json::json!(nearest),
            "metric {:?} should rank {nearest:?} first",
            metric
        );
    }
}

// ==== ENH-030: `paginate` composed with vectorSearch / hybridSearch =========

/// Drains every page of a paginated ranked query, following `nextCursor` until
/// it is absent, and returns the `name` of each doc per page plus the
/// concatenation. Panics past `max_pages` — a non-terminating cursor is a bug.
async fn drain_ranked_pages(
    state: &std::sync::Arc<rtdb_server::AppState>,
    db: &str,
    schema: &SchemaDef,
    mut q: Query,
    ctx: &PrincipalCtx,
    max_pages: usize,
) -> (Vec<String>, Vec<Vec<String>>) {
    let mut all: Vec<String> = Vec::new();
    let mut pages: Vec<Vec<String>> = Vec::new();
    for _ in 0..max_pages {
        let res = execute_query(&state.pool, db, schema, &q, ctx, false)
            .await
            .expect("paginated ranked page");
        let page = match res {
            QueryResult::Paginated(p) => p,
            other => panic!("expected Paginated variant, got {other:?}"),
        };
        let names: Vec<String> = page
            .docs
            .iter()
            .map(|d| d["name"].as_str().expect("name string").to_string())
            .collect();
        all.extend(names.clone());
        pages.push(names);
        match page.next_cursor {
            Some(cursor) => {
                q.paginate.as_mut().expect("paginate block").cursor = Some(cursor);
            }
            None => return (all, pages),
        }
    }
    panic!("cursor did not terminate within {max_pages} pages");
}

fn names_of(res: &QueryResult) -> Vec<String> {
    match res {
        QueryResult::Docs(docs) => docs
            .iter()
            .map(|d| d["name"].as_str().expect("name string").to_string())
            .collect(),
        other => panic!("expected Docs variant, got {other:?}"),
    }
}

/// An owner-gated table with a filterable tag: the `vectorSearch` compile path
/// then binds a client filter AND a per-row owner uid before the query vector,
/// so the cursor placeholders land after a non-trivial bind prefix. A paged
/// scan that binds those positions wrong returns the wrong rows (or a type
/// error), never a compile error — which is exactly what this pins.
fn owned_vector_schema_json() -> serde_json::Value {
    serde_json::json!({"tables":{"docs":{
        "fields":{
            "name":{"type":"string"},
            "tag":{"type":"string"},
            "userId":{"type":"string"},
            "embedding":{"type":"vector","dimensions":3}
        },
        "indexes":[
            {"name":"by_embedding","fields":["embedding"],
             "vector":{"dimensions":3,"filterFields":["tag"]}}
        ],
        "ownerField":"userId"
    }}})
}

/// Paging a `vectorSearch` reconstructs the unpaginated distance ranking
/// exactly, with the cursor placeholders numbered after the terminal's filter
/// and owner binds.
#[tokio::test]
async fn vector_search_paginate_pages_reconstruct_the_unpaginated_ranking() {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    let schema: SchemaDef =
        serde_json::from_value(owned_vector_schema_json()).expect("parse owned vector schema");
    push_schema(&state.pool, &db, schema.clone())
        .await
        .expect("push owned vector schema");

    // Five `keep` docs owned by u1 at strictly increasing cosine distance from
    // [1,0,0], plus two docs that must never surface: a different owner and a
    // different tag.
    let seeds: Vec<(&str, &str, &str, Vec<f64>)> = vec![
        ("n0", "keep", "u1", vec![1.0, 0.0, 0.0]),
        ("n1", "keep", "u1", vec![1.0, 0.1, 0.0]),
        ("n2", "keep", "u1", vec![1.0, 0.3, 0.0]),
        ("n3", "keep", "u1", vec![1.0, 0.6, 0.0]),
        ("n4", "keep", "u1", vec![1.0, 1.0, 0.0]),
        ("other-owner", "keep", "u2", vec![1.0, 0.01, 0.0]),
        ("other-tag", "skip", "u1", vec![1.0, 0.02, 0.0]),
    ];
    for (name, tag, user, emb) in seeds {
        execute_txn(
            &state.pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".to_string(),
                    doc: serde_json::json!({
                        "name": name, "tag": tag, "userId": user, "embedding": emb
                    })
                    .as_object()
                    .expect("doc object")
                    .clone(),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert doc");
    }

    let ctx = PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some("u1".to_string()),
        email: None,
        token_id: None,
        tables: None,
        host_capability: None,
        enqueuer: None,
        admin: false,
        session_hash: None,
    };
    let base = serde_json::json!({
        "table": "docs",
        "vectorSearch": {
            "index": "by_embedding",
            "vector": [1.0, 0.0, 0.0],
            "limit": 5,
            "filter": {"op": "eq", "field": "tag", "value": "keep"}
        }
    });
    let unpaginated: Query = serde_json::from_value(base.clone()).expect("vectorSearch query");
    let expected = names_of(
        &execute_query(&state.pool, &db, &schema, &unpaginated, &ctx, false)
            .await
            .expect("unpaginated vectorSearch"),
    );
    assert_eq!(
        expected,
        vec!["n0", "n1", "n2", "n3", "n4"],
        "nearest-first over the owner's `keep` docs only"
    );

    let mut paged = base;
    paged["paginate"] = serde_json::json!({"numItems": 2});
    let q: Query = serde_json::from_value(paged).expect("paginated vectorSearch query");
    let (drained, pages) = drain_ranked_pages(&state, &db, &schema, q, &ctx, 10).await;
    assert_eq!(
        pages,
        vec![
            vec!["n0".to_string(), "n1".to_string()],
            vec!["n2".to_string(), "n3".to_string()],
            vec!["n4".to_string()],
        ],
        "pages are non-overlapping and nearest-first"
    );
    assert_eq!(
        drained, expected,
        "concatenated pages reconstruct the unpaginated distance ranking"
    );
}

/// `limit` still bounds the ranked candidate pool when `paginate` is set —
/// `numItems` only decides how that pool is sliced into pages.
#[tokio::test]
async fn vector_search_paginate_limit_bounds_the_candidate_pool() {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    let schema: SchemaDef =
        serde_json::from_value(owned_vector_schema_json()).expect("parse owned vector schema");
    push_schema(&state.pool, &db, schema.clone())
        .await
        .expect("push owned vector schema");
    for (name, emb) in [
        ("n0", vec![1.0, 0.0, 0.0]),
        ("n1", vec![1.0, 0.1, 0.0]),
        ("n2", vec![1.0, 0.3, 0.0]),
        ("n3", vec![1.0, 0.6, 0.0]),
    ] {
        execute_txn(
            &state.pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".to_string(),
                    doc: serde_json::json!({
                        "name": name, "tag": "keep", "userId": "u1", "embedding": emb
                    })
                    .as_object()
                    .expect("doc object")
                    .clone(),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert doc");
    }

    let q: Query = serde_json::from_value(serde_json::json!({
        "table": "docs",
        "vectorSearch": {"index": "by_embedding", "vector": [1.0, 0.0, 0.0], "limit": 3},
        "paginate": {"numItems": 2}
    }))
    .expect("paginated vectorSearch query");
    let (drained, pages) =
        drain_ranked_pages(&state, &db, &schema, q, &PrincipalCtx::bypass(), 10).await;
    assert_eq!(
        drained,
        vec!["n0".to_string(), "n1".to_string(), "n2".to_string()],
        "the pool stops at `limit`, so n3 is never paged"
    );
    assert_eq!(pages.len(), 2, "3 candidates in pages of 2");
}

/// Paging a `hybridSearch` reconstructs the unpaginated RRF ranking exactly.
#[tokio::test]
async fn hybrid_search_paginate_pages_reconstruct_the_unpaginated_ranking() {
    let state = test_state().await;
    let (db, schema) = hybrid_db(&state).await;
    for (title, body, emb) in [
        ("h0", "database database database", vec![1.0, 0.0, 0.0]),
        ("h1", "database database", vec![0.9, 0.1, 0.0]),
        ("h2", "database", vec![0.5, 0.5, 0.0]),
        ("h3", "unrelated", vec![0.2, 0.9, 0.0]),
        ("h4", "unrelated", vec![0.0, 1.0, 0.0]),
    ] {
        execute_txn(
            &state.pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".to_string(),
                    doc: hybrid_doc(title, body, emb),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert hybrid doc");
    }

    let base = serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0, 0.0], "limit": 5}
    });
    let unpaginated: Query = serde_json::from_value(base.clone()).expect("hybridSearch query");
    let expected = match execute_query(
        &state.pool,
        &db,
        &schema,
        &unpaginated,
        &PrincipalCtx::bypass(),
        false,
    )
    .await
    .expect("unpaginated hybridSearch")
    {
        QueryResult::Docs(docs) => docs
            .iter()
            .map(|d| d["title"].as_str().expect("title").to_string())
            .collect::<Vec<_>>(),
        other => panic!("expected Docs variant, got {other:?}"),
    };
    assert_eq!(expected.len(), 5, "all five docs are RRF candidates");

    let mut paged = base;
    paged["paginate"] = serde_json::json!({"numItems": 2});
    let mut q: Query = serde_json::from_value(paged).expect("paginated hybridSearch query");
    let mut drained: Vec<String> = Vec::new();
    let mut page_count = 0usize;
    loop {
        page_count += 1;
        assert!(page_count <= 10, "cursor did not terminate");
        let page = match execute_query(
            &state.pool,
            &db,
            &schema,
            &q,
            &PrincipalCtx::bypass(),
            false,
        )
        .await
        .expect("paginated hybridSearch page")
        {
            QueryResult::Paginated(p) => p,
            other => panic!("expected Paginated variant, got {other:?}"),
        };
        drained.extend(
            page.docs
                .iter()
                .map(|d| d["title"].as_str().expect("title").to_string()),
        );
        match page.next_cursor {
            Some(cursor) => q.paginate.as_mut().expect("paginate").cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(
        drained, expected,
        "concatenated pages reconstruct the unpaginated RRF ranking"
    );
    assert_eq!(page_count, 3, "5 docs in pages of 2");
}

/// `hybridSearch` has the longest bind prefix of the three ranked terminals —
/// text query, then the per-row auth binds, then the query vector, the RRF
/// constant, and the candidate-pool limit, with the cursor's keyset values
/// numbered after ALL of that. An owner-gated table makes that prefix
/// non-empty, so an off-by-one in the placeholder arithmetic shows up as wrong
/// rows or a bind type error rather than compiling silently.
#[tokio::test]
async fn hybrid_search_paginate_binds_after_the_owner_predicate() {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({"tables":{"docs":{
        "fields":{
            "title":{"type":"string"},
            "body":{"type":"string"},
            "userId":{"type":"string"},
            "embedding":{"type":"vector","dimensions":3}
        },
        "indexes":[
            {"name":"search_body","fields":["title","body"],"search":true},
            {"name":"by_embedding","fields":["embedding"],"vector":{"dimensions":3}}
        ],
        "ownerField":"userId"
    }}}))
    .expect("parse owner-gated hybrid schema");
    push_schema(&state.pool, &db, schema.clone())
        .await
        .expect("push owner-gated hybrid schema");

    for (title, body, user, emb) in [
        (
            "h0",
            "database database database",
            "u1",
            vec![1.0, 0.0, 0.0],
        ),
        ("h1", "database database", "u1", vec![0.9, 0.1, 0.0]),
        ("h2", "database", "u1", vec![0.5, 0.5, 0.0]),
        (
            "intruder",
            "database database database",
            "u2",
            vec![1.0, 0.0, 0.0],
        ),
    ] {
        execute_txn(
            &state.pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".to_string(),
                    doc: serde_json::json!({
                        "title": title, "body": body, "userId": user, "embedding": emb
                    })
                    .as_object()
                    .expect("doc object")
                    .clone(),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert hybrid doc");
    }

    let ctx = PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some("u1".to_string()),
        email: None,
        token_id: None,
        tables: None,
        host_capability: None,
        enqueuer: None,
        admin: false,
        session_hash: None,
    };
    let base = serde_json::json!({
        "table": "docs",
        "hybridSearch": {"query": "database", "vector": [1.0, 0.0, 0.0], "limit": 10}
    });
    let unpaginated: Query = serde_json::from_value(base.clone()).expect("hybridSearch query");
    let expected = match execute_query(&state.pool, &db, &schema, &unpaginated, &ctx, false)
        .await
        .expect("unpaginated owner-gated hybridSearch")
    {
        QueryResult::Docs(docs) => docs
            .iter()
            .map(|d| d["title"].as_str().expect("title").to_string())
            .collect::<Vec<_>>(),
        other => panic!("expected Docs variant, got {other:?}"),
    };
    assert_eq!(expected.len(), 3, "only u1's docs are candidates");
    assert!(
        !expected.contains(&"intruder".to_string()),
        "the owner predicate excludes u2's doc"
    );

    let mut paged = base;
    paged["paginate"] = serde_json::json!({"numItems": 1});
    let mut q: Query = serde_json::from_value(paged).expect("paginated hybridSearch query");
    let mut drained: Vec<String> = Vec::new();
    for _ in 0..10 {
        let page = match execute_query(&state.pool, &db, &schema, &q, &ctx, false)
            .await
            .expect("paginated owner-gated hybridSearch page")
        {
            QueryResult::Paginated(p) => p,
            other => panic!("expected Paginated variant, got {other:?}"),
        };
        drained.extend(
            page.docs
                .iter()
                .map(|d| d["title"].as_str().expect("title").to_string()),
        );
        match page.next_cursor {
            Some(cursor) => q.paginate.as_mut().expect("paginate").cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(
        drained, expected,
        "pages bind after the owner predicate and reconstruct the owner-scoped ranking"
    );
}

async fn vector_db(schema: &SchemaDef) -> (sqlx::PgPool, crate::common::TestDb) {
    let state = test_state().await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db)
        .await
        .expect("create database");
    let db = crate::common::wrap_test_db(db);
    push_schema(&state.pool, &db, schema.clone())
        .await
        .expect("push schema");
    (state.pool.clone(), db)
}

fn ids_of(docs: &[serde_json::Value]) -> Vec<String> {
    docs.iter()
        .map(|d| d["_id"].as_str().expect("_id").to_string())
        .collect()
}

async fn vector_query(
    pool: &sqlx::PgPool,
    db: &str,
    schema: &SchemaDef,
    q: serde_json::Value,
) -> QueryResult {
    let q: Query = serde_json::from_value(q).expect("query");
    execute_query(pool, db, schema, &q, &PrincipalCtx::bypass(), false)
        .await
        .unwrap_or_else(|e| panic!("vectorSearch failed: {:?} {}", e.code, e.message))
}

// r1-sql-schema-12
#[tokio::test]
async fn vector_search_returns_limit_rows_from_a_large_and_a_filtered_table() {
    let schema = vector_schema(8, true);
    let (pool, db) = vector_db(&schema).await;
    let mut seed = 12345u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        ((seed >> 33) as f64 / (1u64 << 31) as f64) - 0.5
    };
    for chunk in 0..3 {
        let steps = (0..1000)
            .map(|i| {
                let user = if (chunk * 1000 + i) % 100 == 0 {
                    "rare"
                } else {
                    "common"
                };
                let e: Vec<f64> = (0..8).map(|_| next()).collect();
                Step::Insert {
                    table: "docs".into(),
                    doc: serde_json::json!({"userId":user,"embedding":e})
                        .as_object()
                        .expect("object")
                        .clone(),
                }
            })
            .collect();
        execute_txn(
            &pool,
            &db,
            &schema,
            &Transaction { steps },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("seed");
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ANALYZE \"db_{}\".\"t_docs\"",
        &*db
    )))
    .execute(&pool)
    .await
    .expect("analyze");
    let probe = serde_json::json!([1, 0, 0, 0, 0, 0, 0, 1]);
    for limit in [100, 256] {
        let res = vector_query(
            &pool,
            &db,
            &schema,
            serde_json::json!({"table":"docs",
            "vectorSearch":{"index":"by_embedding","vector":probe,"limit":limit}}),
        )
        .await;
        let QueryResult::Docs(docs) = res else {
            panic!("docs")
        };
        assert_eq!(docs.len(), limit, "unfiltered");
        let res = vector_query(
            &pool,
            &db,
            &schema,
            serde_json::json!({"table":"docs",
            "vectorSearch":{"index":"by_embedding","vector":probe,"limit":limit},
            "paginate":{"numItems":limit}}),
        )
        .await;
        let QueryResult::Paginated(page) = res else {
            panic!("page")
        };
        assert_eq!(page.docs.len(), limit, "paginated");
    }
    let res = vector_query(
        &pool,
        &db,
        &schema,
        serde_json::json!({"table":"docs",
        "vectorSearch":{"index":"by_embedding","vector":probe,"limit":20,
                        "filter":{"op":"eq","field":"userId","value":"rare"}}}),
    )
    .await;
    let QueryResult::Docs(docs) = res else {
        panic!("docs")
    };
    assert_eq!(docs.len(), 20, "filter keeping 1 percent");
}

/// Walks every page one row at a time and compares it with the ranking. Equal
/// distances have no order in the unpaginated query, so the order is taken from
/// one page holding everything, which applies the pagination tie-breakers.
async fn walk_matches_ranking(metric: DistanceMetric, rows: &[[f64; 2]], probe: [f64; 2]) {
    let schema = vector_schema_with_metric(2, false, metric);
    let (pool, db) = vector_db(&schema).await;
    for e in rows {
        execute_txn(
            &pool,
            &db,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "docs".into(),
                    doc: serde_json::json!({"embedding":e})
                        .as_object()
                        .expect("object")
                        .clone(),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect("insert");
    }
    let base = serde_json::json!({"table":"docs",
        "vectorSearch":{"index":"by_embedding","vector":probe,"limit":50}});
    let QueryResult::Docs(all) = vector_query(&pool, &db, &schema, base.clone()).await else {
        panic!("docs")
    };
    assert!(all.len() >= 2, "need two pages");
    let mut whole = base.clone();
    whole["paginate"] = serde_json::json!({"numItems":50});
    let QueryResult::Paginated(ranking) = vector_query(&pool, &db, &schema, whole).await else {
        panic!("page")
    };
    let ranking = ids_of(&ranking.docs);
    let (mut unpaged, mut paged) = (ids_of(&all), ranking.clone());
    unpaged.sort();
    paged.sort();
    assert_eq!(paged, unpaged, "both forms serve the same rows");
    let mut walked = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..=all.len() {
        let mut q = base.clone();
        q["paginate"] = serde_json::json!({"numItems":1,"cursor":cursor});
        let QueryResult::Paginated(page) = vector_query(&pool, &db, &schema, q).await else {
            panic!("page")
        };
        walked.extend(ids_of(&page.docs));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(walked, ranking);
}

// r1-sql-schema-13
#[tokio::test]
async fn vector_pagination_resumes_over_nan_distances() {
    let rows = [[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]];
    walk_matches_ranking(DistanceMetric::Cosine, &rows, [0.0, 0.0]).await;
}

// r1-sql-schema-13
#[tokio::test]
async fn vector_pagination_resumes_over_infinite_distances() {
    let rows = [[3.0e38, 0.0], [3.0e38, 1.0], [-3.0e38, 0.0], [0.0, 0.0]];
    walk_matches_ranking(DistanceMetric::L2, &rows, [-3.0e38, 0.0]).await;
    walk_matches_ranking(DistanceMetric::Ip, &rows, [3.0e38, 0.0]).await;
}
