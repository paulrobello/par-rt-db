use crate::common::test_state;
use rtdb_server::ddl::push_schema;
use rtdb_server::error::ErrorCode;
use rtdb_server::query::FilterExpr;
use rtdb_server::schema::{FieldType, IndexDef, SchemaDef, TableDef};
use std::collections::BTreeMap;

/// One table `items` whose `priority` is a string-literal union indexed by
/// `by_priority` — mirrors the projects repo's `items.priority` field whose
/// widening (low|medium|high -> +critical) blocked its deploy.
fn priority_schema(variants: &[&str]) -> SchemaDef {
    let union = FieldType::Union {
        variants: variants
            .iter()
            .map(|v| FieldType::Literal {
                value: serde_json::Value::String((*v).to_string()),
            })
            .collect(),
    };
    let mut fields = BTreeMap::new();
    fields.insert("priority".to_string(), union);
    let indexes = vec![IndexDef {
        name: "by_priority".to_string(),
        fields: vec!["priority".to_string()],
        search: false,
        vector: None,
        unique: false,
        r#where: None,
        language: None,
        trgm: false,
    }];
    let mut tables = BTreeMap::new();
    tables.insert(
        "items".to_string(),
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

async fn fresh_empty_db(state: &std::sync::Arc<rtdb_server::AppState>) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create database");
    crate::common::wrap_test_db(name)
}

#[tokio::test]
async fn widening_a_literal_union_push_succeeds() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(
        &state.pool,
        &db,
        priority_schema(&["low", "medium", "high"]),
    )
    .await
    .expect("initial push");
    // Adding a variant is a safe widening: accepted additively, no migration,
    // and the indexed f_priority text column is unchanged.
    push_schema(
        &state.pool,
        &db,
        priority_schema(&["low", "medium", "high", "critical"]),
    )
    .await
    .expect("widened push");
}

#[tokio::test]
async fn narrowing_a_literal_union_push_is_rejected() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(
        &state.pool,
        &db,
        priority_schema(&["low", "medium", "high", "critical"]),
    )
    .await
    .expect("initial push");
    let err = push_schema(
        &state.pool,
        &db,
        priority_schema(&["low", "medium", "high"]),
    )
    .await
    .expect_err("narrowing must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message
            .contains("changed type of field 'items.priority'"),
        "{}",
        err.message
    );
}

/// A `users` table with an `email` index whose `unique` and `where` flags are
/// parameterized — exercises the destructive-change arms for the new partial /
/// unique index knobs.
fn email_index_schema(unique: bool, where_clause: Option<FilterExpr>) -> SchemaDef {
    let mut fields = BTreeMap::new();
    fields.insert("email".to_string(), FieldType::String);
    fields.insert("deleted".to_string(), FieldType::Boolean);
    let indexes = vec![IndexDef {
        name: "by_email".to_string(),
        fields: vec!["email".to_string()],
        search: false,
        vector: None,
        unique,
        r#where: where_clause,
        language: None,
        trgm: false,
    }];
    let mut tables = BTreeMap::new();
    tables.insert(
        "users".to_string(),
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
async fn flipping_unique_on_existing_index_is_destructive() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(&state.pool, &db, email_index_schema(false, None))
        .await
        .expect("initial non-unique push");
    let err = push_schema(&state.pool, &db, email_index_schema(true, None))
        .await
        .expect_err("flipping unique must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(err.message.contains("uniqueness"), "got: {}", err.message);
}

#[tokio::test]
async fn flipping_where_on_existing_index_is_destructive() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    let pred = FilterExpr::Eq {
        field: "deleted".to_string(),
        value: serde_json::Value::Bool(false),
    };
    push_schema(&state.pool, &db, email_index_schema(true, None))
        .await
        .expect("initial unique push with no predicate");
    let err = push_schema(&state.pool, &db, email_index_schema(true, Some(pred)))
        .await
        .expect_err("flipping where must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message.contains("partial predicate"),
        "got: {}",
        err.message
    );
}

// ---- nested optional-object widening: array<object> element shapes ----

use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{Step, Transaction};

/// One table `artifacts` whose `versions` field is `array<object>` with a
/// required `tag` string; `size` is present and optional only after the
/// widening — the par-artifacts consumer shape.
fn versions_schema(with_size: bool) -> SchemaDef {
    let mut element = BTreeMap::new();
    element.insert("tag".to_string(), FieldType::String);
    if with_size {
        element.insert(
            "size".to_string(),
            FieldType::Optional {
                inner: Box::new(FieldType::Number),
            },
        );
    }
    let mut fields = BTreeMap::new();
    fields.insert("name".to_string(), FieldType::String);
    fields.insert(
        "versions".to_string(),
        FieldType::Array {
            element: Box::new(FieldType::Object { fields: element }),
        },
    );
    let mut tables = BTreeMap::new();
    tables.insert(
        "artifacts".to_string(),
        TableDef {
            constraints: BTreeMap::new(),
            defaults: BTreeMap::new(),
            computed: BTreeMap::new(),
            fields,
            indexes: vec![],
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

async fn insert_artifact(
    state: &std::sync::Arc<rtdb_server::AppState>,
    db: &str,
    schema: &SchemaDef,
    versions: serde_json::Value,
) -> String {
    let outcome = execute_txn(
        &state.pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "artifacts".to_string(),
                doc: [
                    ("name", serde_json::Value::String("demo".to_string())),
                    ("versions", versions),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
            }],
        },
        &rtdb_server::auth::PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert");
    outcome.results[0]["id"].as_str().expect("id").to_string()
}

async fn fetch_artifact(
    state: &std::sync::Arc<rtdb_server::AppState>,
    db: &str,
    id: &str,
) -> serde_json::Value {
    let (doc,): (serde_json::Value,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"doc\" FROM \"db_{db}\".\"t_artifacts\" WHERE \"id\" = $1"
    )))
    .bind(id)
    .fetch_one(&state.pool)
    .await
    .expect("fetch doc");
    doc
}

#[tokio::test]
async fn adding_optional_field_inside_array_object_elements_is_accepted() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;

    // v1: elements carry only `tag`.
    push_schema(&state.pool, &db, versions_schema(false))
        .await
        .expect("initial push");

    // A row written before the widening — its elements lack `size`.
    let old_id = insert_artifact(
        &state,
        &db,
        &versions_schema(false),
        serde_json::json!([{"tag": "v1"}]),
    )
    .await;

    // v2: elements gain an optional `size` — accepted as additive widening,
    // no destructive migrate required.
    push_schema(&state.pool, &db, versions_schema(true))
        .await
        .expect("widened push");

    // Old row still validates and reads back unchanged (optional-absent passes).
    let old_doc = fetch_artifact(&state, &db, &old_id).await;
    assert_eq!(old_doc["versions"], serde_json::json!([{"tag": "v1"}]));

    // New docs validate with and without the new field.
    let with_id = insert_artifact(
        &state,
        &db,
        &versions_schema(true),
        serde_json::json!([{"tag": "v2", "size": 1024}]),
    )
    .await;
    let without_id = insert_artifact(
        &state,
        &db,
        &versions_schema(true),
        serde_json::json!([{"tag": "v2"}]),
    )
    .await;
    assert_eq!(
        fetch_artifact(&state, &db, &with_id).await["versions"],
        serde_json::json!([{"tag": "v2", "size": 1024}])
    );
    assert_eq!(
        fetch_artifact(&state, &db, &without_id).await["versions"],
        serde_json::json!([{"tag": "v2"}])
    );
}

#[tokio::test]
async fn removing_element_object_field_is_rejected() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(&state.pool, &db, versions_schema(true))
        .await
        .expect("initial push");
    let err = push_schema(&state.pool, &db, versions_schema(false))
        .await
        .expect_err("removing an element field must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message
            .contains("changed type of field 'artifacts.versions'"),
        "{}",
        err.message
    );
}

#[tokio::test]
async fn retyping_element_object_field_is_rejected() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(&state.pool, &db, versions_schema(true))
        .await
        .expect("initial push");
    let mut swapped = versions_schema(true);
    swapped
        .tables
        .get_mut("artifacts")
        .expect("table")
        .fields
        .insert(
            "versions".to_string(),
            FieldType::Array {
                element: Box::new(FieldType::Object {
                    fields: BTreeMap::from([
                        ("tag".to_string(), FieldType::String),
                        (
                            "size".to_string(),
                            FieldType::Optional {
                                inner: Box::new(FieldType::String),
                            },
                        ),
                    ]),
                }),
            },
        );
    let err = push_schema(&state.pool, &db, swapped)
        .await
        .expect_err("retyping an element field must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message
            .contains("changed type of field 'artifacts.versions'"),
        "{}",
        err.message
    );
}

#[tokio::test]
async fn adding_required_field_inside_array_object_elements_is_rejected() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(&state.pool, &db, versions_schema(false))
        .await
        .expect("initial push");
    let mut widened = versions_schema(true);
    widened
        .tables
        .get_mut("artifacts")
        .expect("table")
        .fields
        .insert(
            "versions".to_string(),
            FieldType::Array {
                element: Box::new(FieldType::Object {
                    fields: BTreeMap::from([
                        ("tag".to_string(), FieldType::String),
                        ("size".to_string(), FieldType::Number),
                    ]),
                }),
            },
        );
    let err = push_schema(&state.pool, &db, widened)
        .await
        .expect_err("adding a REQUIRED element field must be rejected");
    assert_eq!(err.code, ErrorCode::BadRequest);
    assert!(
        err.message
            .contains("changed type of field 'artifacts.versions'"),
        "{}",
        err.message
    );
}

/// Descriptions (table + per-field) are pure metadata: a push carrying them
/// persists them verbatim, `db::load_schema` (the storage behind admin schema
/// read-back, `GET /admin/db/{db}/schema`) round-trips them intact, and a
/// later push that ADDS descriptions to a previously undescribed table is an
/// ordinary additive push (not destructive).
#[tokio::test]
async fn schema_descriptions_round_trip_through_storage() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    let described = {
        let mut s = priority_schema(&["low", "high"]);
        let table = s.tables.get_mut("items").expect("table");
        table.description = Some("Work items".into());
        table
            .field_descriptions
            .insert("priority".to_string(), "Urgency bucket".into());
        s
    };
    push_schema(&state.pool, &db, described)
        .await
        .expect("push");

    let loaded = rtdb_server::db::load_schema(&state.pool, &db)
        .await
        .expect("load")
        .expect("schema present");
    let table = loaded.tables.get("items").expect("table");
    assert_eq!(table.description.as_deref(), Some("Work items"));
    assert_eq!(
        table.field_descriptions.get("priority").map(String::as_str),
        Some("Urgency bucket")
    );

    // Editing descriptions on the already-pushed schema is additive.
    let mut edited = priority_schema(&["low", "high"]);
    let table = edited.tables.get_mut("items").expect("table");
    table.description = Some("Renamed description".into());
    table
        .field_descriptions
        .insert("priority".to_string(), "Reworded".into());
    push_schema(&state.pool, &db, edited)
        .await
        .expect("description-only edits are additive");
    let reloaded = rtdb_server::db::load_schema(&state.pool, &db)
        .await
        .expect("load")
        .expect("schema present");
    assert_eq!(
        reloaded
            .tables
            .get("items")
            .expect("table")
            .description
            .as_deref(),
        Some("Renamed description")
    );
}

// ===========================================================================
// Declaring a field again after a restore removed it, pkey name collisions,
// and columns no index uses.
// ===========================================================================

fn json_schema(value: serde_json::Value) -> SchemaDef {
    serde_json::from_value(value).expect("schema")
}

/// `t` with field `n` indexed, plus `extra` fields and `indexes`.
fn t_schema(x: Option<&str>, x_indexed: bool) -> SchemaDef {
    let mut fields = serde_json::json!({ "n": { "type": "number" } });
    if let Some(ty) = x {
        fields["x"] = serde_json::json!({ "type": "optional", "inner": { "type": ty } });
    }
    let mut indexes = vec![serde_json::json!({ "name": "by_n", "fields": ["n"] })];
    if x_indexed {
        indexes.push(serde_json::json!({ "name": "by_x", "fields": ["x"] }));
    }
    json_schema(serde_json::json!({ "tables": { "t": { "fields": fields, "indexes": indexes } } }))
}

/// A table whose one document holds `x = "abc"` although `x` is not declared,
/// the state a schema restore leaves behind.
async fn db_with_leftover_value(
    state: &std::sync::Arc<rtdb_server::AppState>,
) -> crate::common::TestDb {
    let db = fresh_empty_db(state).await;
    push_schema(&state.pool, &db, t_schema(None, false))
        .await
        .expect("push");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"db_{}\".t_t (id, doc, created_at, f_n) \
         VALUES ('leftover', '{{\"n\":1,\"x\":\"abc\"}}', 1, 1)",
        &*db
    )))
    .execute(&state.pool)
    .await
    .expect("seed leftover");
    db
}

#[tokio::test]
async fn push_redeclaring_a_field_over_an_unfit_leftover_value_is_refused() {
    let state = test_state().await;
    let db = db_with_leftover_value(&state).await;
    for indexed in [true, false] {
        let err = push_schema(&state.pool, &db, t_schema(Some("number"), indexed))
            .await
            .expect_err("a stored string cannot become a number field");
        assert_eq!(err.code, ErrorCode::BadRequest, "{}", err.message);
        assert!(
            err.message.contains("'t.x'")
                && err.message.contains("leftover")
                && err.message.contains("changeType"),
            "{}",
            err.message
        );
    }
    let stored = rtdb_server::db::load_schema(&state.pool, &db)
        .await
        .expect("load")
        .expect("schema");
    assert_eq!(
        stored,
        t_schema(None, false),
        "a refused push changes nothing"
    );

    push_schema(&state.pool, &db, t_schema(Some("string"), true))
        .await
        .expect("a fitting leftover value is accepted");
}

fn tables_schema(names: &[&str]) -> SchemaDef {
    let mut tables = serde_json::Map::new();
    for name in names {
        tables.insert(
            (*name).to_string(),
            serde_json::json!({ "fields": { "x": { "type": "string" } } }),
        );
    }
    json_schema(serde_json::json!({ "tables": tables }))
}

#[tokio::test]
async fn tables_x_and_x_pkey_coexist_in_either_push_order() {
    let state = test_state().await;
    for first in [vec!["a"], vec!["a_pkey"], vec!["a", "a_pkey"]] {
        let db = fresh_empty_db(&state).await;
        push_schema(&state.pool, &db, tables_schema(&first))
            .await
            .expect("first push");
        push_schema(&state.pool, &db, tables_schema(&["a", "a_pkey"]))
            .await
            .expect("both tables");
    }
}

async fn not_null(pool: &sqlx::PgPool, db: &str, column: &str) -> bool {
    let (nullable,): (String,) = sqlx::query_as(
        "SELECT is_nullable::text FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = 't_t' AND column_name = $2",
    )
    .bind(format!("db_{db}"))
    .bind(column)
    .fetch_one(pool)
    .await
    .expect("column");
    nullable == "NO"
}

/// A NOT NULL column no index uses refuses every insert; a no-op push repairs
/// it, and indexing the field again serves no stale value.
#[tokio::test]
async fn re_push_drops_not_null_on_a_column_no_index_uses() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    push_schema(&state.pool, &db, t_schema(Some("string"), false))
        .await
        .expect("push");
    for sql in [
        "ALTER TABLE \"db_DB\".t_t ADD COLUMN f_x text",
        "INSERT INTO \"db_DB\".t_t (id, doc, created_at, f_n, f_x) \
         VALUES ('a', '{\"n\":1}', 1, 1, 'stale')",
        "ALTER TABLE \"db_DB\".t_t ALTER COLUMN f_x SET NOT NULL",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql.replace("DB", &db)))
            .execute(&state.pool)
            .await
            .expect("orphan column");
    }
    push_schema(&state.pool, &db, t_schema(Some("string"), false))
        .await
        .expect("no-op push");
    assert!(!not_null(&state.pool, &db, "f_x").await);

    push_schema(&state.pool, &db, t_schema(Some("string"), true))
        .await
        .expect("index x");
    let (value,): (Option<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT f_x FROM \"db_{}\".t_t WHERE id = 'a'",
        &*db
    )))
    .fetch_one(&state.pool)
    .await
    .expect("row");
    assert_eq!(value, None, "the backfill covers rows that lack the field");
}

/// Restoring across a type change of an unindexed field that a partial unique
/// index reads rebuilds that index, so it keeps refusing duplicates.
async fn restore_keeps_partial_unique_index(from: &str, to: &str, cast: &str) {
    let schema = |ty: &str| {
        json_schema(serde_json::json!({ "tables": { "t": {
            "fields": { "k": { "type": "string" }, "st": { "type": ty } },
            "indexes": [{ "name": "p", "fields": ["k"], "unique": true,
                          "where": { "op": "gt", "field": "st", "value": "5" } }]
        }}}))
    };
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    let committers = &state.realtime.committers;
    let insert = |st: serde_json::Value| Transaction {
        steps: vec![Step::Insert {
            table: "t".to_string(),
            doc: serde_json::json!({ "k": "a", "st": st })
                .as_object()
                .expect("doc")
                .clone(),
        }],
    };
    let value = |ty: &str| match ty {
        "int64" => serde_json::json!("10"),
        // Not a number, so an index left typed for int64 cannot take it.
        _ => serde_json::json!("x"),
    };
    let bypass = rtdb_server::auth::PrincipalCtx::bypass;
    committers
        .push_schema(&db, schema(from))
        .await
        .expect("push v1");
    let request = serde_json::from_value(serde_json::json!({ "directives": [
        { "op": "dropIndex", "table": "t", "name": "p" },
        { "op": "changeType", "table": "t", "field": "st", "to": { "type": to }, "cast": cast }
    ]}))
    .expect("migrate request");
    committers.migrate(&db, request).await.expect("migrate");
    committers
        .push_schema(&db, schema(to))
        .await
        .expect("push v2");
    committers.restore_schema(&db, 1).await.expect("restore v1");

    committers
        .mutate(&db, None, insert(value(from)), bypass())
        .await
        .expect("first insert");
    let err = committers
        .mutate(&db, None, insert(value(from)), bypass())
        .await
        .expect_err("the restored unique index refuses a duplicate");
    assert_eq!(err.code, ErrorCode::Conflict, "{}", err.message);
}

#[tokio::test]
async fn restore_rebuilds_partial_index_from_string_to_int64() {
    restore_keeps_partial_unique_index("int64", "string", "toString").await;
}

#[tokio::test]
async fn restore_rebuilds_partial_index_from_int64_to_string() {
    restore_keeps_partial_unique_index("string", "int64", "toInt64").await;
}

/// The stored schema comes back from jsonb with `1e17` as an integer; pushing
/// the same schema again is still a no-op, and a real change is still refused.
#[tokio::test]
async fn re_push_of_a_schema_holding_a_large_float_is_a_no_op() {
    let schema = |n: f64| {
        json_schema(serde_json::json!({ "tables": { "t": {
            "fields": {
                "n": { "type": "number" },
                "l": { "type": "optional", "inner": { "type": "literal", "value": n } },
                "c": { "type": "optional", "inner": { "type": "number" } }
            },
            "indexes": [{ "name": "i", "fields": ["n"], "where":
                { "op": "lt", "field": "n", "value": n } }],
            "defaults": { "n": n },
            "authorize": { "op": "lt", "field": "n", "value": n },
            "computed": { "c": { "op": "literal", "value": n } }
        }}}))
    };
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    let committers = &state.realtime.committers;
    committers
        .push_schema(&db, schema(1e17))
        .await
        .expect("push");
    committers
        .push_schema(&db, schema(1e17))
        .await
        .expect("the same schema again");
    let history = rtdb_server::schema_history::list(&state.pool, &db, 10, 0)
        .await
        .expect("history");
    assert_eq!(history.len(), 1, "the second push applied nothing");
    let err = committers
        .push_schema(&db, schema(2e17))
        .await
        .expect_err("a changed literal is destructive");
    assert_eq!(err.code, ErrorCode::BadRequest, "{}", err.message);
}

async fn push_json(
    state: &std::sync::Arc<rtdb_server::AppState>,
    db: &str,
    schema: serde_json::Value,
) -> Result<SchemaDef, rtdb_server::error::RtDbError> {
    let schema: SchemaDef = serde_json::from_value(schema).expect("parse schema");
    push_schema(&state.pool, db, schema).await.map(|(s, _)| s)
}

fn partial_index_schema(field: serde_json::Value, pred: serde_json::Value) -> serde_json::Value {
    serde_json::json!({"tables":{"t":{
        "fields":{"k":{"type":"string"},"a":field},
        "indexes":[{"name":"by_k","fields":["k"],"unique":true,"where":pred}]}}})
}

// r3-sql-schema-02
#[tokio::test]
async fn a_partial_index_where_that_does_not_fit_its_field_is_refused() {
    let state = test_state().await;
    let gt = serde_json::json!({"op":"gt","field":"a","value":5});
    for field in [
        serde_json::json!({"type":"any"}),
        serde_json::json!({"type":"array","element":{"type":"string"}}),
        serde_json::json!({"type":"union","variants":[
            {"type":"literal","value":"p"},{"type":"literal","value":"q"}]}),
    ] {
        let db = fresh_empty_db(&state).await;
        let err = push_json(&state, &db, partial_index_schema(field.clone(), gt.clone()))
            .await
            .expect_err("unfit where");
        assert_eq!(err.code, ErrorCode::BadRequest, "{field}: {}", err.message);
        assert!(err.message.contains("by_k"), "{}", err.message);
    }
    for (field, pred) in [
        (serde_json::json!({"type":"number"}), gt.clone()),
        (
            serde_json::json!({"type":"any"}),
            serde_json::json!({"op":"eq","field":"a","value":5}),
        ),
    ] {
        let db = fresh_empty_db(&state).await;
        push_json(&state, &db, partial_index_schema(field, pred))
            .await
            .expect("fitting where");
    }
}

// r3-sql-schema-02: the where is checked only when the index is new.
#[tokio::test]
async fn re_pushing_a_stored_unfit_partial_index_where_is_accepted() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    let any = serde_json::json!({"type":"any"});
    let fit = serde_json::json!({"op":"eq","field":"a","value":5});
    let stored = push_json(&state, &db, partial_index_schema(any, fit))
        .await
        .expect("push");
    let mut stored = serde_json::to_value(&stored).expect("schema json");
    stored["tables"]["t"]["indexes"][0]["where"]["op"] = serde_json::json!("gt");
    store_schema(&state, &db, &stored).await;
    push_json(&state, &db, stored).await.expect("re-push");
}

/// Plants a stored schema that a current push would refuse.
async fn store_schema(
    state: &std::sync::Arc<rtdb_server::AppState>,
    db: &str,
    schema: &serde_json::Value,
) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"db_{db}\".meta SET value = $1 WHERE key = 'schema'"
    )))
    .bind(schema)
    .execute(&state.pool)
    .await
    .expect("store schema");
}

// r3-sql-schema-02: the `in` limit does not bound the catalog row.
#[tokio::test]
async fn a_partial_index_where_too_large_for_the_catalog_is_a_bad_request() {
    let state = test_state().await;
    let db = fresh_empty_db(&state).await;
    // Random, so the catalog row stays too large after compression.
    let values: Vec<String> = (0..1000)
        .map(|_| format!("{}{}", uuid::Uuid::new_v4(), uuid::Uuid::new_v4()))
        .collect();
    let pred = serde_json::json!({"op":"in","field":"a","values":values});
    let schema = partial_index_schema(serde_json::json!({"type":"string"}), pred);
    let err = push_json(&state, &db, schema)
        .await
        .expect_err("oversized where");
    assert_eq!(err.code, ErrorCode::BadRequest, "{}", err.message);
    assert!(err.message.contains("too large"), "{}", err.message);
}

async fn insert_t(
    state: &std::sync::Arc<rtdb_server::AppState>,
    db: &str,
    schema: &SchemaDef,
    doc: serde_json::Value,
) {
    rtdb_server::txn::test_support::execute_txn(
        &state.pool,
        db,
        schema,
        &rtdb_server::txn::Transaction {
            steps: vec![rtdb_server::txn::Step::Insert {
                table: "t".into(),
                doc: doc.as_object().expect("object").clone(),
            }],
        },
        &rtdb_server::auth::PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("insert");
}

fn optional_key_schema(indexes: serde_json::Value, soft_delete: bool) -> serde_json::Value {
    let optional = serde_json::json!({"type":"optional","inner":{"type":"string"}});
    serde_json::json!({"tables":{"t":{
        "fields":{"k":{"type":"string"},"n":optional},
        "indexes":indexes,
        "softDelete":soft_delete}}})
}

// r3-sql-schema-08: rows lacking an indexed field do not duplicate each other.
#[tokio::test]
async fn a_unique_index_ignores_rows_that_lack_one_of_its_fields() {
    let state = test_state().await;
    let compound = serde_json::json!([{"name":"u","fields":["k","n"],"unique":true}]);
    let partial = serde_json::json!([{"name":"u","fields":["n"],"unique":true,
        "where":{"op":"eq","field":"k","value":"x"}}]);
    for indexes in [compound.clone(), partial] {
        let db = fresh_empty_db(&state).await;
        let none = serde_json::json!([]);
        let schema = push_json(&state, &db, optional_key_schema(none, false))
            .await
            .expect("push");
        for _ in 0..2 {
            insert_t(&state, &db, &schema, serde_json::json!({"k":"x"})).await;
        }
        push_json(&state, &db, optional_key_schema(indexes.clone(), false))
            .await
            .expect("add unique index");
        push_json(&state, &db, optional_key_schema(indexes, true))
            .await
            .expect("add softDelete");
    }

    let db = fresh_empty_db(&state).await;
    let schema = push_json(
        &state,
        &db,
        optional_key_schema(serde_json::json!([]), false),
    )
    .await
    .expect("push");
    for _ in 0..2 {
        insert_t(&state, &db, &schema, serde_json::json!({"k":"x","n":"y"})).await;
    }
    let err = push_json(&state, &db, optional_key_schema(compound, false))
        .await
        .expect_err("real duplicates");
    assert_eq!(err.code, ErrorCode::Conflict, "{}", err.message);
}
