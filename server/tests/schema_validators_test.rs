use crate::common::{test_state, wrap_test_db};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl;
use rtdb_server::error::ErrorCode;
use rtdb_server::query::{Query, QueryResult, execute_query};
use rtdb_server::schema::{SchemaDef, SchemaDefExt};
use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{Step, Transaction};

fn doc(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().expect("json object").clone()
}

/// A `widgets` table exercising all four new field types, none indexed.
fn widgets_schema_json() -> serde_json::Value {
    serde_json::json!({"tables":{
      "widgets":{
        "fields":{
          "tags": {"type": "record", "value": {"type": "string"}},
          "payload": {"type": "any"},
          "blob": {"type": "bytes"},
          "big": {"type": "int64"}
        },
        "indexes": []
      }
    }})
}

fn valid_widget_doc() -> serde_json::Map<String, serde_json::Value> {
    doc(serde_json::json!({
        "tags": {"a": "x", "b": "y"},
        "payload": {"anything": ["goes", 1, true, null], "n": 7},
        "blob": "aGVsbG8gd29ybGQ=",
        "big": "9223372036854775807"
    }))
}

async fn fresh_widgets_db(
    state: &std::sync::Arc<rtdb_server::AppState>,
) -> (crate::common::TestDb, SchemaDef) {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create fresh database");
    let schema: SchemaDef =
        serde_json::from_value(widgets_schema_json()).expect("parse widgets schema fixture");
    let (applied, _) = ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("push widgets schema");
    (crate::common::wrap_test_db(name), applied)
}

// (a) DDL generation: none of the four new types get an indexed/typed column.
#[tokio::test]
async fn push_schema_creates_table_with_no_extra_typed_columns() -> anyhow::Result<()> {
    let state = test_state().await;
    let (db_name, _schema) = fresh_widgets_db(&state).await;

    let pg_schema_name = ddl::pg_schema(&db_name);
    let table_ident = ddl::pg_table("widgets");
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2",
    )
    .bind(&pg_schema_name)
    .bind(&table_ident)
    .fetch_all(&state.pool)
    .await?;
    let mut columns: Vec<String> = rows.into_iter().map(|(c,)| c).collect();
    columns.sort();
    assert_eq!(columns, vec!["created_at", "doc", "id", "version"]);
    Ok(())
}

// (b) Indexing an int64 field is accepted at push_schema time and produces a
// typed `bigint` column. (Until 2026-07-28 int64 was in the non-indexable
// bucket alongside Bytes/Any/Record; the Int64→bigint path lifted it out.)
#[tokio::test]
async fn push_schema_accepts_index_over_int64_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let name = crate::common::wrap_test_db(name);

    let mut json = widgets_schema_json();
    json["tables"]["widgets"]["indexes"] =
        serde_json::json!([{"name": "by_big", "fields": ["big"]}]);
    let schema: SchemaDef = serde_json::from_value(json)?;

    ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("indexing an int64 field must succeed");

    // The bigint column for `big` exists alongside the base columns.
    let pg_schema_name = ddl::pg_schema(&name);
    let table_ident = ddl::pg_table("widgets");
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY column_name",
    )
    .bind(&pg_schema_name)
    .bind(&table_ident)
    .fetch_all(&state.pool)
    .await?;
    let columns: Vec<String> = rows.into_iter().map(|(c,)| c).collect();
    assert_eq!(columns, vec!["created_at", "doc", "f_big", "id", "version"]);
    Ok(())
}

// (c) insert rejects an invalid value for each new type.
#[tokio::test]
async fn insert_rejects_invalid_values_for_each_new_type() -> anyhow::Result<()> {
    let state = test_state().await;
    let (db_name, schema) = fresh_widgets_db(&state).await;

    let cases: [(&str, serde_json::Value); 3] = [
        ("tags", serde_json::json!(["not", "an", "object"])),
        ("blob", serde_json::json!("not base64!")),
        ("big", serde_json::json!("not a number")),
    ];
    for (field, bad_value) in cases {
        let mut fields = valid_widget_doc();
        fields.insert(field.to_string(), bad_value);
        let err = execute_txn(
            &state.pool,
            &db_name,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "widgets".to_string(),
                    doc: fields,
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await
        .expect_err("invalid value must be a schema violation");
        assert_eq!(err.code, ErrorCode::SchemaViolation, "field {field}");
    }
    Ok(())
}

// (d) document round-trips through insert, patch, and query unchanged.
#[tokio::test]
async fn document_round_trips_through_insert_patch_and_query() -> anyhow::Result<()> {
    let state = test_state().await;
    let (db_name, schema) = fresh_widgets_db(&state).await;

    let outcome = execute_txn(
        &state.pool,
        &db_name,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "widgets".to_string(),
                doc: valid_widget_doc(),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;
    let id = outcome.results[0]["id"]
        .as_str()
        .expect("id string")
        .to_string();

    execute_txn(
        &state.pool,
        &db_name,
        &schema,
        &Transaction {
            steps: vec![Step::Patch {
                table: "widgets".to_string(),
                id: id.clone(),
                fields: doc(serde_json::json!({
                    "big": "-9223372036854775808",
                    "payload": {"changed": true}
                })),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await?;

    let result = execute_query(
        &state.pool,
        &db_name,
        &schema,
        &Query {
            lookups: Vec::new(),
            table: "widgets".to_string(),
            get: Some(id.clone()),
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

    let found = match result {
        QueryResult::Doc(Some(d)) => d,
        other => panic!("expected Doc(Some), got {other:?}"),
    };
    assert_eq!(found["tags"], serde_json::json!({"a": "x", "b": "y"}));
    assert_eq!(found["blob"], serde_json::json!("aGVsbG8gd29ybGQ="));
    assert_eq!(found["big"], serde_json::json!("-9223372036854775808"));
    assert_eq!(found["payload"], serde_json::json!({"changed": true}));
    Ok(())
}

// (k) unique + where (partial) index flags: additive declarations that
// round-trip on the wire and are validated as btree-only.
#[tokio::test]
async fn unique_index_round_trips_and_omits_when_absent() {
    // A plain unique index carries `unique` but not `where`; absent `where` is
    // omitted so a non-unique, non-partial index still round-trips as {"name","fields"} only.
    let json = serde_json::json!({
        "tables": {
            "t": {
                "fields": { "email": { "type": "string" } },
                "indexes": [{ "name": "by_email", "fields": ["email"], "unique": true }]
            }
        }
    });
    let schema: SchemaDef = serde_json::from_value(json.clone()).unwrap();
    let idx = schema.tables["t"].indexes[0].clone();
    assert!(idx.unique);
    assert!(idx.r#where.is_none());
    // Round-trip keeps `unique` and omits the absent `where`.
    let re = serde_json::to_value(&schema).unwrap();
    assert_eq!(re["tables"]["t"]["indexes"][0]["unique"], true);
    assert!(re["tables"]["t"]["indexes"][0].get("where").is_none());
}

#[tokio::test]
async fn partial_unique_index_round_trips() {
    let json = serde_json::json!({
        "tables": {
            "t": {
                "fields": { "slug": { "type": "string" }, "deleted": { "type": "boolean" } },
                "indexes": [{
                    "name": "by_slug", "fields": ["slug"], "unique": true,
                    "where": { "op": "eq", "field": "deleted", "value": false }
                }]
            }
        }
    });
    let schema: SchemaDef = serde_json::from_value(json).unwrap();
    let idx = &schema.tables["t"].indexes[0];
    assert!(idx.unique);
    assert!(idx.r#where.is_some());
}

#[tokio::test]
async fn unique_where_rejected_on_search_index() {
    let json = serde_json::json!({
        "tables": {
            "t": {
                "fields": { "body": { "type": "string" } },
                "indexes": [{ "name": "body", "fields": ["body"], "search": true, "unique": true }]
            }
        }
    });
    let schema: SchemaDef = serde_json::from_value(json).unwrap();
    let err = schema.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
}

// (l) DDL emission: a `unique` btree index compiles to a real Postgres
// `CREATE UNIQUE INDEX`, verified by introspecting `pg_indexes.indexdef` (the
// robust string form — no fragile `pg_index`/regclass joins).
#[tokio::test]
async fn unique_index_is_created_as_unique_on_postgres() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let name = crate::common::wrap_test_db(name);

    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "t": {
                "fields": { "email": { "type": "string" } },
                "indexes": [{ "name": "by_email", "fields": ["email"], "unique": true }]
            }
        }
    }))?;
    ddl::push_schema(&state.pool, &name, schema).await?;

    let pg_schema_name = ddl::pg_schema(&name);
    let row: (String,) =
        sqlx::query_as("SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = $2")
            .bind(&pg_schema_name)
            .bind("i_t_by_email")
            .fetch_one(&state.pool)
            .await?;
    assert!(
        row.0.to_uppercase().contains("CREATE UNIQUE INDEX"),
        "got: {}",
        row.0
    );
    Ok(())
}

// (m) DDL emission: a partial unique index (`where` predicate over an indexed
// boolean column) compiles to `CREATE UNIQUE INDEX … WHERE`, with the
// predicate baked in as a literal (no `$n` binds allowed in a partial index).
#[tokio::test]
async fn partial_unique_index_emits_where_clause() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let name = crate::common::wrap_test_db(name);

    // `deleted` is declared indexed so the predicate uses the typed `f_deleted`
    // boolean column (cleaner + matches how a real partial unique index is
    // declared alongside the indexed column).
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "t": {
                "fields": {
                    "slug": { "type": "string" },
                    "deleted": { "type": "boolean" }
                },
                "indexes": [{
                    "name": "by_slug", "fields": ["slug", "deleted"], "unique": true,
                    "where": { "op": "eq", "field": "deleted", "value": false }
                }]
            }
        }
    }))?;
    ddl::push_schema(&state.pool, &name, schema).await?;

    let pg_schema_name = ddl::pg_schema(&name);
    let row: (String,) =
        sqlx::query_as("SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = $2")
            .bind(&pg_schema_name)
            .bind("i_t_by_slug")
            .fetch_one(&state.pool)
            .await?;
    let def = row.0.to_uppercase();
    assert!(
        def.contains("CREATE UNIQUE INDEX"),
        "expected UNIQUE, got: {}",
        row.0
    );
    assert!(
        def.contains("WHERE") && def.contains("F_DELETED"),
        "expected WHERE over f_deleted, got: {}",
        row.0
    );
    Ok(())
}

// (n) Dup pre-check: adding a unique index to an existing table that already
// has duplicate keys returns a friendly CONFLICT (from the pre-check SELECT,
// before the CREATE UNIQUE INDEX ever runs).
#[tokio::test]
async fn unique_index_dup_pre_check_returns_conflict() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let name = crate::common::wrap_test_db(name);

    // First push: table with the email field but no indexes yet.
    let base: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "users": {
                "fields": { "email": { "type": "string" } },
                "indexes": []
            }
        }
    }))?;
    let (schema, _) = ddl::push_schema(&state.pool, &name, base).await?;

    // Insert two rows that collide on the would-be-unique key.
    for _ in 0..2 {
        execute_txn(
            &state.pool,
            &name,
            &schema,
            &Transaction {
                steps: vec![Step::Insert {
                    table: "users".to_string(),
                    doc: doc(serde_json::json!({ "email": "dup@example.com" })),
                }],
            },
            &PrincipalCtx::bypass(),
            None,
        )
        .await?;
    }

    // Second push: add a unique index — the pre-check SELECT must detect the
    // duplicate and return CONFLICT before CREATE UNIQUE INDEX runs.
    let with_unique: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "users": {
                "fields": { "email": { "type": "string" } },
                "indexes": [{ "name": "by_email", "fields": ["email"], "unique": true }]
            }
        }
    }))?;
    let err = ddl::push_schema(&state.pool, &name, with_unique)
        .await
        .expect_err("duplicate rows must block CREATE UNIQUE INDEX");
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(
        err.message.contains("unique index") && err.message.contains("duplicate"),
        "got: {}",
        err.message
    );
    Ok(())
}

// RT-031 (adversarial round 1): int64 constraint bounds outside the i64
// range were accepted at push (u64-range literals pass `is_f64()`; a
// negative out-of-range bound arrives as f64) and the runtime bound closure
// then saturated via `unwrap_or(i64::MAX)` — every row silently clamped to
// the opposite extreme. Push now rejects both with a message naming the
// int64 range.
#[tokio::test]
async fn int64_constraint_bounds_outside_i64_range_are_rejected() {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let _db = crate::common::wrap_test_db(name.clone());

    // u64-range literal (serde parses it as u64, not f64).
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {"t": {"fields": {"n": {"type": "int64"}},
                          "constraints": {"n": {"max": 9223372036854775808u64}}}}
    }))
    .expect("parse schema");
    let err = ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect_err("u64-range bound must be rejected");
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(
        err.message.contains("within the int64 range"),
        "message must name the range, got: {err}"
    );

    // Negative out-of-i64 bound (arrives as f64).
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {"t": {"fields": {"n": {"type": "int64"}},
                          "constraints": {"n": {"min": -9223372036854775809f64}}}}
    }))
    .expect("parse schema");
    let err = ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect_err("negative out-of-range bound must be rejected");
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(
        err.message.contains("within the int64 range"),
        "message must name the range, got: {err}"
    );

    // And an in-range bound still passes.
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {"t": {"fields": {"n": {"type": "int64"}},
                          "constraints": {"n": {"min": -5, "max": 9007199254740993i64}}}}
    }))
    .expect("parse schema");
    ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("in-range bounds accepted");
}

// RT-010 (adversarial round 1): the physical index name `i_{table}_{index}`
// is not injective (`a_b.c` and `a.b_c` both map to `i_a_b_c`), and Postgres
// index names are schema-scoped — the second CREATE INDEX failed at apply
// time with an opaque 500. Push validation now rejects the collision with a
// message naming the colliding physical name (trigram `tg_…` names have the
// same shape and are checked too).
#[tokio::test]
async fn non_injective_physical_index_names_are_rejected_at_push() {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let _db = crate::common::wrap_test_db(name.clone());

    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "a_b": {"fields": {"c": {"type": "string"}},
                    "indexes": [{"name": "c", "fields": ["c"]}]},
            "a": {"fields": {"b_c": {"type": "string"}},
                  "indexes": [{"name": "b_c", "fields": ["b_c"]}]}
        }
    }))
    .expect("parse schema");
    let err = ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect_err("non-injective physical names must be rejected");
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(
        err.message.contains("i_a_b_c"),
        "message must name the colliding physical name, got: {err}"
    );

    // Injective names on the same shapes still push fine.
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {
            "a_b": {"fields": {"d": {"type": "string"}},
                    "indexes": [{"name": "d", "fields": ["d"]}]},
            "a": {"fields": {"b_c": {"type": "string"}},
                  "indexes": [{"name": "b_c", "fields": ["b_c"]}]}
        }
    }))
    .expect("parse schema");
    ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("injective names accepted");
}

// RT-015 (adversarial round 1): delete-db drops the db's schema (taking the
// per-db side tables with it), but the ddl ENSURE_REGISTRY memoized the
// successful per-pool init — so recreating the SAME name skipped
// ensure_table and every read/capture hit a missing table (500 on
// push-schema) until server restart. drop-db now evicts the registry
// entries for the dropped name.
#[tokio::test]
async fn delete_then_recreate_same_name_pushes_cleanly() {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create v1");
    let schema: SchemaDef = serde_json::from_value(serde_json::json!({
        "tables": {"items": {"fields": {"k": {"type": "string"}}}}
    }))
    .expect("parse schema");
    // Exercise the schema-history capture path so the registry cell is warm.
    ddl::push_schema(&state.pool, &name, schema.clone())
        .await
        .expect("push v1");
    db::drop_database(&state.pool, &name).await.expect("drop");
    db::create_database(&state.pool, &name)
        .await
        .expect("create v2");
    ddl::push_schema(&state.pool, &name, schema)
        .await
        .expect("push on the recreated db must not hit the dropped schema");
}
// ===== RT-012: NUL (U+0000) and out-of-float4-range vector components are
// rejected before they reach Postgres (adversarial round 1). =====

fn nul_schema_json() -> serde_json::Value {
    serde_json::json!({"tables":{
      "d":{
        "fields":{
          "s": {"type": "optional", "inner": {"type": "string"}},
          "e": {"type": "optional", "inner": {"type": "any"}},
          "v": {"type": "optional", "inner": {"type": "vector", "dimensions": 3}}
        },
        "indexes": []
      }
    }})
}

async fn insert_doc_expect_err(
    state: &rtdb_server::AppState,
    db: &str,
    schema: &SchemaDef,
    doc_json: serde_json::Value,
    want_code: ErrorCode,
    msg_contains: &str,
) {
    let err = execute_txn(
        &state.pool,
        db,
        schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "d".to_string(),
                doc: doc(doc_json),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect_err("expected write to fail");
    assert_eq!(err.code, want_code);
    assert!(
        err.message.contains(msg_contains),
        "message '{}' lacks {msg_contains}",
        err.message
    );
}

#[tokio::test]
async fn nul_in_string_field_is_schema_violation() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(nul_schema_json()).expect("parse schema");
    ddl::push_schema(&state.pool, &db, schema.clone()).await?;
    insert_doc_expect_err(
        &state,
        &db,
        &schema,
        serde_json::json!({"s": "a\u{0}b"}),
        ErrorCode::SchemaViolation,
        "NUL",
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn nul_in_nested_any_key_is_schema_violation() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(nul_schema_json()).expect("parse schema");
    ddl::push_schema(&state.pool, &db, schema.clone()).await?;
    insert_doc_expect_err(
        &state,
        &db,
        &schema,
        serde_json::json!({"e": {"k\u{0}": 1}}),
        ErrorCode::SchemaViolation,
        "NUL",
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn vector_component_beyond_float4_is_schema_violation() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(nul_schema_json()).expect("parse schema");
    ddl::push_schema(&state.pool, &db, schema.clone()).await?;
    insert_doc_expect_err(
        &state,
        &db,
        &schema,
        serde_json::json!({"v": [1.0, 2.0, 1e308]}),
        ErrorCode::SchemaViolation,
        "invalid value",
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn vector_component_at_finite_float4_range_is_accepted() -> anyhow::Result<()> {
    let state = test_state().await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name)
        .await
        .expect("create db");
    let db = wrap_test_db(name);
    let schema: SchemaDef = serde_json::from_value(nul_schema_json()).expect("parse schema");
    ddl::push_schema(&state.pool, &db, schema.clone()).await?;
    execute_txn(
        &state.pool,
        &db,
        &schema,
        &Transaction {
            steps: vec![Step::Insert {
                table: "d".to_string(),
                doc: doc(serde_json::json!({"v": [1.0, 2.0, 3.0e38]})),
            }],
        },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .expect("finite float4-range vector must insert");
    Ok(())
}
