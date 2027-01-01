use super::*;

// ---- schema push ---------------------------------------------------

#[test]
fn push_schema_stores_the_schema() {
    // Mirrors the TS "schema push" suite: after pushSchema, the schema is
    // installed and the table is known (the TS suite verifies this by
    // running `query().collect()` and getting `[]`; here we verify the
    // schema snapshot directly because query/collect land in task 3).
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    let schema = test_schema();
    c.push_schema(&schema).unwrap();
    let stored = c.to_schema_json().expect("schema installed");
    assert!(stored.tables.contains_key("items"));
    assert!(c.tables.contains_key("items"));
}

#[test]
fn push_schema_rejects_a_destructive_second_push() {
    // Server parity (ddl.rs::detect_destructive_changes): a second push
    // missing a previously-declared table is rejected with BadRequest and
    // the exact "removed table '<name>'" message; nothing is mutated.
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&test_schema()).unwrap();
    let only_other = Schema::builder()
        .table("solo", Table::new().field("x", FieldType::Number))
        .build();
    let err = c.push_schema(&only_other).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::BadRequest),
        "got: {:?}",
        err.code
    );
    assert!(err.message.contains("removed table 'items'"), "got: {err}");
    // The rejected push left the prior schema in place.
    let stored = c.to_schema_json().expect("schema still installed");
    assert!(stored.tables.contains_key("items"));
    assert!(c.tables.contains_key("items"));
    assert!(!stored.tables.contains_key("solo"));
}

#[tokio::test]
async fn push_schema_additively_preserves_docs() {
    // An additive second push (new optional field + new table) preserves
    // previously-inserted docs and the prior idempotency cache.
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&test_schema()).unwrap();
    c.mutate(
        &Mutation::new()
            .insert("items", json!({"name": "a", "status": "todo", "order": 1}))
            .build(),
        Some("m1"),
    )
    .await
    .unwrap();
    // Add a new optional field on `items` and an entirely new `users` table.
    let additive = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("status", FieldType::String)
                .field("order", FieldType::Number)
                .field("note", FieldType::optional(FieldType::String))
                .field("priority", FieldType::optional(FieldType::Number))
                .index("by_name", &["name"])
                .index("by_status", &["status"])
                .index("by_status_and_order", &["status", "order"])
                .search_index("by_content", &["name"], None),
        )
        .table("users", Table::new().field("email", FieldType::String))
        .build();
    c.push_schema(&additive).unwrap();
    // The new field/table are folded in…
    let stored = c.to_schema_json().expect("schema installed");
    assert!(stored.tables.contains_key("users"));
    assert!(stored.tables["items"].fields.contains_key("priority"));
    // …and the pre-existing row is still queryable.
    let r = c
        .run_query(&Query {
            table: "items".into(),
            ..Default::default()
        })
        .unwrap();
    let docs = r.as_array().expect("collect returns an array");
    assert_eq!(docs.len(), 1, "pre-existing row survived the additive push");
    assert_eq!(docs[0]["name"], json!("a"));
    // Idempotency cache is preserved across the additive push.
    c.mutate(
        &Mutation::new()
            .insert("items", json!({"name": "a", "status": "todo", "order": 1}))
            .build(),
        Some("m1"),
    )
    .await
    .expect("idempotency cache hit short-circuits with the cached results");
}

#[test]
fn push_schema_allows_widening_a_literal_union() {
    // Server parity (schema::is_widening_of): a second push that widens a
    // finite literal-union field — adding a variant — is additive and
    // accepted, mirroring the live server's `pushSchema` behavior.
    let union_field =
        || FieldType::union([FieldType::literal("backlog"), FieldType::literal("done")]);
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    let first = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("title", FieldType::String)
                .field("status", union_field()),
        )
        .build();
    c.push_schema(&first).unwrap();
    // Widen {backlog, done} -> {backlog, done, archived}.
    let widened = Schema::builder()
        .table(
            "items",
            Table::new().field("title", FieldType::String).field(
                "status",
                FieldType::union([
                    FieldType::literal("backlog"),
                    FieldType::literal("done"),
                    FieldType::literal("archived"),
                ]),
            ),
        )
        .build();
    c.push_schema(&widened).expect("widening push succeeds");
    // The widened field type is folded into the stored schema.
    let stored = c.to_schema_json().expect("schema installed");
    let status = stored.tables["items"]
        .fields
        .get("status")
        .expect("status present");
    match status {
        FieldType::Union { variants } => assert_eq!(variants.len(), 3),
        other => panic!("expected Union, got {other:?}"),
    }
}

// Server parity (ddl.rs:148-169): a second push that flips `unique`, attaches
// or changes a `where` predicate, or changes a search index's `language` is a
// breaking index change — rejected with the exact server messages. The
// detector previously stopped after the vector arm and treated all three as
// additive (kanban 01a018aa83697c12b15a3fae8c17867c).
#[test]
fn push_schema_rejects_flipping_an_index_to_unique() {
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&test_schema()).unwrap();
    let flipped = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("status", FieldType::String)
                .field("order", FieldType::Number)
                .field("note", FieldType::optional(FieldType::String))
                .index("by_name", &["name"])
                .unique()
                .index("by_status", &["status"])
                .index("by_status_and_order", &["status", "order"])
                .search_index("by_content", &["name"], None),
        )
        .build();
    let err = c.push_schema(&flipped).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::BadRequest),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message
            .contains("changed uniqueness of index 'by_name'"),
        "got: {err}"
    );
}

#[test]
fn push_schema_rejects_changing_an_index_partial_predicate() {
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&test_schema()).unwrap();
    let flipped = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("status", FieldType::String)
                .field("order", FieldType::Number)
                .field("note", FieldType::optional(FieldType::String))
                .index("by_name", &["name"])
                .index("by_status", &["status"])
                .where_clause(FilterExpr::Eq {
                    field: "status".into(),
                    value: json!("todo"),
                })
                .index("by_status_and_order", &["status", "order"])
                .search_index("by_content", &["name"], None),
        )
        .build();
    let err = c.push_schema(&flipped).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::BadRequest),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message
            .contains("changed partial predicate of index 'by_status'"),
        "got: {err}"
    );
}

#[test]
fn push_schema_rejects_changing_a_search_index_language() {
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&test_schema()).unwrap();
    let flipped = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("status", FieldType::String)
                .field("order", FieldType::Number)
                .field("note", FieldType::optional(FieldType::String))
                .index("by_name", &["name"])
                .index("by_status", &["status"])
                .index("by_status_and_order", &["status", "order"])
                .search_index("by_content", &["name"], Some("spanish")),
        )
        .build();
    let err = c.push_schema(&flipped).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::BadRequest),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message
            .contains("changed language of search index 'by_content'"),
        "got: {err}"
    );
}

// Server parity (schema.rs::validate, kanban 01a018aa861c7f208e00aed1af1b8b16):
// push_schema validates the schema before installing it — TTL shape and
// indexability of index fields — with the server's messages and
// SCHEMA_VIOLATION code. The harness previously accepted schemas the live
// server 422s.
#[test]
fn push_schema_rejects_ttl_on_a_non_numeric_field() {
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    let bad = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("order", FieldType::Number)
                .index("by_order", &["order"])
                .ttl("name", None),
        )
        .build();
    let err = c.push_schema(&bad).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::SchemaViolation),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message
            .contains("ttl.field 'name' must be a number or bigint field"),
        "got: {err}"
    );
}

#[test]
fn push_schema_rejects_ttl_without_a_matching_btree_index() {
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    // `order` is numeric but no single-field btree index sits on it.
    let bad = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("order", FieldType::Number)
                .index("by_name", &["name"])
                .ttl("order", None),
        )
        .build();
    let err = c.push_schema(&bad).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::SchemaViolation),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message.contains(
            "ttl.field 'order' requires a single-field, non-unique, non-partial btree index on it"
        ),
        "got: {err}"
    );
}

#[test]
fn push_schema_rejects_an_index_over_a_non_indexable_field() {
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    let bad = Schema::builder()
        .table(
            "items",
            Table::new()
                .field("name", FieldType::String)
                .field("tags", FieldType::array(FieldType::String))
                .index("by_name", &["name"])
                .index("by_tags", &["tags"]),
        )
        .build();
    let err = c.push_schema(&bad).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::SchemaViolation),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message.contains("field type 'array' is not indexable"),
        "got: {err}"
    );
}

#[test]
fn push_schema_rejects_narrowing_a_literal_union() {
    // Server parity: a second push that narrows a literal-union field —
    // dropping a variant some rows may hold — is destructive and rejected
    // with BadRequest and the "changed type of field" message.
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    let first = Schema::builder()
        .table(
            "items",
            Table::new().field("title", FieldType::String).field(
                "status",
                FieldType::union([
                    FieldType::literal("backlog"),
                    FieldType::literal("done"),
                    FieldType::literal("archived"),
                ]),
            ),
        )
        .build();
    c.push_schema(&first).unwrap();
    // Narrow {backlog, done, archived} -> {backlog, done}.
    let narrowed = Schema::builder()
        .table(
            "items",
            Table::new().field("title", FieldType::String).field(
                "status",
                FieldType::union([FieldType::literal("backlog"), FieldType::literal("done")]),
            ),
        )
        .build();
    let err = c.push_schema(&narrowed).unwrap_err();
    assert!(
        matches!(err.code, ErrorCode::BadRequest),
        "got: {:?}",
        err.code
    );
    assert!(
        err.message.contains("changed type of field 'items.status'"),
        "got: {err}"
    );
    // The rejected push left the prior (3-variant) schema in place.
    let stored = c.to_schema_json().expect("schema still installed");
    match stored.tables["items"]
        .fields
        .get("status")
        .expect("status present")
    {
        FieldType::Union { variants } => assert_eq!(variants.len(), 3),
        other => panic!("expected Union, got {other:?}"),
    }
}

#[test]
fn push_schema_grandfathers_trgm_for_preexisting_search_index_on_repush() {
    // FM-30 grandfather: mirrors the server's
    // `trgm_grandfathered_for_preexisting_search_index_on_repush`. A search
    // index that predates the `trgm` flag (declared with no `trgm` key at
    // all — exactly what a pre-flag schema JSON looks like) gets `trgm`
    // silently flipped to `true` on the next push if that push still omits
    // it too.
    let no_trgm_schema = Schema::builder()
        .table(
            "items",
            Table::new().field("name", FieldType::String).search_index(
                "by_content",
                &["name"],
                None,
            ),
        )
        .build();
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&no_trgm_schema).unwrap();

    let stored = c.to_schema_json().expect("schema installed");
    assert!(
        !stored.tables["items"].indexes[0].trgm,
        "fixture must start trgm:false"
    );

    // Routine re-push, same schema: grandfather flips it.
    c.push_schema(&no_trgm_schema).unwrap();
    let stored = c.to_schema_json().expect("schema installed");
    assert!(
        stored.tables["items"].indexes[0].trgm,
        "existing search index should be grandfathered to trgm:true"
    );
}

#[test]
fn push_schema_refuses_an_authorize_rule_that_does_not_fit() {
    let schema = |value: serde_json::Value| -> SchemaDef {
        serde_json::from_value(json!({"tables": {"docs": {
            "fields": {"n": {"type": "number"}},
            "indexes": [],
            "authorize": {"op": "eq", "field": "n", "value": value},
        }}}))
        .expect("schema parses")
    };
    for value in [json!("x"), json!({"$user": true}), json!({"$email": true})] {
        let err = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default())
            .push_schema(&schema(value))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::BadRequest);
        assert!(
            err.message
                .starts_with("authorize on table 'docs' does not fit its fields: "),
            "got: {err}"
        );
    }
    InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default())
        .push_schema(&schema(json!(1)))
        .expect("fitting rule");
}

/// r3-sql-schema-04: an index changes how the rule's value is typed, so adding
/// one checks an unchanged rule again, unless the rule was already broken.
#[test]
fn push_schema_rechecks_authorize_when_indexes_change() {
    let schema = |json: &str| serde_json::from_str::<SchemaDef>(json).expect("schema json");
    let plain = schema(
        r#"{"tables":{"items":{"fields":{"k":{"type":"union","variants":[{"type":"literal","value":"a"},{"type":"literal","value":"b"}]}},"indexes":[],"authorize":{"op":"eq","field":"k","value":5}}}}"#,
    );
    let indexed = schema(
        r#"{"tables":{"items":{"fields":{"k":{"type":"union","variants":[{"type":"literal","value":"a"},{"type":"literal","value":"b"}]}},"indexes":[{"name":"by_k","fields":["k"]}],"authorize":{"op":"eq","field":"k","value":5}}}}"#,
    );
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&plain).unwrap();
    let err = c.push_schema(&indexed).unwrap_err();
    assert!(matches!(err.code, ErrorCode::BadRequest), "got: {err}");

    // A database that already holds the broken rule keeps pushing.
    c.schema = Some(indexed.clone());
    let mut more = indexed.clone();
    let items = more.tables.get_mut("items").expect("items");
    let mut twin = items.indexes[0].clone();
    twin.name = "by_k2".into();
    items.indexes.push(twin);
    c.push_schema(&indexed).unwrap();
    c.push_schema(&more).unwrap();
}

/// A schema whose one table `t` has `indexed` string fields `f0..` covered by
/// non-unique btree indexes of at most 31 fields, the vector field `v`, the
/// `extra` indexes and soft delete as given.
fn wide_table(indexed: usize, soft_delete: bool, extra: Vec<serde_json::Value>) -> SchemaDef {
    let names: Vec<String> = (0..indexed).map(|i| format!("f{i}")).collect();
    let mut fields = serde_json::Map::new();
    for name in &names {
        fields.insert(name.clone(), json!({"type": "string"}));
    }
    fields.insert("v".to_string(), json!({"type": "vector", "dimensions": 2}));
    let mut indexes = Vec::new();
    for (i, chunk) in names.chunks(31).enumerate() {
        indexes.push(json!({"name": format!("by{i}"), "fields": chunk}));
    }
    indexes.extend(extra);
    let mut table = json!({"fields": fields, "indexes": indexes});
    if soft_delete {
        table["softDelete"] = json!(true);
    }
    serde_json::from_value(json!({"tables": {"t": table}})).expect("schema json")
}

/// r4-sql-schema-04: Postgres refuses a table past 1600 columns at
/// `CREATE TABLE`, so the push refuses the schema first — the four fixed
/// columns, one per indexed field, one generated column per search or vector
/// index, and `deleted_at` under soft delete.
#[test]
fn push_schema_rejects_a_table_past_the_column_limit() {
    let push = |schema: &SchemaDef| {
        InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default()).push_schema(schema)
    };
    // 4 fixed + 1596 indexed = 1600: the widest table Postgres takes.
    push(&wide_table(1596, false, vec![])).expect("at the limit");
    // `deleted_at` is a column too.
    push(&wide_table(1595, true, vec![])).expect("at the limit with soft delete");

    let over = |schema: SchemaDef, columns: usize| {
        let err = push(&schema).unwrap_err();
        assert!(matches!(err.code, ErrorCode::SchemaViolation), "got: {err}");
        assert_eq!(
            err.message,
            format!("table 't': at most 1600 columns (counted {columns})")
        );
    };
    over(wide_table(1597, false, vec![]), 1601);
    over(wide_table(1596, true, vec![]), 1601);
    // Each search index's tsvector column and each vector index's column count.
    let search = json!({"name": "s", "fields": ["f0"], "search": true});
    let vector = json!({"name": "by_v", "fields": ["v"], "vector": {"dimensions": 2}});
    over(wide_table(1596, false, vec![search]), 1601);
    over(wide_table(1596, false, vec![vector]), 1601);
}
