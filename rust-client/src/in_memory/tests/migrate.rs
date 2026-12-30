use super::*;

// ---- migrate -------------------------------------------------------
//
// The harness `migrate_schema` ports the server's `plan_migration` (schema
// fold) + `apply_migration` (data effects). Structural directives update
// the installed schema; data directives rewrite the in-memory doc map;
// `evalExpr` is unsupported (no SQL engine).

#[cfg(feature = "admin")]
async fn migrate_schema_with_rows() -> InMemoryRtDbClient {
    // Schema: items { name: string, status: string, order: number }, two rows.
    // Inject an incrementing clock + constant RNG (the `new_client` pattern)
    // so the two server-minted ids differ — the default RNG/now collide.
    let counter = Arc::new(Mutex::new(1_700_000_000_000_i64));
    let mut c = InMemoryRtDbClient::new(
        InMemoryRtDbClientOptions::default()
            .now(move || {
                let mut g = counter.lock().expect("counter not poisoned");
                let v = *g;
                *g += 1;
                v
            })
            .random(|| 0.0),
    );
    c.push_schema(&test_schema()).unwrap();
    c.mutate(
        &Mutation::new()
            .insert("items", json!({"name": "a", "status": "todo", "order": 1}))
            .insert("items", json!({"name": "b", "status": "done", "order": 2}))
            .build(),
        Some("m1"),
    )
    .await
    .unwrap();
    c
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_rename_field_moves_doc_key() {
    let mut c = migrate_schema_with_rows().await;
    let directives = vec![crate::wire::admin::Directive::RenameField {
        table: "items".into(),
        from: "name".into(),
        to: "title".into(),
    }];
    let result = c.migrate_schema(&directives, false).unwrap();
    assert!(result.applied);
    assert_eq!(result.directives.len(), 1);
    assert_eq!(result.directives[0].op, "renameField");
    assert_eq!(result.directives[0].affected_rows, 2);
    // The folded schema carries the renamed field.
    assert!(result.schema.tables["items"].fields.contains_key("title"));
    assert!(!result.schema.tables["items"].fields.contains_key("name"));
    // And the stored docs were rewritten to match.
    let docs = c.collect_all("items");
    assert_eq!(docs.len(), 2);
    assert!(
        docs.iter()
            .all(|d| d.get("title").is_some() && d.get("name").is_none())
    );
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_drop_table_clears_rows() {
    let mut c = migrate_schema_with_rows().await;
    let directives = vec![crate::wire::admin::Directive::DropTable {
        name: "items".into(),
    }];
    let result = c.migrate_schema(&directives, false).unwrap();
    assert_eq!(result.directives[0].op, "dropTable");
    assert_eq!(result.directives[0].affected_rows, 2);
    assert!(result.schema.tables.is_empty());
    assert!(c.collect_all("items").is_empty());
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_change_type_without_default_rolls_back() {
    let mut c = migrate_schema_with_rows().await;
    // String -> Int64 via ToInt64. "1"/"2" parse; the server coerces per row.
    let directives = vec![crate::wire::admin::Directive::ChangeType {
        table: "items".into(),
        field: "name".into(),
        to: FieldType::Int64,
        cast: crate::wire::admin::Cast::ToInt64,
        default: None,
    }];
    // All rows have non-numeric `name` values → coercion fails with no default.
    let err = c.migrate_schema(&directives, false).unwrap_err();
    assert!(matches!(err.code, ErrorCode::BadRequest));
    // Rollback: schema and docs unchanged.
    let stored = c.to_schema_json().unwrap();
    assert_eq!(
        stored.tables["items"].fields.get("name"),
        Some(&FieldType::String)
    );
    assert_eq!(c.collect_all("items").len(), 2);
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_set_default_populates_missing_field() {
    let mut c = migrate_schema_with_rows().await;
    let directives = vec![crate::wire::admin::Directive::SetDefault {
        table: "items".into(),
        field: "note".into(),
        value: json!("untagged"),
    }];
    let result = c.migrate_schema(&directives, false).unwrap();
    assert_eq!(result.directives[0].op, "setDefault");
    assert_eq!(result.directives[0].affected_rows, 2);
    let docs = c.collect_all("items");
    assert!(
        docs.iter()
            .all(|d| d.get("note") == Some(&json!("untagged")))
    );
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_dry_run_leaves_state_unchanged() {
    let mut c = migrate_schema_with_rows().await;
    let directives = vec![crate::wire::admin::Directive::DropTable {
        name: "items".into(),
    }];
    let result = c.migrate_schema(&directives, true).unwrap();
    assert!(!result.applied);
    // Preview reports the dropped table, but nothing was committed.
    assert!(result.schema.tables.is_empty());
    assert!(c.to_schema_json().unwrap().tables.contains_key("items"));
    assert_eq!(c.collect_all("items").len(), 2);
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_eval_expr_unsupported() {
    let mut c = migrate_schema_with_rows().await;
    let directives = vec![crate::wire::admin::Directive::EvalExpr {
        table: "items".into(),
        set: "upper".into(),
        expr: crate::wire::admin::ExprSource::Legacy("upper(doc->>'name')".into()),
        where_clause: None,
    }];
    let err = c.migrate_schema(&directives, false).unwrap_err();
    assert!(matches!(err.code, ErrorCode::BadRequest));
    assert!(err.message.contains("evalExpr unsupported in-memory"));
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_failed_directive_is_atomic() {
    let mut c = migrate_schema_with_rows().await;
    // renameField succeeds (folds into planned + docs), then DropTable on a
    // missing table fails. The earlier rename must roll back.
    let directives = vec![
        crate::wire::admin::Directive::RenameField {
            table: "items".into(),
            from: "name".into(),
            to: "title".into(),
        },
        crate::wire::admin::Directive::DropTable {
            name: "nope".into(),
        },
    ];
    let err = c.migrate_schema(&directives, false).unwrap_err();
    assert!(matches!(err.code, ErrorCode::BadRequest));
    // Schema untouched: `name` still present, `title` absent.
    let stored = c.to_schema_json().unwrap();
    assert!(stored.tables["items"].fields.contains_key("name"));
    assert!(!stored.tables["items"].fields.contains_key("title"));
    // Docs untouched: `name` key still present on every row.
    assert!(
        c.collect_all("items")
            .iter()
            .all(|d| d.get("name").is_some())
    );
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_drop_field_affected_rows_counts_only_carriers() {
    // dropField reports `affected_rows` as only the rows whose `doc`
    // actually changed — rows that carried the field — not every row in the
    // table (server parity). Build a table where most rows LACK the
    // optional `note` field, drop it, and assert the count is the CARRIER
    // count.
    let mut c = migrate_schema_with_rows().await;
    // Third row that DOES carry the optional `note` field (the fixture's
    // two rows omit it).
    c.mutate(
        &Mutation::new()
            .insert(
                "items",
                json!({"name": "c", "status": "todo", "order": 3, "note": "tagged"}),
            )
            .build(),
        Some("m-note"),
    )
    .await
    .unwrap();
    let before = c.collect_all("items");
    assert_eq!(before.len(), 3);
    assert_eq!(
        before.iter().filter(|d| d.get("note").is_some()).count(),
        1,
        "precondition: exactly one row carries `note`"
    );

    let directives = vec![crate::wire::admin::Directive::DropField {
        table: "items".into(),
        field: "note".into(),
    }];
    let result = c.migrate_schema(&directives, false).unwrap();
    assert!(result.applied);
    assert_eq!(result.directives[0].op, "dropField");
    // Counts only the single row that carried the field, not all 3 rows.
    assert_eq!(result.directives[0].affected_rows, 1);

    // The field is nonetheless removed from the row that carried it, and
    // the derived schema no longer declares it.
    let after = c.collect_all("items");
    assert_eq!(after.len(), 3);
    assert!(after.iter().all(|d| d.get("note").is_none()));
    assert!(!result.schema.tables["items"].fields.contains_key("note"));
}

#[cfg(feature = "admin")]
#[test]
fn migrate_change_type_target_with_a_scalar_unknown_key_does_not_parse() {
    // RT-066: a `changeType` directive's `to` type goes through the same
    // `FieldType` parse as a pushed schema, so the extra key is rejected
    // before the engine sees the directive.
    let err = serde_json::from_value::<crate::wire::admin::Directive>(json!({
        "op": "changeType",
        "table": "items",
        "field": "order",
        "to": {"type": "int64", "optional": true},
        "cast": "toInt64",
    }))
    .expect_err("changeType with an extra key on a scalar target must be rejected");
    assert!(err.to_string().contains("optional"), "{err}");
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_to_int64_cast_accepts_only_canonical_strings() {
    let schema = Schema::builder()
        .table("t", Table::new().field("s", FieldType::String))
        .build();
    let change = vec![crate::wire::admin::Directive::ChangeType {
        table: "t".into(),
        field: "s".into(),
        to: FieldType::Int64,
        cast: crate::wire::admin::Cast::ToInt64,
        default: None,
    }];
    for bad in ["+5", "005", "-0"] {
        let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
        c.push_schema(&schema).unwrap();
        c.mutate(
            &Mutation::new().insert("t", json!({"s": bad})).build(),
            None,
        )
        .await
        .unwrap();
        let err = c.migrate_schema(&change, false).unwrap_err();
        assert_eq!(err.code, ErrorCode::BadRequest, "{bad:?}");
    }
    let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
    c.push_schema(&schema).unwrap();
    c.mutate(
        &Mutation::new().insert("t", json!({"s": "-5"})).build(),
        None,
    )
    .await
    .unwrap();
    c.migrate_schema(&change, false).unwrap();
    assert_eq!(c.collect_all("t")[0]["s"], json!("-5"));
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_set_default_advances_the_auto_increment_counter() {
    let schema = |numbered: bool| -> SchemaDef {
        let mut table = json!({"fields": {"name": {"type": "string"}}, "indexes": []});
        if numbered {
            table["fields"]["no"] = json!({"type": "int64"});
            table["autoIncrementField"] = json!("no");
        }
        serde_json::from_value(json!({"tables": {"docs": table}})).expect("schema parses")
    };
    for (dry_run, rename, expected) in [
        (false, false, "41"),
        (true, false, "2"),
        (false, true, "41"),
    ] {
        let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
        c.push_schema(&schema(false)).unwrap();
        c.mutate(
            &Mutation::new().insert("docs", json!({"name": "a"})).build(),
            None,
        )
        .await
        .unwrap();
        c.push_schema(&schema(true)).unwrap();
        c.mutate(
            &Mutation::new()
                .insert("docs", json!({"name": "seed"}))
                .build(),
            None,
        )
        .await
        .unwrap();
        let mut directives = vec![crate::wire::admin::Directive::SetDefault {
            table: "docs".into(),
            field: "no".into(),
            value: json!("40"),
        }];
        if rename {
            directives.push(crate::wire::admin::Directive::RenameField {
                table: "docs".into(),
                from: "no".into(),
                to: "num".into(),
            });
        }
        c.migrate_schema(&directives, dry_run).unwrap();
        c.mutate(
            &Mutation::new().insert("docs", json!({"name": "b"})).build(),
            None,
        )
        .await
        .unwrap();
        let docs = c.collect_all("docs");
        let inserted = docs.iter().find(|d| d["name"] == "b").expect("second doc");
        let field = if rename { "num" } else { "no" };
        assert_eq!(
            inserted[field], expected,
            "dry_run = {dry_run}, rename = {rename}"
        );
    }
}

#[cfg(feature = "admin")]
#[tokio::test]
async fn migrate_set_default_refuses_a_counter_value_with_no_successor() {
    let schema = |numbered: bool| -> SchemaDef {
        let mut table = json!({"fields": {"name": {"type": "string"}}, "indexes": []});
        if numbered {
            table["fields"]["no"] = json!({"type": "int64"});
            table["autoIncrementField"] = json!("no");
        }
        serde_json::from_value(json!({"tables": {"docs": table}})).expect("schema parses")
    };
    for dry_run in [true, false] {
        let mut c = InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default());
        c.push_schema(&schema(false)).unwrap();
        c.mutate(
            &Mutation::new().insert("docs", json!({"name": "a"})).build(),
            None,
        )
        .await
        .unwrap();
        c.push_schema(&schema(true)).unwrap();
        let directives = vec![crate::wire::admin::Directive::SetDefault {
            table: "docs".into(),
            field: "no".into(),
            value: json!("9223372036854775807"),
        }];
        let err = c.migrate_schema(&directives, dry_run).unwrap_err();
        assert!(
            err.to_string()
                .contains("setDefault on 'docs.no' leaves a value"),
            "{err}"
        );
        assert!(c.collect_all("docs")[0].get("no").is_none());
    }
}
