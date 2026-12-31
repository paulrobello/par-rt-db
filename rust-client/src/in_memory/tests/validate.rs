use super::*;

// ---- validate_doc --------------------------------------------------

#[test]
fn validate_doc_rejects_unknown_field() {
    let schema = test_schema();
    let bad = json!({"name": "a", "status": "todo", "order": 1, "bogus": 9});
    let err = validate_doc(items_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("bogus"), "got: {}", err.message);
}

#[test]
fn validate_doc_rejects_reserved_field() {
    let schema = test_schema();
    let bad = json!({"name": "a", "status": "todo", "order": 1, "_id": "x"});
    let err = validate_doc(items_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("_id"), "got: {}", err.message);
}

#[test]
fn validate_doc_rejects_wrong_field_type() {
    // The "invalid field type on a doc is rejected" case from the brief.
    let schema = test_schema();
    let bad = json!({"name": 42, "status": "todo", "order": 1});
    let err = validate_doc(items_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("name"), "got: {}", err.message);
}

#[test]
fn validate_doc_rejects_missing_required_field() {
    let schema = test_schema();
    let bad = json!({"name": "a", "order": 1}); // missing required "status"
    let err = validate_doc(items_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("status"), "got: {}", err.message);
}

#[test]
fn validate_doc_accepts_a_valid_doc_with_optional_absent() {
    let schema = test_schema();
    let good = json!({"name": "a", "status": "todo", "order": 1});
    validate_doc(items_table(&schema), &good).expect("valid doc");
}

#[test]
fn validate_doc_accepts_an_optional_field_set_to_null() {
    // `note` is `Optional<String>`; null is accepted at the doc level
    // because Optional accepts null. `strip_unset_optionals` is what
    // converts it to "absent" for storage.
    let schema = test_schema();
    let good = json!({"name": "a", "status": "todo", "order": 1, "note": null});
    validate_doc(items_table(&schema), &good).expect("valid doc");
}

// ---- strip_unset_optionals ----------------------------------------

#[test]
fn strip_unset_optionals_drops_null_optional_string() {
    // `note: Optional<String>` set to null → key is stripped (the inner
    // String doesn't accept null, so this is "unset").
    let schema = test_schema();
    let doc = json!({"name": "a", "status": "todo", "order": 1, "note": null});
    let stripped = strip_unset_optionals(items_table(&schema), &doc);
    assert_eq!(stripped, json!({"name": "a", "status": "todo", "order": 1}));
}

#[test]
fn strip_unset_optionals_keeps_null_for_optional_that_accepts_null() {
    // `Optional<Null>` does accept null as its inner value, so the key is
    // preserved.
    let schema = Schema::builder()
        .table(
            "t",
            Table::new().field("x", FieldType::optional(FieldType::Null)),
        )
        .build();
    let table = schema.tables.get("t").expect("table present");
    let doc = json!({"x": null});
    let stripped = strip_unset_optionals(table, &doc);
    assert_eq!(stripped, json!({"x": null}));
}

// ---- id/format helpers --------------------------------------------

#[test]
fn is_hex_id_checks_32_lowercase_hex_chars() {
    assert!(is_hex_id(&json!("0123456789abcdef0123456789abcdef")));
    assert!(!is_hex_id(&json!("0123456789ABCDEF0123456789ABCDEF"))); // uppercase
    assert!(!is_hex_id(&json!("0123456789abcdef"))); // too short
    assert!(!is_hex_id(&json!(42)));
    assert!(!is_hex_id(&json!(null)));
}

#[test]
fn is_int64_string_accepts_i64_range_only() {
    assert!(is_int64_string(&json!("0")));
    assert!(is_int64_string(&json!("-1")));
    assert!(is_int64_string(&json!("9223372036854775807"))); // i64::MAX
    assert!(is_int64_string(&json!("-9223372036854775808"))); // i64::MIN
    // Out of i64 range:
    assert!(!is_int64_string(&json!("9223372036854775808")));
    assert!(!is_int64_string(&json!("-9223372036854775809")));
    // Bad shape:
    assert!(!is_int64_string(&json!("1.5")));
    assert!(!is_int64_string(&json!("-")));
    assert!(!is_int64_string(&json!("")));
    assert!(!is_int64_string(&json!(42)));
}

#[test]
fn is_int64_string_rejects_non_canonical_spellings() {
    // RT-052: only the canonical decimal spelling is a valid int64 wire value.
    for bad in [
        "+5", "+0", "005", "00", "-0", "-00", "-05", " 5", "5 ", "\t5", "5\n",
    ] {
        assert!(!is_int64_string(&json!(bad)), "{bad:?} must be rejected");
    }
    for good in [
        "0",
        "5",
        "-5",
        "9223372036854775807",
        "-9223372036854775808",
    ] {
        assert!(is_int64_string(&json!(good)), "{good:?} must be accepted");
    }
}

#[test]
fn validate_value_int64_is_strict_inside_compound_shapes() {
    let ty = FieldType::optional(FieldType::array(FieldType::Int64));
    assert!(validate_value(&ty, &json!(["0", "-5"])));
    assert!(!validate_value(&ty, &json!(["+5"])));
    assert!(!validate_value(&ty, &json!(["-0"])));
}

#[tokio::test]
async fn int64_writes_reject_non_canonical_and_keep_canonical_unchanged() {
    let schema = Schema::builder()
        .table(
            "counters",
            Table::new()
                .field("n", FieldType::Int64)
                .index("by_n", &["n"]),
        )
        .build();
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
    c.push_schema(&schema).unwrap();
    for bad in ["+5", "005", "-0", " 5"] {
        let err = c
            .mutate(
                &Mutation::new()
                    .insert("counters", json!({"n": bad}))
                    .build(),
                None,
            )
            .await
            .expect_err("non-canonical int64 insert must fail");
        assert_eq!(err.code, ErrorCode::SchemaViolation, "{bad:?}");
    }
    for good in [
        "0",
        "5",
        "-5",
        "9223372036854775807",
        "-9223372036854775808",
    ] {
        c.mutate(
            &Mutation::new()
                .insert("counters", json!({"n": good}))
                .build(),
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("{good:?} must be accepted: {e:?}"));
    }
    let mut stored: Vec<String> = c
        .collect_all("counters")
        .iter()
        .map(|d| d["n"].as_str().expect("n is a string").to_string())
        .collect();
    stored.sort();
    let mut want = vec![
        "0".to_string(),
        "5".to_string(),
        "-5".to_string(),
        "9223372036854775807".to_string(),
        "-9223372036854775808".to_string(),
    ];
    want.sort();
    assert_eq!(stored, want);
}

// ---- RT-066: unknown keys on scalar field types --------------------

#[test]
fn scalar_field_types_reject_unknown_keys() {
    for tag in [
        "string", "number", "boolean", "null", "int64", "bytes", "any",
    ] {
        let err = serde_json::from_value::<FieldType>(json!({"type": tag, "optional": true}))
            .expect_err("scalar with an extra key must not parse");
        assert!(
            err.to_string().contains("optional"),
            "{tag}: error must name the key: {err}"
        );
        serde_json::from_value::<FieldType>(json!({"type": tag}))
            .unwrap_or_else(|e| panic!("bare {tag} must parse: {e}"));
    }
}

#[test]
fn scalar_unknown_key_is_rejected_inside_compound_shapes() {
    let bad = json!({"type": "int64", "min": 1});
    for wrapped in [
        json!({"type": "optional", "inner": bad}),
        json!({"type": "array", "element": bad}),
        json!({"type": "record", "value": bad}),
        json!({"type": "union", "variants": [{"type": "string"}, bad]}),
        json!({"type": "object", "fields": {"x": bad}}),
    ] {
        assert!(
            serde_json::from_value::<FieldType>(wrapped.clone()).is_err(),
            "{wrapped} must be rejected"
        );
    }
    // Compound shapes keep their own keys.
    for ok in [
        json!({"type": "optional", "inner": {"type": "int64"}}),
        json!({"type": "array", "element": {"type": "string"}}),
        json!({"type": "id", "table": "t", "onDelete": "cascade"}),
        json!({"type": "literal", "value": "a"}),
        json!({"type": "vector", "dimensions": 3}),
        json!({"type": "union", "variants": [{"type": "string"}, {"type": "null"}]}),
        json!({"type": "object", "fields": {"x": {"type": "number"}}}),
    ] {
        serde_json::from_value::<FieldType>(ok.clone())
            .unwrap_or_else(|e| panic!("{ok} must still parse: {e}"));
    }
}

#[test]
fn schema_with_a_scalar_unknown_key_does_not_parse() {
    let err = serde_json::from_value::<SchemaDef>(json!({
        "tables": {"t": {"fields": {"n": {"type": "int64", "optional": true}}, "indexes": []}}
    }))
    .expect_err("a pushed schema carrying a scalar unknown key must be rejected");
    assert!(err.to_string().contains("optional"), "{err}");
}

#[test]
fn is_base64_string_matches_the_ts_regex() {
    assert!(is_base64_string(&json!("")));
    assert!(is_base64_string(&json!("ABCD")));
    assert!(is_base64_string(&json!("ABC=")));
    assert!(is_base64_string(&json!("AB==")));
    assert!(is_base64_string(&json!("YWJjZA=="))); // "abcd"
    // Length not a multiple of 4:
    assert!(!is_base64_string(&json!("ABC")));
    // Too much padding:
    assert!(!is_base64_string(&json!("A===")));
    // Bad body char:
    assert!(!is_base64_string(&json!("ABC!")));
    assert!(!is_base64_string(&json!(42)));
}

#[test]
fn validate_value_handles_each_field_type_variant() {
    // A sanity sweep over the variants; full per-variant coverage lives in
    // the schema tests. Here we just confirm routing works.
    assert!(validate_value(&FieldType::String, &json!("hi")));
    assert!(!validate_value(&FieldType::String, &json!(2)));
    assert!(validate_value(&FieldType::Number, &json!(2.5)));
    assert!(validate_value(&FieldType::Boolean, &json!(true)));
    assert!(validate_value(&FieldType::Null, &json!(null)));
    assert!(validate_value(&FieldType::Any, &json!(null)));
    assert!(validate_value(
        &FieldType::Id {
            table: "x".into(),
            on_delete: None,
        },
        &json!("0123456789abcdef0123456789abcdef")
    ));
    assert!(validate_value(
        &FieldType::Literal { value: json!("a") },
        &json!("a")
    ));
    assert!(validate_value(
        &FieldType::Optional {
            inner: Box::new(FieldType::String)
        },
        &json!(null)
    ));
    assert!(validate_value(
        &FieldType::Union {
            variants: vec![FieldType::String, FieldType::Number]
        },
        &json!(2)
    ));
    assert!(validate_value(
        &FieldType::Array {
            element: Box::new(FieldType::Number)
        },
        &json!([1, 2, 3])
    ));
    assert!(validate_value(&FieldType::Int64, &json!("42")));
    assert!(validate_value(&FieldType::Bytes, &json!("YWJjZA==")));
    assert!(validate_value(
        &FieldType::Vector { dimensions: 3 },
        &json!([1.0, 2.0, 3.0])
    ));
}

#[test]
fn canonical_is_key_order_independent() {
    // serde_json's default BTreeMap-backed Map serializes with sorted keys,
    // so canonical(a) == canonical(b) even when the source maps had
    // different insertion order.
    let a = json!({"b": 1, "a": 2});
    let b = json!({"a": 2, "b": 1});
    assert_eq!(canonical(&a), canonical(&b));
}

// ---- mutate: step helpers ----------------------------------------

#[test]
fn apply_patch_merges_fields_and_re_validates_whole_doc() {
    let schema = test_schema();
    let table = items_table(&schema);
    let doc = json!({"name": "a", "status": "todo", "order": 1});
    let fields = json!({"order": 9}).as_object().unwrap().clone();
    let merged = apply_patch(table, &doc, &fields, 0).expect("patch ok");
    assert_eq!(merged["order"], 9);
    assert_eq!(merged["name"], "a", "non-patched fields preserved");
}

#[test]
fn apply_patch_null_on_optional_inner_that_rejects_null_deletes_key() {
    // `note: Optional<String>` + null → key is removed (mirrors
    // strip_unset_optionals' single-representation rule).
    let schema = test_schema();
    let table = items_table(&schema);
    let doc = json!({"name": "a", "status": "todo", "order": 1, "note": "hi"});
    let fields = json!({"note": null}).as_object().unwrap().clone();
    let merged = apply_patch(table, &doc, &fields, 0).expect("patch ok");
    assert!(merged.get("note").is_none(), "note key stripped: {merged}");
}

#[test]
fn apply_patch_rejects_unknown_field() {
    let schema = test_schema();
    let table = items_table(&schema);
    let doc = json!({"name": "a", "status": "todo", "order": 1});
    let fields = json!({"bogus": 1}).as_object().unwrap().clone();
    let err = apply_patch(table, &doc, &fields, 0).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("bogus"));
}

// ---- RT-012: NUL (U+0000) + float4-range vector guards ------------

/// The six RT-012 corpus cases' schema: a string field, an optional any
/// field, and an optional 3-dimensional vector field, with a btree and a
/// search index on the string.
fn nul_corpus_schema() -> SchemaDef {
    Schema::builder()
        .table(
            "d",
            Table::new()
                .field("s", FieldType::String)
                .field("e", FieldType::optional(FieldType::Any))
                .field(
                    "v",
                    FieldType::optional(FieldType::Vector { dimensions: 3 }),
                )
                .index("by_s", &["s"])
                .search_index("fts", &["s"], None),
        )
        .build()
}

fn d_table(schema: &SchemaDef) -> &TableDef {
    schema.tables.get("d").expect("d table present")
}

#[test]
fn validate_doc_rejects_nul_in_doc_string() {
    let schema = nul_corpus_schema();
    let bad = json!({"s": "a\u{0000}b"});
    let err = validate_doc(d_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("NUL"), "got: {}", err.message);
}

#[test]
fn validate_doc_rejects_nul_in_nested_key() {
    let schema = nul_corpus_schema();
    let bad = json!({"s": "ok", "e": {"k\u{0000}": 1}});
    let err = validate_doc(d_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(err.message.contains("NUL"), "got: {}", err.message);
}

#[test]
fn validate_doc_rejects_vector_component_beyond_float4() {
    let schema = nul_corpus_schema();
    let bad = json!({"s": "ok", "v": [1.0, 2.0, 1e308]});
    let err = validate_doc(d_table(&schema), &bad).unwrap_err();
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert!(
        err.message.contains("invalid value"),
        "got: {}",
        err.message
    );
}

#[test]
fn validate_doc_accepts_vector_component_at_3e38() {
    let schema = nul_corpus_schema();
    let good = json!({"s": "ok", "v": [1.0, 2.0, 3.0e38]});
    validate_doc(d_table(&schema), &good).expect("3.0e38 is inside the float4 range");
}

#[test]
fn a_number_literal_compares_by_value() {
    let literal = FieldType::Literal { value: json!(5) };
    assert!(validate_value(&literal, &json!(5.0)));
    assert!(!validate_value(&literal, &json!(2)));
    let one = FieldType::Literal { value: json!(1) };
    assert!(!validate_value(&one, &json!(true)));
}
