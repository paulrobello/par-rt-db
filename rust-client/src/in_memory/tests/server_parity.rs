//! Adversarial round 1: rules the server enforces that this engine mirrors.
use super::*;
use crate::query::HybridSearchOpts;
use crate::schema::DistanceMetric;
use crate::schema::TableBuilder;
use crate::wire::ScheduleWhen;

fn client(table: TableBuilder) -> InMemoryRtDbClient {
    let mut c =
        InMemoryRtDbClient::new(InMemoryRtDbClientOptions::default().now(|| 1_700_000_000_000));
    c.push_schema(&Schema::builder().table("t", table).build())
        .expect("schema");
    c
}

async fn insert(c: &mut InMemoryRtDbClient, doc: Value) {
    c.mutate(&Mutation::new().insert("t", doc).build(), None)
        .await
        .expect("insert");
}

fn docs_table() -> TableBuilder {
    Table::new()
        .field("v", FieldType::vector(3))
        .field("s", FieldType::String)
        .vector_index("by_v", "v", 3, &[], DistanceMetric::Cosine)
        .search_index("by_s", &["s"], None)
}

fn refused(c: &InMemoryRtDbClient, q: &Query, message: &str) {
    let err = c.run_query(q).expect_err(message);
    assert_eq!(
        (err.code, err.message.as_str()),
        (ErrorCode::BadRequest, message)
    );
}

#[tokio::test]
async fn distinct_over_int64_orders_as_numbers() {
    let mut c = client(
        Table::new()
            .field("i", FieldType::Int64)
            .index("by_i", &["i"]),
    );
    for i in ["10", "9", "-1", "100", "2"] {
        insert(&mut c, json!({ "i": i })).await;
    }
    let q = TableQuery::new("t").with_index("by_i", &[]).distinct();
    let got = c.run_query(&q).expect("distinct");
    assert_eq!(got, json!(["-1", "2", "9", "10", "100"]));
}

#[test]
fn a_vector_index_is_not_a_btree_index() {
    let c = client(docs_table());
    let message = "index by_v is a vector index; use vectorSearch";
    let mut q = TableQuery::new("t").with_index("by_v", &[]).collect();
    refused(&c, &q, message);
    q.count = true;
    refused(&c, &q, message);
    q.count = false;
    q.eq = vec![json!("x")];
    refused(&c, &q, message);
}

#[test]
fn hybrid_search_checks_its_text_as_search_does() {
    let c = client(docs_table());
    let hybrid = |text: &str| {
        TableQuery::new("t")
            .hybrid_search(text, vec![1.0, 0.0, 0.0], 5, HybridSearchOpts::default())
            .collect()
    };
    for (text, message) in [
        (" ".to_string(), "hybridSearch query text must not be empty"),
        (
            "a".repeat(4097),
            "hybridSearch query text must be at most 4096 bytes",
        ),
        (
            "a\0".to_string(),
            "hybridSearch query text must not contain NUL (U+0000)",
        ),
    ] {
        refused(&c, &hybrid(&text), message);
    }
    c.run_query(&hybrid(&"a".repeat(4096))).expect("at the cap");
}

#[tokio::test]
async fn any_and_union_fields_compare_by_json_kind() {
    let mut c = client(Table::new().field("x", FieldType::Any));
    for x in [json!(5), json!("5"), json!(true)] {
        insert(&mut c, json!({ "x": x })).await;
    }
    let found = |filter: FilterExpr| -> Vec<Value> {
        let docs = c
            .run_query(&TableQuery::new("t").filter(filter).collect())
            .expect("query");
        docs.as_array()
            .expect("array")
            .iter()
            .map(|d| d["x"].clone())
            .collect()
    };
    let field = || "x".to_string();
    assert_eq!(
        found(FilterExpr::Eq {
            field: field(),
            value: json!("5")
        }),
        [json!("5")]
    );
    assert_eq!(
        found(FilterExpr::In {
            field: field(),
            values: vec![json!(5.0)]
        }),
        [json!(5)]
    );
    assert_eq!(
        found(FilterExpr::Neq {
            field: field(),
            value: json!("true")
        })
        .len(),
        3
    );
}

#[test]
fn a_filter_binds_at_most_60000_values() {
    let c = client(Table::new().field("s", FieldType::String));
    let filter = |extra: usize| {
        let list = |n: usize| FilterExpr::In {
            field: "s".to_string(),
            values: vec![json!("a"); n],
        };
        let mut exprs = vec![list(1000); 59];
        exprs.push(list(999));
        exprs.push(FilterExpr::Eq {
            field: "s".to_string(),
            value: json!("a"),
        });
        exprs.extend(vec![list(1); extra]);
        TableQuery::new("t")
            .filter(FilterExpr::Or { exprs })
            .collect()
    };
    c.run_query(&filter(0)).expect("at the cap");
    refused(&c, &filter(1), "filter: at most 60000 values in total");
}

#[tokio::test]
async fn int64_ttl_default_is_a_saturating_decimal_string() {
    for (duration, expected) in [(1000, "1700000001000"), (i64::MAX, "9223372036854775807")] {
        let mut c = client(
            Table::new()
                .field("e", FieldType::Int64)
                .index("by_e", &["e"])
                .ttl("e", Some(duration)),
        );
        insert(&mut c, json!({})).await;
        let docs = c.run_query(&TableQuery::new("t").collect()).expect("query");
        assert_eq!(docs[0]["e"], json!(expected));
    }
    // A number field keeps a number, and the reaper reads the int64 string.
    let mut c = client(
        Table::new()
            .field("e", FieldType::Int64)
            .index("by_e", &["e"])
            .ttl("e", Some(1000)),
    );
    insert(&mut c, json!({})).await;
    assert_eq!(c.tick(Some(1_700_000_001_000)), 0);
    assert_eq!(c.tick(Some(1_700_000_001_001)), 1);
}

#[tokio::test]
async fn soft_delete_cannot_be_dropped_over_deleted_rows() {
    let with = || Table::new().field("s", FieldType::String).soft_delete();
    let without = Schema::builder()
        .table("t", Table::new().field("s", FieldType::String))
        .build();
    client(with())
        .push_schema(&without)
        .expect("no deleted rows");

    let mut c = client(with());
    insert(&mut c, json!({ "s": "a" })).await;
    let docs = c.run_query(&TableQuery::new("t").collect()).expect("query");
    let id = docs[0]["_id"].as_str().expect("id").to_string();
    c.mutate(&Mutation::new().delete("t", &id).build(), None)
        .await
        .expect("delete");
    let err = c.push_schema(&without).expect_err("deleted rows");
    assert_eq!(err.code, ErrorCode::SchemaViolation);
    assert_eq!(
        err.message,
        "cannot remove softDelete from table 't': it holds deleted rows, which would become \
         visible again; undelete them, or let the ttl reaper remove them"
    );
}

#[test]
fn a_huge_after_ms_saturates() {
    let mut c = client(Table::new().field("s", FieldType::String));
    let txn = Mutation::new().insert("t", json!({ "s": "a" })).build();
    c.schedule(txn, ScheduleWhen::AfterMs { ms: i64::MAX }, false)
        .expect("schedule");
    assert_eq!(c.list_schedules()[0].due_at, i64::MAX);
}
