//! Adversarial round 1: rules the server enforces that this engine mirrors.
use super::*;
use crate::schema::TableBuilder;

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
