#![allow(clippy::unwrap_used)]
#![cfg(feature = "in_memory")]
use par_rt_db_client::in_memory::InMemoryRtDbClientOptions;
use par_rt_db_client::schema::Table;
use par_rt_db_client::{
    ErrorCode, FieldType, InMemoryRtDbClient, Mutation, SchemaBuilderExt, SchemaDef, Transaction,
};
use serde_json::{Value, json};

fn client() -> InMemoryRtDbClient {
    client_with(InMemoryRtDbClientOptions::default())
}
fn client_with(options: InMemoryRtDbClientOptions) -> InMemoryRtDbClient {
    let mut c = InMemoryRtDbClient::new(options);
    let schema = SchemaDef::builder()
        .table(
            "t",
            Table::new()
                .field("a", FieldType::Number)
                .field("b", FieldType::Number),
        )
        .build();
    c.push_schema(&schema).unwrap();
    c
}
fn insert(doc: Value) -> Transaction {
    Mutation::new().insert("t", doc).build()
}

#[tokio::test]
async fn rev_empty_key_means_no_key() {
    // The default RNG is constant, so ids are distinct only if the clock moves.
    let clock = std::sync::atomic::AtomicI64::new(1);
    let mut c = client_with(
        InMemoryRtDbClientOptions::default()
            .now(move || clock.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
    );
    c.mutate(&insert(json!({"a":1,"b":1})), Some(""))
        .await
        .unwrap();
    c.mutate(&insert(json!({"a":2,"b":2})), Some(""))
        .await
        .unwrap();
    assert_eq!(c.collect_all("t").len(), 2);
}

#[tokio::test]
async fn rev_key_order_does_not_change_the_fingerprint() {
    let mut c = client();
    let x: Value = serde_json::from_str(r#"{"a":1,"b":2}"#).unwrap();
    let y: Value = serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap();
    c.mutate(&insert(x), Some("k")).await.unwrap();
    c.mutate(&insert(y), Some("k")).await.unwrap();
}

#[tokio::test]
async fn rev_integral_float_replays() {
    let mut c = client();
    c.mutate(&insert(json!({"a":1,"b":2})), Some("k"))
        .await
        .unwrap();
    c.mutate(&insert(json!({"a":1.0,"b":2.0})), Some("k"))
        .await
        .unwrap();
    assert_eq!(c.collect_all("t").len(), 1);
}

#[tokio::test]
async fn rev_oversize_key_is_bad_request() {
    let mut c = client();
    let key = "k".repeat(257);
    let err = c
        .mutate(&insert(json!({"a":1,"b":1})), Some(&key))
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::BadRequest);
}

#[tokio::test]
async fn rev_static_caps_run_before_the_key_lookup() {
    let mut c = client();
    c.mutate(&insert(json!({"a":1,"b":1})), Some("k"))
        .await
        .unwrap();
    let mut m = Mutation::new();
    for _ in 0..2000 {
        m = m.delete("t", "x");
    }
    let err = c.mutate(&m.build(), Some("k")).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::BadRequest);
}
