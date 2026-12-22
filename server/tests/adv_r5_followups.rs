// Round-5 follow-up regression tests (restore-path required-field validation).

use std::net::SocketAddr;

use crate::common::{admin_get, admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use serde_json::{Value, json};

struct Harness {
    addr: SocketAddr,
    name: String,
    _db: crate::common::TestDb,
}

async fn split(resp: reqwest::Response) -> (StatusCode, Value) {
    let status = resp.status();
    (status, resp.json().await.unwrap_or(Value::Null))
}

async fn harness(schema: Value) -> Harness {
    let addr = spawn_app(test_state().await).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    let db = wrap_test_db(name.clone());
    let resp = admin_post(addr, "/admin/create-db", json!({ "name": name })).await;
    assert_eq!(resp.status(), StatusCode::OK, "create-db");
    let h = Harness {
        addr,
        name,
        _db: db,
    };
    h.push(schema).await;
    h
}

impl Harness {
    async fn push(&self, schema: Value) {
        let (status, body) = split(
            admin_post(
                self.addr,
                "/admin/push-schema",
                json!({ "db": self.name, "schema": schema }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "push-schema: {body}");
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        split(admin_post(self.addr, &format!("/admin/db/{}/{path}", self.name), body).await).await
    }

    async fn restore(&self, version: i64) -> (StatusCode, Value) {
        self.post(
            "schema/restore",
            json!({ "version": version, "confirm": self.name }),
        )
        .await
    }

    async fn insert(&self, doc: Value) {
        let (status, body) = self
            .post(
                "mutate",
                json!({ "txn": { "steps": [{ "op": "insert", "table": "t", "doc": doc }] } }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "insert: {body}");
    }

    async fn latest_schema_version(&self) -> i64 {
        let body: Value = admin_get(
            self.addr,
            &format!("/admin/db/{}/schema/history", self.name),
        )
        .await
        .json()
        .await
        .expect("history json");
        body["entries"][0]["version"].as_i64().expect("version")
    }

    async fn live_schema(&self) -> Value {
        admin_get(self.addr, &format!("/admin/dbs/{}/schema", self.name))
            .await
            .json()
            .await
            .expect("schema json")
    }
}

fn base() -> Value {
    json!({ "tables": { "t": { "fields": { "a": { "type": "string" } } } } })
}

#[tokio::test]
async fn restore_of_required_field_over_rows_lacking_it_is_rejected_and_nothing_applies() {
    let h = harness(base()).await;
    let v_base = h.latest_schema_version().await;
    let mut required = base();
    required["tables"]["t"]["fields"]["b"] = json!({ "type": "string" });
    required["tables"]["t"]["indexes"] = json!([{ "name": "by_b", "fields": ["b"] }]);
    h.push(required).await;
    let v_required = h.latest_schema_version().await;

    let (status, body) = h.restore(v_base).await;
    assert_eq!(status, StatusCode::OK, "restore to base: {body}");
    h.insert(json!({ "a": "x" })).await;

    // Re-adding the removed field.
    let before = h.latest_schema_version().await;
    let (status, body) = h.restore(v_required).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["code"], "SCHEMA_VIOLATION", "{body}");
    let live = h.live_schema().await;
    assert!(live["tables"]["t"]["fields"].get("b").is_none(), "{live}");
    assert_eq!(h.latest_schema_version().await, before, "no history row");
    h.insert(json!({ "a": "y" })).await;

    // Tightening an optional field back to required.
    let mut optional = base();
    optional["tables"]["t"]["fields"]["b"] =
        json!({ "type": "optional", "inner": { "type": "string" } });
    h.push(optional).await;
    let before = h.latest_schema_version().await;
    let (status, body) = h.restore(v_required).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["code"], "SCHEMA_VIOLATION", "{body}");
    let live = h.live_schema().await;
    assert_eq!(
        live["tables"]["t"]["fields"]["b"]["type"], "optional",
        "{live}"
    );
    assert_eq!(h.latest_schema_version().await, before, "no history row");
}

#[tokio::test]
async fn restore_of_required_ttl_field_with_default_applies_and_backfills() {
    let h = harness(base()).await;
    let v_base = h.latest_schema_version().await;
    let mut expiring = base();
    expiring["tables"]["t"]["fields"]["exp"] = json!({ "type": "number" });
    expiring["tables"]["t"]["indexes"] = json!([{ "name": "by_exp", "fields": ["exp"] }]);
    expiring["tables"]["t"]["ttl"] = json!({ "field": "exp", "defaultDurationMs": 86_400_000 });
    h.push(expiring).await;
    let v_expiring = h.latest_schema_version().await;

    let (status, body) = h.restore(v_base).await;
    assert_eq!(status, StatusCode::OK, "restore to base: {body}");
    h.insert(json!({ "a": "x" })).await;

    let (status, body) = h.restore(v_expiring).await;
    assert_eq!(status, StatusCode::OK, "required + ttl default: {body}");
    let (status, body) = h.post("query", json!({ "query": { "table": "t" } })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["result"][0]["exp"].is_number(), "backfilled: {body}");
}

#[tokio::test]
async fn restore_without_requiredness_change_still_applies_over_existing_rows() {
    let h = harness(base()).await;
    let v_base = h.latest_schema_version().await;
    h.insert(json!({ "a": "x" })).await;
    let mut wider = base();
    wider["tables"]["u"] = json!({ "fields": { "a": { "type": "string" } } });
    h.push(wider).await;

    let (status, body) = h.restore(v_base).await;
    assert_eq!(status, StatusCode::OK, "restore: {body}");
    let live = h.live_schema().await;
    assert!(live["tables"].get("u").is_none(), "{live}");
}
