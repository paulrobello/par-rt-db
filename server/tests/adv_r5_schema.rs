//! Round-5 adversarial fix-train regression tests (schema area).
//!
//! RT-190 restore-dropped tables stay in token allowlists, RT-239 a required
//! field added over existing rows, RT-267 schedules naming undeclared tables,
//! IMP-062 unknown restore-schema body fields, RT-221/RT-268 webhooks left
//! pointing at renamed or dropped tables.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::common::{
    admin_get, admin_post, spawn_app, test_state, test_state_with_webhooks, wrap_test_db,
};
use reqwest::StatusCode;
use serde_json::{Value, json};

/// A bare database, schema-pushed over the admin HTTP surface.
struct Harness {
    addr: SocketAddr,
    name: String,
    state: Arc<rtdb_server::AppState>,
    _db: crate::common::TestDb,
}

async fn harness_on(state: Arc<rtdb_server::AppState>, schema: Value) -> Harness {
    let addr = spawn_app(state.clone()).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    let db = wrap_test_db(name.clone());
    let resp = admin_post(addr, "/admin/create-db", json!({ "name": name })).await;
    assert_eq!(resp.status(), StatusCode::OK, "create-db");
    let h = Harness {
        addr,
        name,
        state,
        _db: db,
    };
    let (status, body) = h.push(schema).await;
    assert_eq!(status, StatusCode::OK, "push-schema: {body}");
    h
}

async fn harness(schema: Value) -> Harness {
    harness_on(test_state().await, schema).await
}

async fn split(resp: reqwest::Response) -> (StatusCode, Value) {
    let status = resp.status();
    (status, resp.json().await.unwrap_or(Value::Null))
}

impl Harness {
    async fn push(&self, schema: Value) -> (StatusCode, Value) {
        split(
            admin_post(
                self.addr,
                "/admin/push-schema",
                json!({ "db": self.name, "schema": schema }),
            )
            .await,
        )
        .await
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        split(admin_post(self.addr, &format!("/admin/db/{}/{path}", self.name), body).await).await
    }

    async fn mutate(&self, step: Value) -> Value {
        let (status, body) = self
            .post("mutate", json!({ "txn": { "steps": [step] } }))
            .await;
        assert_eq!(status, StatusCode::OK, "mutate: {body}");
        body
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

    async fn mint(&self, tables: Value) -> (String, String) {
        let (status, body) = split(
            admin_post(
                self.addr,
                "/admin/mint-token",
                json!({ "db": self.name, "name": "scoped", "tables": tables }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "mint: {body}");
        (
            body["tokenId"].as_str().expect("tokenId").to_string(),
            body["token"].as_str().expect("token").to_string(),
        )
    }

    async fn token_row(&self, id: &str) -> (bool, Option<Vec<String>>) {
        sqlx::query_as("SELECT revoked, tables FROM rtdb_auth.machine_tokens WHERE id = $1")
            .bind(id)
            .fetch_one(&self.state.pool)
            .await
            .expect("token row")
    }

    async fn query_as(&self, token: &str, table: &str) -> StatusCode {
        reqwest::Client::new()
            .post(format!("http://{}/api/query", self.addr))
            .header("Authorization", format!("Bearer {token}"))
            .json(&json!({ "db": self.name, "query": { "table": table } }))
            .send()
            .await
            .expect("send query")
            .status()
    }

    async fn webhook(&self, table: &str) -> i64 {
        let (status, body) = self
            .post(
                "webhooks",
                json!({ "url": "http://example.com/hook", "table": table, "events": ["insert"] }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "create webhook: {body}");
        body["id"].as_i64().expect("webhook id")
    }

    async fn webhook_row(&self, id: i64) -> (Option<String>, bool) {
        sqlx::query_as("SELECT tbl, enabled FROM rtdb.webhooks WHERE id = $1")
            .bind(id)
            .fetch_one(&self.state.pool)
            .await
            .expect("webhook row")
    }

    async fn deliveries(&self, id: i64) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM rtdb.webhook_deliveries WHERE webhook_id = $1")
            .bind(id)
            .fetch_one(&self.state.pool)
            .await
            .expect("count deliveries")
    }
}

fn tables(names: &[&str]) -> Value {
    let tables: serde_json::Map<String, Value> = names
        .iter()
        .map(|n| {
            (
                n.to_string(),
                json!({ "fields": { "a": { "type": "string" } } }),
            )
        })
        .collect();
    json!({ "tables": tables })
}

#[tokio::test]
async fn rt190_restore_drop_prunes_and_revokes_scoped_token_allowlists() {
    let h = harness(tables(&["keep"])).await;
    let without_secret = h.latest_schema_version().await;
    let (status, body) = h.push(tables(&["keep", "secret"])).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (both_id, both) = h.mint(json!(["keep", "secret"])).await;
    let (only_id, only) = h.mint(json!(["secret"])).await;

    let (status, body) = h
        .post(
            "schema/restore",
            json!({ "version": without_secret, "confirm": h.name }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "restore: {body}");

    assert_eq!(
        h.token_row(&both_id).await,
        (false, Some(vec!["keep".to_string()]))
    );
    assert!(h.token_row(&only_id).await.0, "emptied allowlist revokes");

    let (status, body) = h.push(tables(&["keep", "secret"])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(h.query_as(&both, "secret").await, StatusCode::FORBIDDEN);
    assert_eq!(h.query_as(&both, "keep").await, StatusCode::OK);
    let status = h.query_as(&only, "secret").await;
    assert!(
        status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN,
        "revoked token must not read the re-created table: {status}"
    );
}

#[tokio::test]
async fn rt239_required_field_over_existing_rows_is_rejected_and_nothing_applies() {
    let h = harness(tables(&["t", "empty"])).await;
    let inserted = h
        .mutate(json!({ "op": "insert", "table": "t", "doc": { "a": "x" } }))
        .await;
    let id = inserted["results"][0]["id"].clone();

    let mut widened = tables(&["t", "empty", "fresh"]);
    widened["tables"]["t"]["fields"]["b"] = json!({ "type": "string" });
    let (status, body) = h.push(widened).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["code"], "SCHEMA_VIOLATION", "{body}");

    let live: Value = admin_get(h.addr, &format!("/admin/dbs/{}/schema", h.name))
        .await
        .json()
        .await
        .expect("schema json");
    assert!(live["tables"]["t"]["fields"].get("b").is_none(), "{live}");
    assert!(live["tables"].get("fresh").is_none(), "{live}");
    h.mutate(json!({ "op": "patch", "table": "t", "id": id, "fields": { "a": "y" } }))
        .await;

    // A ttl default in the same push backfills the rows, so a required field is
    // fine there. The same field without the ttl block is still rejected.
    let mut expiring = tables(&["t", "empty"]);
    expiring["tables"]["t"]["fields"]["exp"] = json!({ "type": "number" });
    expiring["tables"]["t"]["indexes"] = json!([{ "name": "by_exp", "fields": ["exp"] }]);
    let (status, body) = h.push(expiring.clone()).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    expiring["tables"]["t"]["ttl"] = json!({ "field": "exp", "defaultDurationMs": 86_400_000 });
    let (status, body) = h.push(expiring.clone()).await;
    assert_eq!(status, StatusCode::OK, "required + ttl default: {body}");
    let (status, body) = h.post("query", json!({ "query": { "table": "t" } })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["result"][0]["exp"].is_number(), "backfilled: {body}");

    let mut on_empty = expiring;
    on_empty["tables"]["empty"]["fields"]["b"] = json!({ "type": "string" });
    let (status, body) = h.push(on_empty).await;
    assert_eq!(status, StatusCode::OK, "empty table accepts it: {body}");
}

#[tokio::test]
async fn rt267_schedule_create_rejects_undeclared_tables_at_enqueue() {
    let h = harness(tables(&["t"])).await;
    let insert = |table: &str| json!({ "op": "insert", "table": table, "doc": { "a": "x" } });
    let when = json!({ "type": "afterMs", "ms": 3_600_000 });

    let nested = json!({ "op": "schedule", "when": when, "txn": { "steps": [insert("ghost")] } });
    for step in [insert("ghost"), nested] {
        let (status, body) = h
            .post(
                "schedules",
                json!({ "when": when, "txn": { "steps": [step] } }),
            )
            .await;
        // RT-360: the standalone schedule-create undeclared-table error was
        // unified to 404 NOT_FOUND, matching the in-txn schedule step and the
        // workflow surfaces (was 400 BAD_REQUEST — the one divergent surface).
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("ghost"),
            "{body}"
        );
    }

    let (status, body) = h
        .post(
            "schedules",
            json!({ "when": when, "txn": { "steps": [insert("t")] } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn imp062_restore_schema_rejects_unknown_body_fields() {
    let h = harness(tables(&["t"])).await;
    let version = h.latest_schema_version().await;
    let (status, body) = h
        .post(
            "schema/restore",
            json!({ "version": version, "confirm": h.name, "dryRun": true }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn rt221_rename_table_moves_the_webhook_filter() {
    let h = harness_on(test_state_with_webhooks().await, tables(&["t"])).await;
    let hook = h.webhook("t").await;

    let (status, body) = h
        .post(
            "migrate",
            json!({ "directives": [{ "op": "renameTable", "from": "t", "to": "t9" }], "dryRun": true }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(h.webhook_row(hook).await, (Some("t".to_string()), true));

    let (status, body) = h
        .post(
            "migrate",
            json!({ "directives": [{ "op": "renameTable", "from": "t", "to": "t9" }] }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(h.webhook_row(hook).await, (Some("t9".to_string()), true));

    h.mutate(json!({ "op": "insert", "table": "t9", "doc": { "a": "x" } }))
        .await;
    assert_eq!(h.deliveries(hook).await, 1);
}

#[tokio::test]
async fn rt268_drop_table_disables_its_webhooks_even_when_the_name_is_reused() {
    let h = harness_on(test_state_with_webhooks().await, tables(&["t", "u"])).await;
    let dropped = h.webhook("t").await;
    let renamed = h.webhook("u").await;

    let (status, body) = h
        .post(
            "migrate",
            json!({ "directives": [
                { "op": "dropTable", "name": "t" },
                { "op": "renameTable", "from": "u", "to": "t" }
            ] }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    assert!(!h.webhook_row(dropped).await.1, "dropped table's webhook");
    assert_eq!(h.webhook_row(renamed).await, (Some("t".to_string()), true));
}

#[tokio::test]
async fn rt268_restore_drop_disables_the_tables_webhook() {
    let h = harness_on(test_state_with_webhooks().await, tables(&["keep"])).await;
    let without_gone = h.latest_schema_version().await;
    let (status, body) = h.push(tables(&["keep", "gone"])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let gone = h.webhook("gone").await;
    let keep = h.webhook("keep").await;

    let (status, body) = h
        .post(
            "schema/restore",
            json!({ "version": without_gone, "confirm": h.name }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "restore: {body}");
    assert!(!h.webhook_row(gone).await.1);
    assert!(h.webhook_row(keep).await.1);
}

#[tokio::test]
async fn rt290_workflow_create_rejects_undeclared_tables_like_mutate() {
    let h = harness(tables(&["t"])).await;
    let (_, full) = h.mint(Value::Null).await;
    let (_, scoped) = h.mint(json!(["t"])).await;
    let txn = json!({ "steps": [{ "op": "insert", "table": "ghost", "doc": { "a": "x" } }] });
    let create = |token: String| {
        let url = format!("http://{}/api/workflows", h.addr);
        let body = json!({ "db": h.name, "spec": { "name": "wf", "steps": [{ "txn": txn }] } });
        async move {
            let resp = reqwest::Client::new()
                .post(url)
                .header("Authorization", format!("Bearer {token}"))
                .json(&body)
                .send()
                .await
                .expect("send workflow");
            split(resp).await
        }
    };

    let mutated = split(
        reqwest::Client::new()
            .post(format!("http://{}/api/mutate", h.addr))
            .header("Authorization", format!("Bearer {full}"))
            .json(&json!({ "db": h.name, "txn": txn }))
            .send()
            .await
            .expect("send mutate"),
    )
    .await;
    assert_eq!(mutated.0, StatusCode::NOT_FOUND, "{}", mutated.1);
    assert_eq!(create(full).await, mutated);

    let (status, body) = create(scoped).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

/// Posts `[insert into t, deferred(ghost)]` and asserts the direct-write error
/// for `ghost`, with the leading insert rolled back.
async fn assert_deferred_ghost_rejected(h: &Harness, deferred: Value) {
    let insert = |table: &str| json!({ "op": "insert", "table": table, "doc": { "a": "x" } });
    let direct = h
        .post("mutate", json!({ "txn": { "steps": [insert("ghost")] } }))
        .await;
    assert_eq!(direct.0, StatusCode::NOT_FOUND, "{}", direct.1);

    let rejected = h
        .post(
            "mutate",
            json!({ "txn": { "steps": [insert("t"), deferred] } }),
        )
        .await;
    assert_eq!(rejected, direct);

    let (status, body) = h.post("query", json!({ "query": { "table": "t" } })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"], json!([]), "nothing applied: {body}");
}

#[tokio::test]
async fn in_txn_schedule_rejects_undeclared_tables_like_mutate() {
    let h = harness(tables(&["t"])).await;
    let schedule = |step: Value| {
        json!({
            "op": "schedule",
            "when": { "type": "afterMs", "ms": 3_600_000 },
            "txn": { "steps": [step] }
        })
    };
    let insert = |table: &str| json!({ "op": "insert", "table": table, "doc": { "a": "x" } });

    assert_deferred_ghost_rejected(&h, schedule(insert("ghost"))).await;
    assert_deferred_ghost_rejected(&h, schedule(schedule(insert("ghost")))).await;

    h.mutate(schedule(insert("t"))).await;
}

#[tokio::test]
async fn in_txn_start_workflow_rejects_undeclared_tables_like_mutate() {
    let h = harness(tables(&["t"])).await;
    let start = |table: &str| {
        let insert = json!({ "op": "insert", "table": table, "doc": { "a": "x" } });
        json!({
            "op": "startWorkflow",
            "spec": {
                "name": "wf",
                "steps": [{ "txn": { "steps": [insert] }, "sleepBeforeMs": 3_600_000 }]
            }
        })
    };

    assert_deferred_ghost_rejected(&h, start("ghost")).await;

    h.mutate(start("t")).await;
}
