//! Machine tokens with per-table insert rules (`insertValues`): on a ruled
//! table the token may only insert documents whose field holds a listed value.

use std::net::SocketAddr;

use crate::common::cluster::WsClient;
use crate::common::{TestDb, admin_get, admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use serde_json::{Value, json};

const OWNED_KINDS: [&str; 4] = ["gate_result", "gate_declined", "disk_reclaim", "agent_wait"];

struct Harness {
    addr: SocketAddr,
    db: String,
    _db: TestDb,
}

async fn split(resp: reqwest::Response) -> (StatusCode, Value) {
    let status = resp.status();
    (status, resp.json().await.unwrap_or(Value::Null))
}

fn insert(kind: &str) -> Value {
    json!({ "op": "insert", "table": "events", "doc": { "kind": kind, "actor": "director" } })
}

fn rules() -> Value {
    json!({ "events": { "field": "kind", "values": OWNED_KINDS } })
}

async fn harness() -> Harness {
    let addr = spawn_app(test_state().await).await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    let guard = wrap_test_db(db.clone());
    let table = json!({
        "fields": {
            "kind": { "type": "string" },
            "actor": { "type": "string" },
            "label": { "type": "optional", "inner": { "type": "string" } }
        },
        "computed": { "label": { "op": "coalesce", "parts": [{ "op": "field", "field": "kind" }] } },
        "indexes": [{ "name": "by_kind", "fields": ["kind"] }]
    });
    let resp = admin_post(addr, "/admin/create-db", json!({ "name": db })).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let (status, body) = split(
        admin_post(
            addr,
            "/admin/push-schema",
            json!({ "db": db, "schema": { "tables": { "events": table, "reports": table } } }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    Harness {
        addr,
        db,
        _db: guard,
    }
}

impl Harness {
    async fn try_mint(&self, tables: Value, insert_values: Option<Value>) -> (StatusCode, Value) {
        let mut body = json!({ "db": self.db, "name": "t", "tables": tables });
        if let Some(rules) = insert_values {
            body["insertValues"] = rules;
        }
        split(admin_post(self.addr, "/admin/mint-token", body).await).await
    }

    /// Returns `(tokenId, token)`.
    async fn mint(&self, tables: Value, insert_values: Option<Value>) -> (String, String) {
        let (status, body) = self.try_mint(tables, insert_values).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let text = |key: &str| body[key].as_str().expect(key).to_string();
        (text("tokenId"), text("token"))
    }

    async fn specialist(&self) -> (String, String) {
        self.mint(json!(["reports", "events"]), Some(rules())).await
    }

    async fn api(&self, path: &str, token: &str, mut body: Value) -> (StatusCode, Value) {
        body["db"] = json!(self.db);
        let resp = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .expect("send");
        split(resp).await
    }

    async fn mutate(&self, token: &str, steps: Value) -> (StatusCode, Value) {
        self.api("/api/mutate", token, json!({ "txn": { "steps": steps } }))
            .await
    }

    async fn patch(&self, token_id: &str, body: Value) -> (StatusCode, Value) {
        let resp = reqwest::Client::new()
            .patch(format!("http://{}/admin/token/{token_id}", self.addr))
            .bearer_auth("test-admin-key")
            .json(&body)
            .send()
            .await
            .expect("send");
        split(resp).await
    }

    /// The kinds stored in `events`, sorted.
    async fn kinds(&self) -> Vec<String> {
        let (_, reader) = self.mint(json!([]), None).await;
        let (status, body) = self
            .api(
                "/api/query",
                &reader,
                json!({ "query": { "table": "events" } }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let mut kinds: Vec<String> = body["result"]
            .as_array()
            .expect("docs")
            .iter()
            .map(|doc| doc["kind"].as_str().expect("kind").to_string())
            .collect();
        kinds.sort();
        kinds
    }
}

fn assert_refused((status, body): (StatusCode, Value), message: &str) {
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], json!("FORBIDDEN"), "{body}");
    assert_eq!(body["message"], json!(message), "{body}");
}

const REPORT_SEEN: &str = "token is not scoped for this events kind: report_seen";
const INSERT_ONLY: &str = "token is only scoped to insert into this table: events";

#[tokio::test]
async fn only_the_listed_kinds_are_accepted() {
    let h = harness().await;
    let (_, specialist) = h.specialist().await;
    for kind in OWNED_KINDS {
        let (status, body) = h.mutate(&specialist, json!([insert(kind)])).await;
        assert_eq!(status, StatusCode::OK, "{kind}: {body}");
    }
    assert_refused(
        h.mutate(&specialist, json!([insert("report_seen")])).await,
        REPORT_SEEN,
    );
    let mut expected = OWNED_KINDS.map(String::from).to_vec();
    expected.sort();
    assert_eq!(h.kinds().await, expected);

    // A table without a rule, and a token without rules, write any kind.
    let report =
        json!({ "op": "insert", "table": "reports", "doc": { "kind": "x", "actor": "a" } });
    let (status, body) = h.mutate(&specialist, json!([report])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, director) = h.mint(json!(["reports", "events"]), None).await;
    let (status, body) = h.mutate(&director, json!([insert("report_seen")])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn a_refusal_comes_before_any_step_runs() {
    let h = harness().await;
    let (_, specialist) = h.specialist().await;
    // The first step would fail with 404 if it ran.
    let missing = json!({ "op": "expectVersion", "table": "events", "id": "nope", "version": 1 });
    assert_refused(
        h.mutate(&specialist, json!([missing, insert("report_seen")]))
            .await,
        REPORT_SEEN,
    );
    assert_refused(
        h.mutate(
            &specialist,
            json!([insert("gate_result"), insert("report_seen")]),
        )
        .await,
        REPORT_SEEN,
    );
    assert!(h.kinds().await.is_empty());
}

#[tokio::test]
async fn missing_and_non_string_values_are_refused() {
    let h = harness().await;
    let (_, specialist) = h.specialist().await;
    for (doc, shown) in [
        (json!({ "actor": "a" }), "(missing)"),
        (json!({ "kind": 7, "actor": "a" }), "(not a string)"),
        (json!({ "kind": null, "actor": "a" }), "(not a string)"),
    ] {
        assert_refused(
            h.mutate(
                &specialist,
                json!([{ "op": "insert", "table": "events", "doc": doc }]),
            )
            .await,
            &format!("token is not scoped for this events kind: {shown}"),
        );
    }
}

#[tokio::test]
async fn no_other_write_path_reaches_a_ruled_table() {
    let h = harness().await;
    let (_, specialist) = h.specialist().await;
    let (_, director) = h.mint(json!(["events"]), None).await;
    let (_, body) = h.mutate(&director, json!([insert("gate_result")])).await;
    let id = body["results"][0]["id"].as_str().expect("id").to_string();

    let good = json!({ "kind": "gate_result", "actor": "a" });
    let bad = json!({ "kind": "report_seen", "actor": "a" });
    let filter = json!({ "op": "eq", "field": "kind", "value": "gate_result" });
    assert_refused(
        h.mutate(
            &specialist,
            json!([{ "op": "insertMany", "table": "events", "docs": [good, bad] }]),
        )
        .await,
        REPORT_SEEN,
    );
    for step in [
        json!({ "op": "patch", "table": "events", "id": id, "fields": { "kind": "report_seen" } }),
        json!({ "op": "replace", "table": "events", "id": id, "doc": bad }),
        json!({ "op": "delete", "table": "events", "id": id }),
        json!({ "op": "upsert", "table": "events", "index": "by_kind", "eq": ["gate_result"],
                "insert": good, "patch": { "kind": "report_seen" } }),
        json!({ "op": "patchByQuery", "table": "events", "filter": filter,
                "patch": { "kind": "report_seen" } }),
        json!({ "op": "deleteByQuery", "table": "events", "filter": filter }),
    ] {
        assert_refused(h.mutate(&specialist, json!([step])).await, INSERT_ONLY);
    }
    assert_refused(
        h.api(
            "/api/bulk/delete",
            &specialist,
            json!({ "table": "events", "filter": filter }),
        )
        .await,
        INSERT_ONLY,
    );

    // Deferred work fires as the system principal, so it is judged up front.
    let when = json!({ "type": "afterMs", "ms": 3_600_000 });
    let txn = json!({ "steps": [insert("report_seen")] });
    let spec = json!({ "name": "w", "steps": [{ "txn": txn }] });
    let nested = json!({ "op": "schedule", "when": when, "txn": txn });
    assert_refused(h.mutate(&specialist, json!([nested])).await, REPORT_SEEN);
    assert_refused(
        h.mutate(
            &specialist,
            json!([{ "op": "startWorkflow", "spec": spec }]),
        )
        .await,
        REPORT_SEEN,
    );
    assert_refused(
        h.api(
            "/api/schedule",
            &specialist,
            json!({ "when": when, "txn": txn }),
        )
        .await,
        REPORT_SEEN,
    );
    assert_refused(
        h.api(
            "/api/schedule",
            &specialist,
            json!({ "when": when, "txn": { "steps": [nested] } }),
        )
        .await,
        REPORT_SEEN,
    );
    assert_refused(
        h.api("/api/workflows", &specialist, json!({ "spec": spec }))
            .await,
        REPORT_SEEN,
    );
    assert_eq!(h.kinds().await, ["gate_result"]);
}

#[tokio::test]
async fn a_table_outside_the_scope_answers_as_before() {
    let h = harness().await;
    let (_, token) = h.mint(json!(["reports"]), None).await;
    assert_refused(
        h.mutate(&token, json!([insert("gate_result")])).await,
        "token is not scoped for this table",
    );
}

#[tokio::test]
async fn mint_and_patch_reject_rules_that_would_not_hold() {
    let h = harness().await;
    let rule = |table: &str, field: &str, values: Value| json!({ table: { "field": field, "values": values } });
    for (tables, bad) in [
        (json!([]), rules()),
        (json!(["reports"]), rules()),
        (json!(["events"]), rule("events", "nope", json!(["x"]))),
        (json!(["events"]), rule("events", "label", json!(["x"]))),
        (json!(["events"]), rule("events", "kind", json!([]))),
    ] {
        let (status, body) = h.try_mint(tables, Some(bad.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
    }

    let (id, _) = h.specialist().await;
    // Either half of the pair can break it.
    for bad in [
        json!({ "tables": null }),
        json!({ "tables": ["reports"] }),
        json!({ "insertValues": rule("events", "kind", json!([])) }),
        json!({ "insertValues": { "events": { "field": "kind", "values": ["a"], "x": 1 } } }),
    ] {
        let (status, body) = h.patch(&id, bad.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
    }
    let (status, row) = h.patch(&id, json!({ "tables": ["events"] })).await;
    assert_eq!(status, StatusCode::OK, "{row}");
    assert_eq!(
        row["insertValues"],
        rules(),
        "an unrelated edit keeps the rules"
    );
    let (status, row) = h
        .patch(&id, json!({ "tables": null, "insertValues": null }))
        .await;
    assert_eq!(status, StatusCode::OK, "{row}");
    assert!(
        row.get("insertValues").is_none(),
        "omitted when unset: {row}"
    );
}

#[tokio::test]
async fn a_patch_applies_to_an_open_connection_and_queued_work() {
    let h = harness().await;
    let (id, token) = h.mint(json!(["events"]), None).await;
    let when = json!({ "type": "afterMs", "ms": 1500 });
    let txn = json!({ "steps": [insert("report_seen")] });
    let (status, body) = h
        .api("/api/schedule", &token, json!({ "when": when, "txn": txn }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let job = body["id"].as_str().expect("job id").to_string();

    let mut ws = WsClient::connect(h.addr, &h.db, &token).await;

    let (status, row) = h.patch(&id, json!({ "insertValues": rules() })).await;
    assert_eq!(status, StatusCode::OK, "{row}");
    let resp = admin_get(h.addr, &format!("/admin/tokens?db={}", h.db)).await;
    let listed: Value = resp.json().await.expect("json");
    let listed = listed["tokens"]
        .as_array()
        .expect("tokens")
        .iter()
        .find(|t| t["id"] == json!(id));
    assert_eq!(listed.expect("listed")["insertValues"], rules());

    for frame in [
        json!({ "type": "mutate", "mutId": "m1", "txn": txn }),
        json!({ "type": "schedule", "scheduleId": "s1", "when": when, "txn": txn }),
    ] {
        ws.send(&serde_json::from_value(frame).expect("frame"))
            .await;
        let reply = serde_json::to_string(&ws.recv().await.expect("reply")).expect("json");
        assert!(reply.contains(REPORT_SEEN), "{reply}");
    }

    // The job queued before the PATCH ends in an error instead of writing.
    let (_, reader) = h.mint(json!([]), None).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let (_, body) = h.api("/api/schedules", &reader, json!({})).await;
        let body = body.to_string();
        if body.contains("job inserts no longer authorized") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "job {job} never refused: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert!(h.kinds().await.is_empty());
}

#[tokio::test]
async fn a_delete_whose_cascade_reaches_a_ruled_table_is_refused() {
    let refused = "token is not scoped for this delete, which changes rows of table: events";
    for (action, soft, expected) in [
        ("cascade", false, Some(refused)),
        ("setNull", false, Some(refused)),
        ("restrict", false, None),
        ("cascade", true, None),
    ] {
        let h = harness().await;
        let reference = |table: &str, on_delete: &str| {
            json!({ "type": "optional",
                    "inner": { "type": "id", "table": table, "onDelete": on_delete } })
        };
        let schema = json!({ "tables": {
            "parents": { "fields": { "name": { "type": "string" } }, "indexes": [],
                         "softDelete": soft },
            "middles": { "fields": { "parent": reference("parents", "cascade") },
                         "indexes": [{ "name": "by_parent", "fields": ["parent"] }] },
            "events": { "fields": { "kind": { "type": "string" },
                                    "middle": reference("middles", action) },
                        "indexes": [{ "name": "by_middle", "fields": ["middle"] }] }
        } });
        let db = format!("t{}", uuid::Uuid::now_v7().simple());
        let h = Harness {
            addr: h.addr,
            _db: wrap_test_db(db.clone()),
            db,
        };
        let resp = admin_post(h.addr, "/admin/create-db", json!({ "name": h.db })).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let (status, body) = split(
            admin_post(
                h.addr,
                "/admin/push-schema",
                json!({ "db": h.db, "schema": schema }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (_, token) = h
            .mint(json!(["parents", "middles", "events"]), Some(rules()))
            .await;
        let mut parent = String::new();
        for table in ["parents", "middles"] {
            let doc = if table == "parents" {
                json!({ "name": "p" })
            } else {
                json!({ "parent": parent })
            };
            let (status, body) = h
                .mutate(
                    &token,
                    json!([{ "op": "insert", "table": table, "doc": doc }]),
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let id = body["results"][0]["id"].as_str().expect("id").to_string();
            if table == "parents" {
                parent = id;
            }
        }
        let filter = json!({ "op": "eq", "field": "name", "value": "p" });
        let delete = json!({ "op": "delete", "table": "parents", "id": parent });
        let by_query = json!({ "op": "deleteByQuery", "table": "parents", "filter": filter });
        let case = format!("{action} soft={soft}");
        match expected {
            Some(message) => {
                assert_refused(h.mutate(&token, json!([delete])).await, message);
                assert_refused(h.mutate(&token, json!([by_query])).await, message);
                assert_refused(
                    h.api(
                        "/api/bulk/delete",
                        &token,
                        json!({ "table": "parents", "filter": filter }),
                    )
                    .await,
                    message,
                );
            }
            None => {
                let (status, body) = h.mutate(&token, json!([delete])).await;
                assert_eq!(status, StatusCode::OK, "{case}: {body}");
            }
        }
    }
}
