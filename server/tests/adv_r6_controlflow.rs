//! Round-6 adversarial regressions: owner-scoped tokens on control-flow surfaces.

use std::net::SocketAddr;
use std::time::Duration;

use crate::common::cluster::WsClient;
use crate::common::{TestDb, admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::{ClientMessage, ServerMessage};
use serde_json::{Value, json};

struct Harness {
    addr: SocketAddr,
    name: String,
    /// Unscoped machine token.
    legacy: String,
    /// Owner-scoped token with no table allowlist, the shape the bypass needs.
    scoped: String,
    _db: TestDb,
}

impl Harness {
    async fn new() -> Harness {
        let state = test_state().await;
        let addr = spawn_app(state.clone()).await;
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        let db = wrap_test_db(name.clone());
        let resp = admin_post(addr, "/admin/create-db", json!({ "name": name })).await;
        assert_eq!(resp.status(), StatusCode::OK, "create-db");
        let schema = json!({"tables": {"notes": {
            "fields": {"owner": {"type": "string"}},
            "ownerField": "owner"
        }}});
        let resp = admin_post(
            addr,
            "/admin/push-schema",
            json!({ "db": name, "schema": schema }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK, "push-schema");
        let mint = async |body: Value| -> String {
            let resp = admin_post(addr, "/admin/mint-token", body).await;
            assert_eq!(resp.status(), StatusCode::OK, "mint");
            let body: Value = resp.json().await.expect("mint body");
            body["token"].as_str().expect("token").to_string()
        };
        let legacy = mint(json!({ "db": name, "name": "legacy" })).await;
        let scoped = mint(json!({ "db": name, "name": "scoped", "owner": "alice" })).await;
        Harness {
            addr,
            name,
            legacy,
            scoped,
            _db: db,
        }
    }

    async fn api(&self, path: &str, token: &str, mut body: Value) -> (StatusCode, Value) {
        body["db"] = json!(self.name);
        let resp = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .expect("send api request");
        let status = resp.status();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    async fn ok(&self, path: &str, body: Value) -> Value {
        let (status, reply) = self.api(path, &self.legacy, body).await;
        assert_eq!(status, StatusCode::OK, "legacy {path}: {reply}");
        reply
    }

    async fn refused(&self, path: &str, body: Value) {
        let (status, reply) = self.api(path, &self.scoped, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "scoped {path}: {reply}");
        assert_eq!(reply["code"], json!("FORBIDDEN"), "scoped {path}: {reply}");
    }

    async fn schedule(&self, when: Value, external: bool) -> String {
        let txn = json!({"steps": [{"op": "insert", "table": "notes", "doc": {"owner": "bob"}}]});
        let reply = self
            .ok(
                "/api/schedule",
                json!({ "when": when, "txn": txn, "external": external }),
            )
            .await;
        reply["id"].as_str().expect("job id").to_string()
    }

    /// Starts a run parked on `awaitSignal` and waits until it is `waiting`.
    async fn waiting_run(&self) -> String {
        let spec = json!({"name": "wf", "steps": [{"awaitSignal": {"name": "go"}}]});
        let reply = self.ok("/api/workflows", json!({ "spec": spec })).await;
        let id = reply["id"].as_str().expect("run id").to_string();
        for _ in 0..200 {
            let list = self.ok("/api/workflows/list", json!({})).await;
            let waiting = list["workflows"]
                .as_array()
                .expect("workflows")
                .iter()
                .any(|run| run["id"] == json!(id) && run["status"] == json!("waiting"));
            if waiting {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("run {id} never reached waiting");
    }
}

#[tokio::test]
async fn rt310_scoped_token_cannot_claim_or_finalize_external_jobs() {
    let h = Harness::new().await;
    let id = h.schedule(json!({"type": "afterMs", "ms": 0}), true).await;

    h.refused("/api/schedule/claim", json!({ "limit": 10 }))
        .await;

    let claim = h.ok("/api/schedule/claim", json!({ "limit": 10 })).await;
    assert_eq!(claim["jobs"][0]["id"], json!(id), "{claim}");
    let lease = claim["jobs"][0]["leaseGeneration"].clone();

    for op in ["complete", "retry", "fail"] {
        h.refused(
            &format!("/api/schedule/{id}/{op}"),
            json!({ "lease": lease, "error": "x" }),
        )
        .await;
    }
    let done = h
        .ok(
            &format!("/api/schedule/{id}/complete"),
            json!({ "lease": lease }),
        )
        .await;
    assert_eq!(done["ok"], json!(true));
}

#[tokio::test]
async fn rt311_scoped_token_cannot_signal_or_cancel_workflows() {
    let h = Harness::new().await;
    let signalled = h.waiting_run().await;
    let cancelled = h.waiting_run().await;

    h.refused(
        &format!("/api/workflows/{signalled}/signal"),
        json!({ "name": "go" }),
    )
    .await;
    h.refused(&format!("/api/workflows/{cancelled}/cancel"), json!({}))
        .await;

    let reply = h
        .ok(
            &format!("/api/workflows/{signalled}/signal"),
            json!({ "name": "go" }),
        )
        .await;
    assert_eq!(reply["delivered"], json!(true));
    let reply = h
        .ok(&format!("/api/workflows/{cancelled}/cancel"), json!({}))
        .await;
    assert_eq!(reply["cancelled"], json!(true));
}

#[tokio::test]
async fn rt312_scoped_token_cannot_manage_scheduled_jobs() {
    let h = Harness::new().await;
    let id = h
        .schedule(json!({"type": "interval", "everyMs": 3_600_000}), false)
        .await;

    for op in ["pause", "resume", "cancel"] {
        h.refused(&format!("/api/schedule/{id}/{op}"), json!({}))
            .await;
    }

    let mut ws = WsClient::connect(h.addr, &h.name, &h.scoped).await;
    ws.send(&ClientMessage::CancelSchedule {
        schedule_id: "c1".to_string(),
        id: id.clone(),
    })
    .await;
    match ws.recv_timeout(Duration::from_secs(10)).await {
        Some(ServerMessage::ScheduleAck { ok, error, .. }) => {
            assert!(!ok);
            assert_eq!(error.map(|e| e.code), Some(ErrorCode::Forbidden));
        }
        other => panic!("expected ScheduleAck, got {other:?}"),
    }

    for op in ["pause", "resume", "cancel"] {
        let reply = h.ok(&format!("/api/schedule/{id}/{op}"), json!({})).await;
        assert_eq!(reply["ok"], json!(true), "{op}");
    }
}

/// RT-440: the list surfaces expose every owner's job and run bodies, so an
/// owner-scoped token is refused on both transports.
#[tokio::test]
async fn rt440_scoped_token_cannot_list_schedules_or_workflows() {
    let h = Harness::new().await;
    h.schedule(json!({"type": "afterMs", "ms": 3_600_000}), false)
        .await;
    h.waiting_run().await;

    h.refused("/api/schedules", json!({})).await;
    h.refused("/api/workflows/list", json!({})).await;

    let mut ws = WsClient::connect(h.addr, &h.name, &h.scoped).await;
    ws.send(&ClientMessage::ListSchedules {
        schedule_id: "l1".to_string(),
    })
    .await;
    match ws.recv_timeout(Duration::from_secs(10)).await {
        Some(ServerMessage::ScheduleErr { error, .. }) => {
            assert_eq!(error.code, ErrorCode::Forbidden);
        }
        other => panic!("expected ScheduleErr, got {other:?}"),
    }
    ws.send(&ClientMessage::ListWorkflows {
        workflow_id: "l2".to_string(),
        status: None,
    })
    .await;
    match ws.recv_timeout(Duration::from_secs(10)).await {
        Some(ServerMessage::StartWorkflowErr { error, .. }) => {
            assert_eq!(error.code, ErrorCode::Forbidden);
        }
        other => panic!("expected StartWorkflowErr, got {other:?}"),
    }
}
