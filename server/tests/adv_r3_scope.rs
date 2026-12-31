//! Regression tests from adversarial round 3 (build 72b17a36): the scope group.
//! One module of the single server integration-test binary (see main.rs).
//!
//! RT-061: a table-scoped machine token must not list, pause, resume or cancel
//! scheduled jobs, nor list or cancel workflow runs, whose txns target tables
//! outside its allowlist. IMP-015: mint-token and `PATCH /admin/token/{id}`
//! share one restriction validator.

use std::net::SocketAddr;

use crate::common::{admin_get, admin_post, fresh_db, spawn_app, test_state};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn ws_connect(addr: SocketAddr, token: &str, db: &str) -> WsStream {
    let (mut ws, _) = connect_async(format!("ws://{addr}/sync"))
        .await
        .expect("connect websocket");
    ws_send(&mut ws, json!({"type": "auth", "token": token, "db": db})).await;
    assert_eq!(ws_recv(&mut ws).await["type"], json!("authOk"));
    ws
}

async fn ws_send(ws: &mut WsStream, msg: Value) {
    ws.send(Message::Text(msg.to_string().into()))
        .await
        .expect("send frame");
}

async fn ws_recv(ws: &mut WsStream) -> Value {
    loop {
        break match ws.next().await.expect("stream ended").expect("frame ok") {
            Message::Text(text) => serde_json::from_str(&text).expect("parse json"),
            Message::Ping(_) => continue,
            other => panic!("expected text frame, got {other:?}"),
        };
    }
}

async fn api_post(addr: SocketAddr, path: &str, token: &str, body: Value) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&body)
        .send()
        .await
        .expect("send api request")
}

async fn admin_patch(addr: SocketAddr, path: &str, body: Value) -> reqwest::Response {
    reqwest::Client::new()
        .patch(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&body)
        .send()
        .await
        .expect("send admin patch")
}

async fn mint(addr: SocketAddr, body: Value) -> Value {
    let resp = admin_post(addr, "/admin/mint-token", body).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    resp.json().await.expect("mint json")
}

async fn assert_scope_forbidden(resp: reqwest::Response, what: &str) {
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN, "{what}");
    let body: Value = resp.json().await.expect("error json");
    assert_eq!(body["code"], json!("FORBIDDEN"), "{what}");
    assert_eq!(
        body["message"],
        json!("token is not scoped for this table"),
        "{what}"
    );
}

fn insert_txn(table: &str) -> Value {
    json!({"steps": [{"op": "insert", "table": table, "doc": {"title": "x"}}]})
}

async fn create_job(addr: SocketAddr, full: &str, db: &str, table: &str) -> String {
    let resp = api_post(
        addr,
        "/api/schedule",
        full,
        json!({
            "db": db,
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": insert_txn(table),
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("schedule json");
    body["id"].as_str().expect("job id").to_string()
}

async fn create_run(addr: SocketAddr, full: &str, db: &str, table: &str) -> String {
    let resp = api_post(
        addr,
        "/api/workflows",
        full,
        json!({
            "db": db,
            "spec": {
                "name": "wf",
                "steps": [
                    {"awaitSignal": {"name": "go"}},
                    {"txn": insert_txn(table)}
                ]
            }
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("workflow json");
    body["id"].as_str().expect("run id").to_string()
}

fn ids(list: &Value, key: &str) -> Vec<String> {
    list[key]
        .as_array()
        .expect("list array")
        .iter()
        .filter_map(|j| j["id"].as_str().map(str::to_string))
        .collect()
}

#[tokio::test]
async fn rt061_scoped_token_cannot_list_or_manage_out_of_scope_schedules() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let full = mint(addr, json!({"db": db, "name": "full"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();
    let scoped = mint(
        addr,
        json!({"db": db, "name": "scoped", "tables": ["projects"]}),
    )
    .await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let foreign = create_job(addr, &full, &db, "workItems").await;
    let own = create_job(addr, &full, &db, "projects").await;

    let listed: Value = api_post(addr, "/api/schedules", &scoped, json!({"db": db}))
        .await
        .json()
        .await?;
    let scoped_ids = ids(&listed, "schedules");
    assert!(
        !scoped_ids.contains(&foreign),
        "scoped list leaked out-of-scope job: {scoped_ids:?}"
    );
    assert!(scoped_ids.contains(&own), "scoped list lost its own job");

    for verb in ["pause", "resume", "cancel"] {
        let resp = api_post(
            addr,
            &format!("/api/schedule/{foreign}/{verb}"),
            &scoped,
            json!({"db": db}),
        )
        .await;
        assert_scope_forbidden(resp, &format!("scoped {verb} of out-of-scope job")).await;
    }

    let listed: Value = api_post(addr, "/api/schedules", &full, json!({"db": db}))
        .await
        .json()
        .await?;
    let job = listed["schedules"]
        .as_array()
        .expect("schedules")
        .iter()
        .find(|j| j["id"].as_str() == Some(foreign.as_str()))
        .expect("out-of-scope job survived the scoped attempts");
    assert_eq!(job["status"], json!("pending"));

    // Control: the in-scope job is manageable by the scoped token.
    for verb in ["pause", "resume", "cancel"] {
        let resp = api_post(
            addr,
            &format!("/api/schedule/{own}/{verb}"),
            &scoped,
            json!({"db": db}),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "scoped {verb} own");
        let body: Value = resp.json().await?;
        assert_eq!(body["ok"], json!(true), "scoped {verb} own");
    }

    // Control: the unscoped token still manages the out-of-scope job.
    let resp = api_post(
        addr,
        &format!("/api/schedule/{foreign}/cancel"),
        &full,
        json!({"db": db}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn rt061_scoped_token_cannot_list_or_cancel_out_of_scope_workflow_runs() -> anyhow::Result<()>
{
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let full = mint(addr, json!({"db": db, "name": "full"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();
    let scoped = mint(
        addr,
        json!({"db": db, "name": "scoped", "tables": ["projects"]}),
    )
    .await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let foreign = create_run(addr, &full, &db, "workItems").await;
    let own = create_run(addr, &full, &db, "projects").await;

    let listed: Value = api_post(addr, "/api/workflows/list", &scoped, json!({"db": db}))
        .await
        .json()
        .await?;
    let scoped_ids = ids(&listed, "workflows");
    assert!(
        !scoped_ids.contains(&foreign),
        "scoped list leaked out-of-scope run: {scoped_ids:?}"
    );
    assert!(scoped_ids.contains(&own), "scoped list lost its own run");

    let resp = api_post(
        addr,
        &format!("/api/workflows/{foreign}/cancel"),
        &scoped,
        json!({"db": db}),
    )
    .await;
    assert_scope_forbidden(resp, "scoped cancel of out-of-scope run").await;

    let listed: Value = api_post(addr, "/api/workflows/list", &full, json!({"db": db}))
        .await
        .json()
        .await?;
    let run = listed["workflows"]
        .as_array()
        .expect("workflows")
        .iter()
        .find(|j| j["id"].as_str() == Some(foreign.as_str()))
        .expect("out-of-scope run survived the scoped attempt");
    assert_ne!(run["status"], json!("cancelled"));

    // Control: the in-scope run is cancellable by the scoped token.
    let resp = api_post(
        addr,
        &format!("/api/workflows/{own}/cancel"),
        &scoped,
        json!({"db": db}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["cancelled"], json!(true));

    // Control: the unscoped token cancels the out-of-scope run.
    let resp = api_post(
        addr,
        &format!("/api/workflows/{foreign}/cancel"),
        &full,
        json!({"db": db}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["cancelled"], json!(true));
    Ok(())
}

#[tokio::test]
async fn imp015_mint_token_rejects_invalid_restrictions() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();

    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "x", "tables": ["projects", "nope"]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await?;
    assert!(
        body["message"].as_str().is_some_and(|m| m.contains("nope")),
        "the 400 must name the unknown table: {body}"
    );

    for past in [-1_i64, 0, 1] {
        let resp = admin_post(
            addr,
            "/admin/mint-token",
            json!({"db": db, "name": "x", "expiresAt": past}),
        )
        .await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "expiresAt {past}"
        );
    }

    let too_long = "n".repeat(129);
    for (label, name) in [
        ("empty", String::new()),
        ("129 chars", too_long),
        ("control chars", "a\u{1b}]0;x\u{7}".to_string()),
    ] {
        let resp = admin_post(addr, "/admin/mint-token", json!({"db": db, "name": name})).await;
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "{label}");
    }

    // Boundary: 128 characters is accepted, as are null and [] tables.
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "n".repeat(128)}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    for tables in [Value::Null, json!([])] {
        let resp = admin_post(
            addr,
            "/admin/mint-token",
            json!({"db": db, "name": "unrestricted", "tables": tables}),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "tables {tables}");
    }
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({
            "db": db,
            "name": "ok",
            "tables": ["projects"],
            "expiresAt": rtdb_server::db::now_ms() + 3_600_000,
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn imp015_patch_token_shares_the_mint_validator() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let minted = mint(
        addr,
        json!({"db": db, "name": "svc", "tables": ["projects"]}),
    )
    .await;
    let token_id = minted["tokenId"].as_str().expect("tokenId").to_string();
    let path = format!("/admin/token/{token_id}");

    for tables in [json!([""]), json!(["nope"]), json!(["projects", "nope"])] {
        let resp = admin_patch(addr, &path, json!({ "tables": tables })).await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "tables {tables}"
        );
    }
    let resp = admin_patch(addr, &path, json!({"tables": ["nope"]})).await;
    let body: Value = resp.json().await?;
    assert!(
        body["message"].as_str().is_some_and(|m| m.contains("nope")),
        "the 400 must name the unknown table: {body}"
    );

    // A rejected PATCH leaves the stored allowlist untouched.
    let listed: Value = admin_get(addr, &format!("/admin/tokens?db={db}"))
        .await
        .json()
        .await?;
    let row = listed["tokens"]
        .as_array()
        .expect("tokens")
        .iter()
        .find(|r| r["id"].as_str() == Some(token_id.as_str()))
        .expect("token row");
    assert_eq!(row["tables"], json!(["projects"]));

    let resp = admin_patch(addr, &path, json!({"tables": ["projects", "workItems"]})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["tables"], json!(["projects", "workItems"]));

    // `null` and `[]` mean the same thing on PATCH as on mint: no restriction.
    for tables in [Value::Null, json!([])] {
        let resp = admin_patch(addr, &path, json!({ "tables": ["projects"] })).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let resp = admin_patch(addr, &path, json!({ "tables": tables })).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "tables {tables}");
        let body: Value = resp.json().await?;
        assert_eq!(body["tables"], Value::Null, "tables {tables}");
    }

    // A missing `tables` field stays a 400, and an unknown id stays a 404.
    let resp = admin_patch(addr, &path, json!({})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let resp = admin_patch(addr, "/admin/token/does-not-exist", json!({"tables": []})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    Ok(())
}

fn assert_ack_scope_forbidden(ack: &Value, what: &str) {
    assert_eq!(ack["ok"], json!(false), "{what}: {ack}");
    assert_eq!(ack["error"]["code"], json!("FORBIDDEN"), "{what}: {ack}");
    assert_eq!(
        ack["error"]["message"],
        json!("token is not scoped for this table"),
        "{what}: {ack}"
    );
}

#[tokio::test]
async fn rt061_ws_scoped_token_cannot_list_or_manage_out_of_scope_schedules() -> anyhow::Result<()>
{
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let full = mint(addr, json!({"db": db, "name": "full"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();
    let scoped = mint(
        addr,
        json!({"db": db, "name": "scoped", "tables": ["projects"]}),
    )
    .await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let foreign = create_job(addr, &full, &db, "workItems").await;
    let own = create_job(addr, &full, &db, "projects").await;

    let mut ws = ws_connect(addr, &scoped, &db).await;
    ws_send(
        &mut ws,
        json!({"type": "listSchedules", "scheduleId": "l1"}),
    )
    .await;
    let listed = ws_recv(&mut ws).await;
    assert_eq!(listed["type"], json!("listSchedulesOk"), "{listed}");
    let scoped_ids = ids(&listed, "schedules");
    assert!(
        !scoped_ids.contains(&foreign),
        "scoped ws list leaked out-of-scope job: {scoped_ids:?}"
    );
    assert!(scoped_ids.contains(&own), "scoped ws list lost its own job");

    for (frame_ty, sched_id) in [
        ("pauseSchedule", "p1"),
        ("resumeSchedule", "r1"),
        ("cancelSchedule", "c1"),
    ] {
        ws_send(
            &mut ws,
            json!({"type": frame_ty, "scheduleId": sched_id, "id": foreign}),
        )
        .await;
        let ack = ws_recv(&mut ws).await;
        assert_eq!(ack["type"], json!("scheduleAck"), "{frame_ty}");
        assert_ack_scope_forbidden(&ack, frame_ty);
    }

    let listed: Value = api_post(addr, "/api/schedules", &full, json!({"db": db}))
        .await
        .json()
        .await?;
    let job = listed["schedules"]
        .as_array()
        .expect("schedules")
        .iter()
        .find(|j| j["id"].as_str() == Some(foreign.as_str()))
        .expect("out-of-scope job survived the scoped ws attempts");
    assert_eq!(job["status"], json!("pending"));

    // Control: the in-scope job is manageable over the scoped socket.
    for (frame_ty, sched_id) in [
        ("pauseSchedule", "p2"),
        ("resumeSchedule", "r2"),
        ("cancelSchedule", "c2"),
    ] {
        ws_send(
            &mut ws,
            json!({"type": frame_ty, "scheduleId": sched_id, "id": own}),
        )
        .await;
        let ack = ws_recv(&mut ws).await;
        assert_eq!(ack["ok"], json!(true), "{frame_ty} own: {ack}");
    }

    // Control: an unscoped socket still manages the out-of-scope job.
    let mut ws_full = ws_connect(addr, &full, &db).await;
    ws_send(
        &mut ws_full,
        json!({"type": "cancelSchedule", "scheduleId": "c3", "id": foreign}),
    )
    .await;
    let ack = ws_recv(&mut ws_full).await;
    assert_eq!(ack["ok"], json!(true), "{ack}");
    Ok(())
}

#[tokio::test]
async fn rt061_ws_scoped_token_cannot_list_or_cancel_out_of_scope_workflow_runs()
-> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let full = mint(addr, json!({"db": db, "name": "full"})).await["token"]
        .as_str()
        .expect("token")
        .to_string();
    let scoped = mint(
        addr,
        json!({"db": db, "name": "scoped", "tables": ["projects"]}),
    )
    .await["token"]
        .as_str()
        .expect("token")
        .to_string();

    let foreign = create_run(addr, &full, &db, "workItems").await;
    let own = create_run(addr, &full, &db, "projects").await;

    let mut ws = ws_connect(addr, &scoped, &db).await;
    ws_send(
        &mut ws,
        json!({"type": "listWorkflows", "workflowId": "l1"}),
    )
    .await;
    let listed = ws_recv(&mut ws).await;
    assert_eq!(listed["type"], json!("listWorkflowsOk"), "{listed}");
    let scoped_ids = ids(&listed, "workflows");
    assert!(
        !scoped_ids.contains(&foreign),
        "scoped ws list leaked out-of-scope run: {scoped_ids:?}"
    );
    assert!(scoped_ids.contains(&own), "scoped ws list lost its own run");

    ws_send(
        &mut ws,
        json!({"type": "cancelWorkflow", "workflowId": "c1", "id": foreign}),
    )
    .await;
    let ack = ws_recv(&mut ws).await;
    assert_eq!(ack["type"], json!("workflowAck"), "{ack}");
    assert_ack_scope_forbidden(&ack, "scoped ws cancel of out-of-scope run");

    let listed: Value = api_post(addr, "/api/workflows/list", &full, json!({"db": db}))
        .await
        .json()
        .await?;
    let run = listed["workflows"]
        .as_array()
        .expect("workflows")
        .iter()
        .find(|j| j["id"].as_str() == Some(foreign.as_str()))
        .expect("out-of-scope run survived the scoped ws attempt");
    assert_ne!(run["status"], json!("cancelled"));

    // Control: the in-scope run is cancellable over the scoped socket.
    ws_send(
        &mut ws,
        json!({"type": "cancelWorkflow", "workflowId": "c2", "id": own}),
    )
    .await;
    let ack = ws_recv(&mut ws).await;
    assert_eq!(ack["ok"], json!(true), "{ack}");

    // Control: an unscoped socket cancels the out-of-scope run.
    let mut ws_full = ws_connect(addr, &full, &db).await;
    ws_send(
        &mut ws_full,
        json!({"type": "cancelWorkflow", "workflowId": "c3", "id": foreign}),
    )
    .await;
    let ack = ws_recv(&mut ws_full).await;
    assert_eq!(ack["ok"], json!(true), "{ack}");
    Ok(())
}

/// IMP-097: an owner-only PATCH leaves the allowlist alone (absent is not
/// `null`), and a shape error names the fields instead of serde's text.
#[tokio::test]
async fn imp097_owner_only_patch_keeps_the_table_allowlist() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str().to_string();
    let minted = mint(
        addr,
        json!({"db": db, "name": "svc", "tables": ["projects"]}),
    )
    .await;
    let token_id = minted["tokenId"].as_str().expect("tokenId");
    let path = format!("/admin/token/{token_id}");

    for (body, owner) in [
        (json!({"owner": "alice"}), json!("alice")),
        (json!({"owner": null}), Value::Null),
    ] {
        let resp = admin_patch(addr, &path, body.clone()).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "{body}");
        let reply: Value = resp.json().await?;
        assert_eq!(reply["tables"], json!(["projects"]), "{body}: {reply}");
        assert_eq!(reply["owner"], owner, "{body}: {reply}");
    }

    let resp = admin_patch(addr, &path, json!({})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let reply: Value = resp.json().await?;
    assert_eq!(
        reply["message"],
        json!("missing field: tables, owner or insertValues")
    );

    for body in [json!({"tables": "projects"}), json!({"readOnly": true})] {
        let resp = admin_patch(addr, &path, body.clone()).await;
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "{body}");
        let reply: Value = resp.json().await?;
        let message = reply["message"].as_str().expect("message");
        assert!(message.starts_with("invalid request body"), "{reply}");
    }
    Ok(())
}
