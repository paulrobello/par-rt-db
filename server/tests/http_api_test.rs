use std::net::SocketAddr;

use crate::common::{admin_post, fresh_db, spawn_app, test_state};
use rtdb_server::auth::{Principal, PrincipalCtx, authorize};
use rtdb_server::db;
use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::ServerMessage;
use rtdb_server::query::Query;
use rtdb_server::subs::next_conn_id;
use rtdb_server::ws::FrameRecvExt;
use serde_json::json;

async fn api_post(
    addr: SocketAddr,
    path: &str,
    token: &str,
    body: serde_json::Value,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&body)
        .send()
        .await
        .expect("send api request")
}

async fn mint_token(addr: SocketAddr, db: &str) -> (String, String) {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "test-token"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("parse mint-token response");
    (
        body["tokenId"].as_str().expect("tokenId").to_string(),
        body["token"].as_str().expect("token").to_string(),
    )
}

fn insert_work_item_txn() -> serde_json::Value {
    json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
        "projectId": "0".repeat(32),
        "title": "item",
        "status": "backlog",
        "order": 1.0,
        "completedAt": null
    }}]})
}

// (a) mint token for fresh_db -> /api/mutate insert -> /api/query reads it back.
#[tokio::test]
async fn mint_token_mutate_then_query_round_trips() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": insert_work_item_txn()}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 1);
    let id = results[0]["id"].as_str().expect("inserted id").to_string();

    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems", "get": id}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["result"]["title"], json!("item"));

    Ok(())
}

// (new) two /api/mutate calls with the same idempotencyKey dedupe.
#[tokio::test]
async fn http_mutate_with_same_idempotency_key_dedupes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "retry-key"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let first_body: serde_json::Value = resp.json().await?;

    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "retry-key"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let second_body: serde_json::Value = resp.json().await?;

    assert_eq!(first_body, second_body);

    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["result"].as_array().expect("results array").len(), 1);

    Ok(())
}

// (b) missing bearer -> 401.
#[tokio::test]
async fn missing_bearer_is_unauthorized() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/query"))
        .json(&json!({"db": name, "query": {"table": "workItems"}}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "UNAUTHORIZED");

    Ok(())
}

// ARC-013: `X-Rtdb-Protocol` newer than the server's `PROTOCOL_VERSION` ->
// 400 `UNSUPPORTED_PROTOCOL`, checked before the bearer token even resolves.
#[tokio::test]
async fn unsupported_protocol_header_is_rejected() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/query"))
        .header("Authorization", "Bearer bogus-token")
        .header("X-Rtdb-Protocol", "999")
        .json(&json!({"db": name, "query": {"table": "workItems"}}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "UNSUPPORTED_PROTOCOL");

    Ok(())
}

// ARC-013: `X-Rtdb-Protocol` at or below the current version doesn't
// interfere with normal auth failures (bogus token still 401).
#[tokio::test]
async fn supported_protocol_header_does_not_block_auth() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/query"))
        .header("Authorization", "Bearer bogus-token")
        .header("X-Rtdb-Protocol", "1")
        .json(&json!({"db": name, "query": {"table": "workItems"}}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    Ok(())
}

// IMP-007: a present `X-Rtdb-Protocol` that is not a positive integer is
// 400 `BAD_REQUEST` on both surfaces. It used to be silently treated as
// version 1, so a skewed client (`4.0`) never learned its version was unknown.
#[tokio::test]
async fn malformed_protocol_header_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    for value in ["abc", "-1", "3, 2", "3.0", "0"] {
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/api/query"))
            .header("Authorization", "Bearer bogus-token")
            .header("X-Rtdb-Protocol", value)
            .json(&json!({"db": name, "query": {"table": "workItems"}}))
            .send()
            .await?;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "value {value:?}"
        );
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "BAD_REQUEST", "value {value:?}");

        let resp = reqwest::Client::new()
            .get(format!("http://{addr}/admin/dbs"))
            .header("Authorization", "Bearer test-admin-key")
            .header("X-Rtdb-Protocol", value)
            .send()
            .await?;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "value {value:?}"
        );
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "BAD_REQUEST", "value {value:?}");
    }

    Ok(())
}

// (c) bogus token -> 401.
#[tokio::test]
async fn bogus_token_is_unauthorized() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = api_post(
        addr,
        "/api/query",
        "bogus-token",
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    Ok(())
}

// (d) token minted for db A used against db B -> 403.
#[tokio::test]
async fn token_for_other_db_is_forbidden() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name_a = fresh_db(&state).await;
    let name_b = fresh_db(&state).await;

    let (_, token) = mint_token(addr, &name_a).await;

    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name_b, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    Ok(())
}

// (e) revoked token -> 401.
#[tokio::test]
async fn revoked_token_is_unauthorized() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let (token_id, token) = mint_token(addr, &name).await;
    let resp = admin_post(addr, "/admin/revoke-token", json!({"tokenId": token_id})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    Ok(())
}

// (f) allowlist add/list/remove round-trip via admin routes; email is lowercased.
#[tokio::test]
async fn allowlist_add_list_remove_round_trips() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": name, "action": "add", "email": "Foo@Example.com"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/admin/allowlist?db={name}"))
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["emails"], json!(["foo@example.com"]));

    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": name, "action": "remove", "email": "foo@example.com"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/admin/allowlist?db={name}"))
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["emails"], json!([]));

    Ok(())
}

// (g) unknown allowlist action -> 400.
#[tokio::test]
async fn allowlist_unknown_action_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": name, "action": "bogus", "email": "foo@example.com"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    Ok(())
}

// (h) malformed txn JSON (unknown op) -> 400.
#[tokio::test]
async fn malformed_txn_unknown_op_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": {"steps": [{"op": "bogus", "table": "workItems"}]}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    Ok(())
}

// (i) mutate via HTTP triggers a registered subscription.
#[tokio::test]
async fn http_mutate_triggers_registered_subscription() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    let query: Query = serde_json::from_value(json!({"table": "workItems"})).expect("parse query");
    state
        .realtime
        .committers
        .subscribe(
            &name,
            conn,
            "q1".to_string(),
            query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": insert_work_item_txn()}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let msg = rx.try_recv_msg().expect("update after http mutate");
    match msg {
        ServerMessage::QueryUpdate { query_id, result } => {
            assert_eq!(query_id, "q1");
            assert_eq!(result.as_array().expect("docs array").len(), 1);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }

    Ok(())
}

// (j) authorize's User branch matches the allowlist case-insensitively, and
// forbids a non-allowlisted email.
#[tokio::test]
async fn authorize_user_branch_matches_allowlist_case_insensitively() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": name, "action": "add", "email": "user@example.com"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let allowed = Principal::User {
        user_id: "u1".to_string(),
        email: Some("User@Example.com".to_string()),
        name: None,
        expires_at: i64::MAX,
        anonymous: false,
        github_id: None,
        github_login: None,
        session_hash: None,
        session_id: None,
    };
    authorize(&state.pool, &allowed, &name)
        .await
        .expect("mixed-case email of an allowlisted user should authorize");

    let not_allowed = Principal::User {
        user_id: "u2".to_string(),
        email: Some("someone-else@example.com".to_string()),
        name: None,
        expires_at: i64::MAX,
        anonymous: false,
        github_id: None,
        github_login: None,
        session_hash: None,
        session_id: None,
    };
    let err = authorize(&state.pool, &not_allowed, &name)
        .await
        .expect_err("non-allowlisted user should be forbidden");
    assert_eq!(err.code, ErrorCode::Forbidden);

    Ok(())
}

// (k) POST /api/schedule creates a job, /api/schedules lists it, and the
// three :id manage routes (pause/resume/cancel) each return {ok:true}. Uses
// a far-future afterMs so the row is never drained by the scheduler (which
// isn't spawned for this db during the test).
#[tokio::test]
async fn schedule_and_manage_over_http() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/schedule",
        &token,
        json!({
            "db": name,
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": insert_work_item_txn(),
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let id = body["id"].as_str().expect("schedule id").to_string();

    let resp = api_post(addr, "/api/schedules", &token, json!({"db": name})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let listed = body["schedules"].as_array().expect("schedules array");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["id"], json!(id));
    assert_eq!(listed[0]["kind"], json!("oneshot"));
    assert_eq!(listed[0]["status"], json!("pending"));

    for op in &["pause", "resume", "cancel"] {
        let resp = api_post(
            addr,
            &format!("/api/schedule/{id}/{op}"),
            &token,
            json!({"db": name}),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["ok"], json!(true));
    }

    // Cancel deleted the row, so a subsequent list is empty.
    let resp = api_post(addr, "/api/schedules", &token, json!({"db": name})).await;
    let body: serde_json::Value = resp.json().await?;
    assert!(
        body["schedules"]
            .as_array()
            .expect("schedules array")
            .is_empty()
    );

    Ok(())
}

// (k2) The external-claim worker contract end-to-end over the routes: a due
// external job created through POST /api/schedule lists with its external
// state, POST /api/schedule/claim returns it with a monotonic lease
// generation, a stale generation is a 409 CONFLICT after the lease is
// re-claimed, and the current generation completes the one-shot (row gone).
#[tokio::test]
async fn external_schedule_claim_over_http() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/schedule",
        &token,
        json!({
            "db": name,
            "when": {"type": "afterMs", "ms": 0},
            "txn": {"steps": []},
            "external": true,
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let id = body["id"].as_str().expect("schedule id").to_string();

    let resp = api_post(addr, "/api/schedules", &token, json!({"db": name})).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let listed = body["schedules"].as_array().expect("schedules array");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["id"], json!(id));
    assert_eq!(listed[0]["external"], json!(true));

    // The claim assigns generation 1 with a stamped lease deadline.
    let resp = api_post(
        addr,
        "/api/schedule/claim",
        &token,
        json!({"db": name, "limit": 8, "leaseMs": 1_000}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let jobs = body["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["id"], json!(id));
    assert_eq!(jobs[0]["kind"], json!("oneshot"));
    assert_eq!(jobs[0]["leaseGeneration"], json!(1));
    assert!(jobs[0]["leaseDeadlineMs"].as_i64().expect("deadline") > 0);

    // Once the 1s lease (the surface's minimum) expires the job is
    // re-claimable, and the fencing token only ever increases.
    let mut gen2 = 0i64;
    for _ in 0..30 {
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let resp = api_post(
            addr,
            "/api/schedule/claim",
            &token,
            json!({"db": name, "limit": 8, "leaseMs": 1_000}),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = resp.json().await?;
        let jobs = body["jobs"].as_array().expect("jobs array");
        if !jobs.is_empty() {
            gen2 = jobs[0]["leaseGeneration"].as_i64().expect("generation");
            break;
        }
    }
    assert!(gen2 > 1, "re-claim must bump the generation past 1");

    // The generation-1 token is now stale: its complete is a 409 CONFLICT,
    // never a silent no-op against the new lease.
    let resp = api_post(
        addr,
        &format!("/api/schedule/{id}/complete"),
        &token,
        json!({"db": name, "lease": 1}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "CONFLICT");

    // The current generation completes the job; a one-shot's success deletes
    // the row, so the final list is empty.
    let resp = api_post(
        addr,
        &format!("/api/schedule/{id}/complete"),
        &token,
        json!({"db": name, "lease": gen2}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["ok"], json!(true));

    let resp = api_post(addr, "/api/schedules", &token, json!({"db": name})).await;
    let body: serde_json::Value = resp.json().await?;
    assert!(
        body["schedules"]
            .as_array()
            .expect("schedules array")
            .is_empty()
    );

    Ok(())
}

// (k3) The claim response carries the cron timezone: an external cron job
// created with `tz` claims with `tz` echoed — the field five client mirrors
// already document but the wire struct never delivered — while a tz-less job
// omits the key entirely.
#[tokio::test]
async fn schedule_claim_response_carries_tz_http() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    // A cron job whose next fire is far away; its row is backdated so the
    // external claim (due_at <= now) picks it up alongside a due-now
    // tz-less one-shot for the omission arm.
    let resp = api_post(
        addr,
        "/api/schedule",
        &token,
        json!({
            "db": name,
            "when": {"type": "cron", "expr": "0 5 * * *", "tz": "America/Los_Angeles"},
            "txn": {"steps": []},
            "external": true,
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let cron_id = body["id"].as_str().expect("schedule id").to_string();

    let resp = api_post(
        addr,
        "/api/schedule",
        &token,
        json!({
            "db": name,
            "when": {"type": "afterMs", "ms": 0},
            "txn": {"steps": []},
            "external": true,
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let schema = rtdb_server::ddl::pg_schema(&name);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns SET due_at = 0 WHERE id = $1"
    )))
    .bind(&cron_id)
    .execute(&state.pool)
    .await?;

    let resp = api_post(
        addr,
        "/api/schedule/claim",
        &token,
        json!({"db": name, "limit": 8, "leaseMs": 1_000}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let jobs = body["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 2);
    // The cron job echoes its timezone.
    assert_eq!(jobs[0]["id"], json!(cron_id));
    assert_eq!(jobs[0]["tz"], json!("America/Los_Angeles"));
    assert!(jobs[0]["cron"].is_string());
    // The tz-less one-shot omits the key (skip_serializing_if), matching
    // the wire shape every client mirror decodes.
    assert_eq!(jobs[1]["kind"], json!("oneshot"));
    assert!(
        jobs[1].get("tz").is_none(),
        "tz must be omitted when the job declares none"
    );

    Ok(())
}

// (l) negative afterMs is rejected before any row is written.
#[tokio::test]
async fn schedule_rejects_negative_after_ms_http() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/schedule",
        &token,
        json!({
            "db": name,
            "when": {"type": "afterMs", "ms": -1},
            "txn": {"steps": []},
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    // No row was written.
    let resp = api_post(addr, "/api/schedules", &token, json!({"db": name})).await;
    let body: serde_json::Value = resp.json().await?;
    assert!(
        body["schedules"]
            .as_array()
            .expect("schedules array")
            .is_empty()
    );

    Ok(())
}

// (l2) a non-positive or over-cap everyMs on an interval schedule is rejected
// before any row is written.
#[tokio::test]
async fn schedule_rejects_bad_every_ms_http() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    for bad in [0i64, -1, rtdb_server::scheduler::MAX_EVERY_MS + 1] {
        let resp = api_post(
            addr,
            "/api/schedule",
            &token,
            json!({
                "db": name,
                "when": {"type": "interval", "everyMs": bad},
                "txn": {"steps": []},
            }),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "BAD_REQUEST");
    }

    // No row was written.
    let resp = api_post(addr, "/api/schedules", &token, json!({"db": name})).await;
    let body: serde_json::Value = resp.json().await?;
    assert!(
        body["schedules"]
            .as_array()
            .expect("schedules array")
            .is_empty()
    );

    Ok(())
}

// (j2) authorize's User branch rejects a session whose expiry has passed,
// even for an allowlisted email — the email is added to the allowlist first
// so expiry is the only possible reason for rejection.
#[tokio::test]
async fn authorize_user_branch_rejects_expired_session() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": name, "action": "add", "email": "user@example.com"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let expired = Principal::User {
        user_id: "u1".to_string(),
        email: Some("user@example.com".to_string()),
        name: None,
        expires_at: db::now_ms() - 1,
        anonymous: false,
        github_id: None,
        github_login: None,
        session_hash: None,
        session_id: None,
    };
    let err = authorize(&state.pool, &expired, &name)
        .await
        .expect_err("expired session should be unauthorized even when allowlisted");
    assert_eq!(err.code, ErrorCode::Unauthorized);

    Ok(())
}

// (m) POST /api/query-batch runs all queries against the same db as the same
// principal and returns aligned per-slot outcomes. Per-query execution errors
// land in their own slot (`ok:false` + envelope) and don't fail the batch; the
// db-level bearer/authorize gate still returns the normal status for the whole
// request.
#[tokio::test]
async fn batch_query_returns_aligned_results_and_isolates_per_query_errors() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    // Seed one workItem + one project to read back.
    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": {"steps": [
            {"op": "insert", "table": "workItems", "doc": {
                "projectId": "0".repeat(32), "title": "first", "status": "backlog",
                "order": 1.0, "completedAt": null}},
            {"op": "insert", "table": "projects", "doc": {
                "name": "P1", "status": "active", "tags": [], "updatedAt": 0}}
        ]}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Two valid queries → aligned ok slots with expected raw results.
    let resp = api_post(
        addr,
        "/api/query-batch",
        &token,
        json!({"db": name, "queries": [
            {"table": "workItems"},
            {"table": "projects", "count": true}
        ]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["ok"], json!(true));
    assert_eq!(results[0]["result"].as_array().expect("docs").len(), 1);
    assert_eq!(results[0]["result"][0]["title"], json!("first"));
    assert_eq!(results[1]["ok"], json!(true));
    assert_eq!(results[1]["result"], json!(1));
    // omit-when-None: `error` is absent on an ok slot.
    assert!(results[0].as_object().unwrap().get("error").is_none());

    // Middle query references an unknown table → its slot is `ok:false` with the
    // standard envelope, the surrounding slots are still `ok:true`, and the
    // batch itself still returns 200.
    let resp = api_post(
        addr,
        "/api/query-batch",
        &token,
        json!({"db": name, "queries": [
            {"table": "workItems"},
            {"table": "noSuchTable"},
            {"table": "projects", "count": true}
        ]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 3);
    assert_eq!(results[0]["ok"], json!(true));
    assert_eq!(results[1]["ok"], json!(false));
    let err = &results[1]["error"];
    assert!(err["code"].is_string(), "error slot carries a code: {err}");
    assert!(
        err["message"].is_string(),
        "error slot carries a message: {err}"
    );
    // omit-when-None: `result` is absent on an errored slot.
    assert!(results[1].as_object().unwrap().get("result").is_none());
    assert_eq!(results[2]["ok"], json!(true));
    assert_eq!(results[2]["result"], json!(1));

    Ok(())
}

// (m2) Empty `queries` is rejected with 400 before any query runs.
#[tokio::test]
async fn batch_query_rejects_empty_queries() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/query-batch",
        &token,
        json!({"db": name, "queries": []}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    Ok(())
}

// (m3) A bad bearer fails the whole batch with 401 — the db-level auth gate is
// request-scoped (resolved once, before any query runs), not per-slot.
#[tokio::test]
async fn batch_query_bad_token_is_unauthorized() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let resp = api_post(
        addr,
        "/api/query-batch",
        "bogus-token",
        json!({"db": name, "queries": [{"table": "workItems"}]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    Ok(())
}

// (m4) SEC-119: a batch with more than MAX_BATCH_QUERIES (64) entries is
// rejected with 400 BEFORE any work runs — including before the bearer/authorize
// gate, so an unauthenticated abuser cannot pin a worker with a 10k-query fan-out.
// A batch at exactly the cap is still accepted (boundary check).
#[tokio::test]
async fn batch_query_rejects_oversized_batch() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    // 65 queries — one over the cap. Built without a token to prove the cap
    // fires before the bearer gate (the empty-token path would otherwise 401).
    let queries: Vec<serde_json::Value> = (0..65)
        .map(|_| serde_json::json!({"table": "workItems"}))
        .collect();
    let resp = api_post(
        addr,
        "/api/query-batch",
        "ignored-no-matter-what",
        json!({"db": name, "queries": queries}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");
    // Error message names the cap so an operator reading the response knows
    // the limit exists and what it is.
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("exceeds maximum"),
        "response should mention the cap: {body}"
    );

    // 64 queries (exactly the cap) is accepted — proves the cap is `>`, not
    // `>=`. The queries don't need to resolve (workItems may not even exist);
    // we only assert the request is not 400'd at the gate.
    let (_, token) = mint_token(addr, &name).await;
    let queries: Vec<serde_json::Value> = (0..64)
        .map(|_| serde_json::json!({"table": "workItems"}))
        .collect();
    let resp = api_post(
        addr,
        "/api/query-batch",
        &token,
        json!({"db": name, "queries": queries}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["results"].as_array().expect("results").len(), 64);

    Ok(())
}

// (m5) POST /api/mutate-batch fans out N independent transactions in one round
// trip with per-entry isolation: an entry's execution error lands in its own
// `{index, ok:false, error}` slot and the surrounding entries still commit.
// Deliberately NOT atomic — an atomic multi-step write is what the txn DSL is
// for. Auth/read-only/rate-limit gates are request-scoped; the batch returns
// 200 with per-slot errors unless a gate itself fails.
#[tokio::test]
async fn batch_mutate_returns_aligned_results_and_isolates_per_entry_errors() -> anyhow::Result<()>
{
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/mutate-batch",
        &token,
        json!({"db": name, "txns": [
            {"txn": {"steps": [{"op": "insert", "table": "workItems", "doc": {
                "projectId": "0".repeat(32), "title": "batch-first", "status": "backlog",
                "order": 1.0, "completedAt": null}}]}},
            {"txn": {"steps": [{"op": "insert", "table": "noSuchTable", "doc": {"a": 1}}]}},
            {"txn": {"steps": [{"op": "insert", "table": "projects", "doc": {
                "name": "PB1", "status": "active", "tags": [], "updatedAt": 0}}]}}
        ]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 3);

    assert_eq!(results[0]["ok"], json!(true));
    assert_eq!(results[0]["results"][0]["id"].is_string(), json!(true));
    // omit-when-None: `error` is absent on an ok slot.
    assert!(results[0].as_object().unwrap().get("error").is_none());

    assert_eq!(results[1]["ok"], json!(false));
    let err = &results[1]["error"];
    assert!(err["code"].is_string(), "error slot carries a code: {err}");
    assert!(
        err["message"].is_string(),
        "error slot carries a message: {err}"
    );
    // omit-when-None: `results` is absent on an errored slot.
    assert!(results[1].as_object().unwrap().get("results").is_none());

    assert_eq!(results[2]["ok"], json!(true));
    assert_eq!(results[2]["results"][0]["id"].is_string(), json!(true));

    // The surviving entries committed — one failing entry did not roll back
    // the others (per-entry isolation, not a wrapping atomic txn).
    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    let body: serde_json::Value = resp.json().await?;
    let docs = body["result"].as_array().expect("docs");
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0]["title"], json!("batch-first"));
    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "projects", "count": true}}),
    )
    .await;
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["result"], json!(1));

    Ok(())
}

// (m6) Empty `txns` is rejected with 400 before anything runs.
#[tokio::test]
async fn batch_mutate_rejects_empty_txns() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/mutate-batch",
        &token,
        json!({"db": name, "txns": []}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    Ok(())
}

// (m7) SEC-119: a batch with more than MAX_BATCH_TXNS (64) entries is rejected
// with 400 BEFORE the bearer/authorize gate — an unauthenticated abuser cannot
// pin a worker with an N-txn fan-out. Exactly the cap is accepted.
#[tokio::test]
async fn batch_mutate_rejects_oversized_batch() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let entry = serde_json::json!({"txn": {"steps": [
        {"op": "insert", "table": "workItems", "doc": {
            "projectId": "0".repeat(32), "title": "b", "status": "backlog",
            "order": 1.0, "completedAt": null}}
    ]}});
    let txns: Vec<serde_json::Value> = (0..65).map(|_| entry.clone()).collect();
    let resp = api_post(
        addr,
        "/api/mutate-batch",
        "ignored-no-matter-what",
        json!({"db": name, "txns": txns}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("exceeds maximum"),
        "response should mention the cap: {body}"
    );

    // 64 entries (exactly the cap) is accepted — proves the cap is `>`, not
    // `>=`. All 64 land (the fixture schema has workItems).
    let (_, token) = mint_token(addr, &name).await;
    let txns: Vec<serde_json::Value> = (0..64).map(|_| entry.clone()).collect();
    let resp = api_post(
        addr,
        "/api/mutate-batch",
        &token,
        json!({"db": name, "txns": txns}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results");
    assert_eq!(results.len(), 64);
    assert!(results.iter().all(|r| r["ok"] == json!(true)));

    Ok(())
}

// (m8) Each entry's idempotencyKey dedupes through the per-db dedup table: a
// repeat batch replays the first outcomes instead of re-executing.
#[tokio::test]
async fn batch_mutate_per_entry_idempotency_key_dedupes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let body = json!({"db": name, "txns": [
        {"txn": insert_work_item_txn(), "idempotencyKey": "batch-key"}
    ]});

    let resp = api_post(addr, "/api/mutate-batch", &token, body.clone()).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let first: serde_json::Value = resp.json().await?;

    let resp = api_post(addr, "/api/mutate-batch", &token, body).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let second: serde_json::Value = resp.json().await?;

    assert_eq!(first, second);

    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["result"].as_array().expect("results array").len(), 1);

    Ok(())
}

// (n) A read-only machine token cannot mutate (403 Forbidden) but can still
// query the same db. The token is minted directly with read_only=true via
// auth::tokens::mint_token (the /admin/mint-token endpoint doesn't yet expose
// the flag), then exercised over the real HTTP path.
#[tokio::test]
async fn read_only_token_cannot_mutate_but_can_query() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let (_id, ro_token) =
        rtdb_server::auth::tokens::mint_token(&state.pool, &name, "ro", None, true, None)
            .await
            .expect("mint read-only token");

    // Mutate is forbidden.
    let resp = api_post(
        addr,
        "/api/mutate",
        &ro_token,
        json!({"db": name, "txn": insert_work_item_txn()}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "FORBIDDEN");

    // Query is allowed (no rows, but must not be 403).
    let resp = api_post(
        addr,
        "/api/query",
        &ro_token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    assert_ne!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    Ok(())
}

// (n2) A read-only machine token cannot upload to storage (403 Forbidden).
// Verifies the storage-upload write gate. Uses a raw body (storage uploads
// don't use ApiJson) and the same directly-minted read-only token.
#[tokio::test]
async fn read_only_token_cannot_upload_storage() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let (_id, ro_token) =
        rtdb_server::auth::tokens::mint_token(&state.pool, &name, "ro", None, true, None)
            .await
            .expect("mint read-only token");

    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{name}"))
        .header("Authorization", format!("Bearer {ro_token}"))
        .header("Content-Type", "application/octet-stream")
        .body(b"hello".to_vec())
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    Ok(())
}

// (n3) A read-only machine token cannot manage scheduled jobs: each of the
// three :id manage routes (pause/resume/cancel) returns 403 FORBIDDEN. The
// job is created by a full-access token, then a directly-minted read-only
// token (read_only=true via auth::tokens::mint_token, since /admin/mint-token
// doesn't expose the flag) attempts to tamper with it. Gates the
// scheduler-management path that ENH-005 left open after gating schedule-create.
#[tokio::test]
async fn read_only_token_cannot_manage_schedule() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    // Create the job with a full-access token (far-future afterMs so the
    // scheduler, which isn't spawned for this db during the test, never drains it).
    let resp = api_post(
        addr,
        "/api/schedule",
        &token,
        json!({
            "db": name,
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": insert_work_item_txn(),
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let id = body["id"].as_str().expect("schedule id").to_string();

    let (_id, ro_token) =
        rtdb_server::auth::tokens::mint_token(&state.pool, &name, "ro", None, true, None)
            .await
            .expect("mint read-only token");

    for op in &["pause", "resume", "cancel"] {
        let resp = api_post(
            addr,
            &format!("/api/schedule/{id}/{op}"),
            &ro_token,
            json!({"db": name}),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "FORBIDDEN");
    }

    Ok(())
}

/// Drive `/api/query` and `/api/mutate` with an unresolvable bearer and
/// assert each answers the retryable `OVERLOADED` 503, never a 500.
async fn assert_data_plane_answers_overloaded(
    client: &reqwest::Client,
    addr: SocketAddr,
    label: &str,
) -> anyhow::Result<()> {
    for (path, body) in [
        (
            "/api/query",
            json!({"db": "anydb", "query": {"table": "workItems"}}),
        ),
        (
            "/api/mutate",
            json!({"db": "anydb", "txn": insert_work_item_txn()}),
        ),
    ] {
        let resp = client
            .post(format!("http://{addr}{path}"))
            .header("Authorization", "Bearer bogus-token")
            .json(&body)
            .send()
            .await?;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "{label} {path}"
        );
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "OVERLOADED", "{label} {path}");
        assert_eq!(
            body["message"], "server is overloaded; retry with backoff",
            "{label} {path}"
        );
        assert!(body.get("retryAfter").is_none(), "{label} {path}");

        // The admin control plane shares the classification.
        let resp = client
            .get(format!("http://{addr}/admin/dbs"))
            .header("Authorization", "Bearer test-admin-key")
            .send()
            .await?;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "{label} {path}"
        );
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "OVERLOADED", "{label} admin/dbs");
    }

    // `/healthz` reports the same condition as `postgres: false` at the same
    // moment — the data plane and the probe must agree on what happened.
    let resp = client.get(format!("http://{addr}/healthz")).send().await?;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
        "{label} healthz"
    );
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["postgres"], false, "{label} healthz");
    Ok(())
}

// RT-020: a data-plane request while the backing Postgres is unreachable
// (stopped container, dropped connection) is an availability condition, not a
// server bug. It used to answer 500 `INTERNAL`, which clients treat as
// non-retryable; it now answers the same retryable `OVERLOADED`/503 as a
// pool-acquire timeout, with a static message that leaks no driver text.
#[tokio::test]
async fn postgres_outage_answers_overloaded_503_not_internal_500() -> anyhow::Result<()> {
    let client = reqwest::Client::new();

    // Scenario 1 — Postgres never reachable: a lazily-connected pool aimed at
    // a host that cannot resolve (the `.invalid` TLD is reserved for this), so
    // every acquire fails in `sqlx::Error::Io`. A refused *port* is not used on
    // purpose: sqlx retries `ConnectionRefused` with backoff until the acquire
    // timeout, which surfaces as `PoolTimedOut` — the pre-existing path.
    let mut config = crate::common::test_config();
    config.database_url =
        "postgres://nobody:nobody@rtdb-no-such-host.invalid:5432/postgres".to_string();
    let options: sqlx::postgres::PgConnectOptions = config.database_url.parse()?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        // Only a bound: a resolver that somehow answers for `.invalid` would
        // otherwise wait out the 30 s default on each request.
        .acquire_timeout(std::time::Duration::from_secs(3))
        .connect_lazy_with(options);
    let state = rtdb_server::AppState::new(pool, config, crate::common::test_hot());
    let _bg = crate::common::background_guard(&state);
    let addr = spawn_app(state).await;
    assert_data_plane_answers_overloaded(&client, addr, "unreachable postgres").await?;

    // Scenario 2 — Postgres was reachable and went away mid-life: a live
    // server whose pool is closed, so every acquire fails in `PoolClosed`.
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let _db = fresh_db(&state).await;
    state.pool.close().await;
    assert_data_plane_answers_overloaded(&client, addr, "closed pool").await?;

    Ok(())
}

// RT-140: one slot that fails to DESERIALIZE (unknown query key) is isolated
// into its own `{ok:false, error:{code:"BAD_REQUEST"}}` slot — the batch
// returns 200 and the valid slot still runs. Pre-fix the whole request 400'd
// at the body extractor and no slot was answered.
#[tokio::test]
async fn batch_query_isolates_per_slot_deserialization_errors() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/query-batch",
        &token,
        json!({"db": name, "queries": [
            {"table": "workItems"},
            {"table": "workItems", "terminal": "bogus"}
        ]}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "one bad slot must not fail the whole batch"
    );
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["ok"], json!(true));
    assert!(results[0]["result"].is_array(), "valid slot still ran");
    assert_eq!(results[1]["ok"], json!(false));
    assert_eq!(results[1]["error"]["code"], json!("BAD_REQUEST"));
    assert!(
        results[1]["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("terminal"),
        "slot error names the offending field: {}",
        results[1]
    );
    Ok(())
}

// RT-140 mirror for the write transport: an entry with an unknown step op is
// answered `{ok:false, error:BAD_REQUEST}` in its own slot while slot 0's
// insert still commits. Pre-fix the whole request 400'd and nothing committed.
#[tokio::test]
async fn batch_mutate_isolates_per_entry_deserialization_errors() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let resp = api_post(
        addr,
        "/api/mutate-batch",
        &token,
        json!({"db": name, "txns": [
            {"txn": insert_work_item_txn()},
            {"txn": {"steps": [{"op": "bogus"}]}}
        ]}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "one bad entry must not fail the whole batch"
    );
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["ok"], json!(true));
    assert_eq!(results[1]["ok"], json!(false));
    assert_eq!(results[1]["error"]["code"], json!("BAD_REQUEST"));
    assert!(
        results[1]["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("op"),
        "slot error names the offending field: {}",
        results[1]
    );

    // Slot 0's write committed despite slot 1's bad entry.
    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let docs = body["result"].as_array().expect("docs");
    assert_eq!(docs.len(), 1, "the valid entry committed: {body}");

    Ok(())
}

// IMP-027: auth-first ordering on the JSON API. An unauthenticated caller is
// answered 401 before the body is parsed, so `{}` (missing `db`) no longer
// leaks serde's field text — `authed` is the first gate, as on `/admin/*`.
// An AUTHENTICATED caller keeps the 400 body-parse answer.
#[tokio::test]
async fn unauthenticated_garbage_body_answers_auth_error_first() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let _name = fresh_db(&state).await;

    // No Authorization header + `{}`: 401 UNAUTHORIZED, not the serde 400
    // (pre-fix this answered "missing field `db` at line 1 column 2").
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "UNAUTHORIZED");

    // Valid token + the same garbage body keeps the current 400 behavior.
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .header("Authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");

    Ok(())
}
