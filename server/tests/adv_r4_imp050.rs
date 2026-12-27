//! IMP-050 integration tests: a machine token's scheduled jobs must stop and
//! be flagged when the token is revoked, expires, or is narrowed out of the
//! job's tables — and the admin read surface exposes the enqueuer token id
//! (with a `?token=` filter) so an operator can find a dead credential's
//! jobs from the token record alone.
//!
//! On the pre-fix code every test here fails: the interval/one-shot job keeps
//! firing as the bypass principal after `POST /admin/revoke-token` or a
//! `PATCH /admin/token` narrowing (the row stays `pending`, documents land,
//! and no row carries the token id), so the `errored`/count assertions fail.

use crate::common::{admin_get, admin_post, spawn_app, test_state, wait_until, wrap_test_db};
use rtdb_server::protocol::ScheduleStatus;
use rtdb_server::scheduler;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

/// Two tables so a token can be narrowed from one to the other.
fn two_table_schema() -> serde_json::Value {
    json!({"tables": {
        "t": {"fields": {"k": {"type": "string"}}},
        "other": {"fields": {"k": {"type": "string"}}}
    }})
}

async fn setup() -> (
    SocketAddr,
    Arc<rtdb_server::AppState>,
    crate::common::TestDb,
) {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // A BARE database (wrap_test_db, not fresh_db): fresh_db seeds the kanban
    // fixture, and this test's two-table schema is not additive over it.
    let db_name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &db_name)
        .await
        .expect("create db");
    let db = wrap_test_db(db_name);
    let push = admin_post(
        addr,
        "/admin/push-schema",
        json!({"db": db.as_str(), "schema": two_table_schema()}),
    )
    .await;
    assert_eq!(push.status(), reqwest::StatusCode::OK, "push-schema failed");
    (addr, state, db)
}

/// Mints a machine token scoped to table `t`; returns `(tokenId, plaintext)`.
async fn mint_scoped_token(addr: SocketAddr, db: &str) -> (String, String) {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "imp050", "tables": ["t"]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json");
    (
        body["tokenId"].as_str().expect("tokenId").to_string(),
        body["token"].as_str().expect("token").to_string(),
    )
}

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

async fn admin_patch(addr: SocketAddr, path: &str, body: serde_json::Value) -> reqwest::Response {
    reqwest::Client::new()
        .patch(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&body)
        .send()
        .await
        .expect("send admin patch")
}

/// Row count in table `t` via the admin bypass query.
async fn t_count(addr: SocketAddr, db: &str) -> usize {
    let resp = admin_post(
        addr,
        &format!("/admin/db/{db}/query"),
        json!({"query": {"table": "t"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json");
    body["result"].as_array().map(|a| a.len()).unwrap_or(0)
}

/// (IMP-050 / finding steps) A scoped token's INTERVAL job stops the moment
/// its token is revoked: the next due fire is refused (terminal `error` row
/// naming the revoked token), no document lands, and the row stays refused
/// across further poll windows. On the pre-fix code this job kept firing as
/// the bypass principal forever (t count grows, row stays `pending`).
#[tokio::test]
async fn revoked_token_stops_and_flags_its_interval_job() -> anyhow::Result<()> {
    let (addr, state, db) = setup().await;
    let (token_id, plaintext) = mint_scoped_token(addr, db.as_str()).await;

    // First window due in 5s: the revoke lands well before it, so every
    // fire attempt hits the refused path.
    let resp = api_post(
        addr,
        "/api/schedule",
        &plaintext,
        json!({
            "db": db.as_str(),
            "when": {"type": "interval", "everyMs": 5000},
            "txn": {"steps": [{"op": "insert", "table": "t", "doc": {"k": "tick"}}]},
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let schedule_id = body["id"].as_str().expect("id").to_string();

    // Revoke + confirm the credential itself is dead (the finding's probe).
    let r = admin_post(addr, "/admin/revoke-token", json!({"tokenId": token_id})).await;
    assert_eq!(r.status(), reqwest::StatusCode::OK, "revoke-token");
    let dead = api_post(
        addr,
        "/api/mutate",
        &plaintext,
        json!({"db": db.as_str(), "txn": {"steps": [{"op": "insert", "table": "t", "doc": {"k": "direct"}}]}}),
    )
    .await;
    assert_eq!(dead.status(), reqwest::StatusCode::UNAUTHORIZED);

    // The next due fire refuses: the row goes terminal `error`.
    let errored = wait_until(Duration::from_secs(12), || async {
        matches!(
            scheduler::list_admin_rows(&state.pool, db.as_str(), Some(&token_id)).await,
            Ok(ref rows) if rows.iter().any(
                |row| row.info.id == schedule_id && row.info.status == ScheduleStatus::Error
            )
        )
    })
    .await;
    let jobs = scheduler::list_admin_rows(&state.pool, db.as_str(), None)
        .await?
        .into_iter()
        .map(|row| (row.info.id, row.info.status, row.enqueuer_token))
        .collect::<Vec<_>>();
    assert!(
        errored,
        "revoked token's job must be refused and flagged; jobs={jobs:?}"
    );

    let rows = scheduler::list_admin_rows(&state.pool, db.as_str(), Some(&token_id)).await?;
    let row = rows
        .iter()
        .find(|row| row.info.id == schedule_id)
        .expect("row remains");
    assert_eq!(row.enqueuer_token.as_deref(), Some(token_id.as_str()));
    let last_error = row.info.last_error.as_deref().unwrap_or("");
    assert!(
        last_error.contains("revoked"),
        "last_error must name the revoked enqueuer token: {last_error:?}"
    );

    // Nothing landed from the refused fire, and nothing from the next one.
    assert_eq!(t_count(addr, db.as_str()).await, 0);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(t_count(addr, db.as_str()).await, 0);
    Ok(())
}

/// (IMP-050) Narrowing a token (`PATCH /admin/token`) stops a pending job
/// whose steps leave the new allowlist: the fire re-runs the enqueue-time
/// table gate against the token's CURRENT tables and marks the row `error`.
#[tokio::test]
async fn narrowed_token_scope_stops_out_of_scope_job() -> anyhow::Result<()> {
    let (addr, state, db) = setup().await;
    let (token_id, plaintext) = mint_scoped_token(addr, db.as_str()).await;

    // One-shot due in 6s; the narrowing PATCH lands well before it fires.
    let resp = api_post(
        addr,
        "/api/schedule",
        &plaintext,
        json!({
            "db": db.as_str(),
            "when": {"type": "afterMs", "ms": 6000},
            "txn": {"steps": [{"op": "insert", "table": "t", "doc": {"k": "AFTER-NARROW"}}]},
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let schedule_id = body["id"].as_str().expect("id").to_string();

    let r = admin_patch(
        addr,
        &format!("/admin/token/{token_id}"),
        json!({"tables": ["other"]}),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::OK, "patch token");

    let errored = wait_until(Duration::from_secs(12), || async {
        matches!(
            scheduler::list_admin_rows(&state.pool, db.as_str(), None).await,
            Ok(ref rows) if rows.iter().any(
                |row| row.info.id == schedule_id && row.info.status == ScheduleStatus::Error
            )
        )
    })
    .await;
    assert!(errored, "narrowed token's job must stop and be flagged");

    let rows = scheduler::list_admin_rows(&state.pool, db.as_str(), None).await?;
    let row = rows
        .iter()
        .find(|row| row.info.id == schedule_id)
        .expect("row remains");
    let last_error = row.info.last_error.as_deref().unwrap_or("");
    assert!(
        last_error.contains("narrowed"),
        "last_error must name the narrowing: {last_error:?}"
    );
    // The out-of-scope write never happened.
    assert_eq!(t_count(addr, db.as_str()).await, 0);
    Ok(())
}

/// (IMP-050 exposure) The admin list carries `enqueuerToken` per row and the
/// `?token=<id>` query filters to one token's jobs. Admin-enqueued jobs
/// (bypass principal) carry no `enqueuerToken`, and the filter with an
/// unknown token id lists nothing.
#[tokio::test]
async fn admin_list_exposes_enqueuer_token_and_filters_by_it() -> anyhow::Result<()> {
    let (addr, _state, db) = setup().await;
    let (token_id, plaintext) = mint_scoped_token(addr, db.as_str()).await;

    // One job from the machine token, one from the admin bypass.
    let resp = api_post(
        addr,
        "/api/schedule",
        &plaintext,
        json!({
            "db": db.as_str(),
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": {"steps": [{"op": "insert", "table": "t", "doc": {"k": "from-token"}}]},
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let token_job: serde_json::Value = resp.json().await?;

    let admin_job = admin_post(
        addr,
        &format!("/admin/db/{}/schedules", db.as_str()),
        json!({
            "when": {"type": "afterMs", "ms": 3_600_000},
            "txn": {"steps": [{"op": "insert", "table": "t", "doc": {"k": "from-admin"}}]},
        }),
    )
    .await;
    assert_eq!(admin_job.status(), reqwest::StatusCode::OK);

    // Unfiltered: both rows, the token one carrying `enqueuerToken`.
    let resp = admin_get(addr, &format!("/admin/db/{}/schedules", db.as_str())).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let rows = body["schedules"].as_array().expect("schedules array");
    assert_eq!(rows.len(), 2, "both jobs listed; got {rows:?}");
    let token_row = rows
        .iter()
        .find(|r| r["id"] == token_job["id"])
        .expect("token job listed");
    assert_eq!(token_row["enqueuerToken"], json!(token_id));
    let admin_row = rows
        .iter()
        .find(|r| r["id"] != token_job["id"])
        .expect("admin job listed");
    assert!(
        admin_row.get("enqueuerToken").is_none(),
        "admin-enqueued job must not carry enqueuerToken; got {admin_row:?}"
    );

    // Filter by the token id: only the token's job.
    let resp = admin_get(
        addr,
        &format!("/admin/db/{}/schedules?token={}", db.as_str(), token_id),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let rows = body["schedules"].as_array().expect("schedules array");
    assert_eq!(rows.len(), 1, "only the token's job; got {rows:?}");
    assert_eq!(rows[0]["id"], token_job["id"]);
    assert_eq!(rows[0]["enqueuerToken"], json!(token_id));

    // An unknown token id lists nothing.
    let resp = admin_get(
        addr,
        &format!("/admin/db/{}/schedules?token=nonexistent", db.as_str()),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(
        body["schedules"].as_array().expect("schedules").len(),
        0,
        "unknown token filter must list nothing"
    );
    Ok(())
}

/// Regression guard: a LIVE token's job still fires as before — the new
/// fire-time re-check must not disturb healthy machine-token enqueues.
#[tokio::test]
async fn live_token_job_still_fires() -> anyhow::Result<()> {
    let (addr, _state, db) = setup().await;
    let (_token_id, plaintext) = mint_scoped_token(addr, db.as_str()).await;

    let resp = api_post(
        addr,
        "/api/schedule",
        &plaintext,
        json!({
            "db": db.as_str(),
            "when": {"type": "afterMs", "ms": 0},
            "txn": {"steps": [{"op": "insert", "table": "t", "doc": {"k": "live"}}]},
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let fired = wait_until(Duration::from_secs(10), || async {
        t_count(addr, db.as_str()).await == 1
    })
    .await;
    assert!(fired, "live token's job must still fire");
    Ok(())
}
