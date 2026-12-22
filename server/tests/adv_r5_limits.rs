//! Round-5 adversarial fix-train regression tests (limits area): RT-205 (a
//! denied mutate must not earn the replay exemption), RT-235 (bulk delete
//! honors `insertOnly`), IMP-058 (strict access-toggle PATCH bodies) and
//! IMP-067 (an over-limit JSON body names the limit).
//! One module of the single server integration-test binary (see main.rs).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
use rtdb_server::AppState;
use rtdb_server::db::create_database;
use serde_json::{Value, json};

use crate::common::{
    TestDb, admin_get, admin_post, spawn_app, test_state, test_state_with_rate_limits, wait_until,
    wrap_test_db,
};

/// Pins the limiter's clock mid-minute so a boundary-exact sequence cannot
/// straddle a rollover; Drop restores the wall clock.
struct PinnedMinute;

impl PinnedMinute {
    fn pin() -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs();
        rtdb_server::rate_limit::pin_rate_limit_clock((now / 60) * 60 + 30);
        PinnedMinute
    }
}

impl Drop for PinnedMinute {
    fn drop(&mut self) {
        rtdb_server::rate_limit::unpin_rate_limit_clock();
    }
}

/// A bare database with one `insertOnly` table and one plain table, plus a
/// machine token for it.
async fn setup(state: &Arc<AppState>, addr: SocketAddr) -> (TestDb, String, String) {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    create_database(&state.pool, &name)
        .await
        .expect("create db");
    let guard = wrap_test_db(name.clone());
    let push = admin_post(
        addr,
        "/admin/push-schema",
        json!({"db": name, "schema": {"tables": {
            "events": {
                "fields": {"kind": {"type": "string"}},
                "indexes": [{"name": "by_kind", "fields": ["kind"]}],
                "insertOnly": true
            },
            "items": {
                "fields": {"kind": {"type": "string"}},
                "indexes": [{"name": "by_kind", "fields": ["kind"]}]
            }
        }}}),
    )
    .await;
    assert_eq!(push.status(), StatusCode::OK, "push-schema");
    let mint = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": name, "name": "adv-r5-limits"}),
    )
    .await;
    assert_eq!(mint.status(), StatusCode::OK, "mint-token");
    let body: Value = mint.json().await.expect("mint-token body");
    let token = body["token"].as_str().expect("token").to_string();
    (guard, name, token)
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

async fn row_count(addr: SocketAddr, token: &str, db: &str, table: &str) -> usize {
    let resp = api_post(
        addr,
        "/api/query",
        token,
        json!({"db": db, "query": {"table": table}}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK, "query {table}");
    let body: Value = resp.json().await.expect("query body");
    body["result"].as_array().expect("result array").len()
}

fn insert(db: &str, table: &str, key: &str) -> Value {
    json!({
        "db": db,
        "txn": {"steps": [{"op": "insert", "table": table, "doc": {"kind": "k"}}]},
        "idempotencyKey": key
    })
}

#[tokio::test]
async fn rt205_denied_mutate_key_is_not_exempt_on_resubmit() {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(2, 0).await;
    let addr = spawn_app(state.clone()).await;
    let (_guard, db, token) = setup(&state, addr).await;
    let send = |key: &'static str| api_post(addr, "/api/mutate", &token, insert(&db, "items", key));

    let first = send("k1").await;
    assert_eq!(first.status(), StatusCode::OK);
    let first: Value = first.json().await.expect("first body");
    let replay = send("k1").await;
    assert_eq!(replay.status(), StatusCode::OK, "admitted key replays");
    let replay: Value = replay.json().await.expect("replay body");
    assert_eq!(first, replay);
    assert_eq!(send("k2").await.status(), StatusCode::OK);

    assert_eq!(send("k3").await.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        send("k3").await.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "a denied key must not be recorded as a replay"
    );
    assert_eq!(
        send("k1").await.status(),
        StatusCode::OK,
        "an admitted key stays exempt above the ceiling"
    );
}

#[tokio::test]
async fn rt235_bulk_delete_refuses_insert_only_table() {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let (_guard, db, token) = setup(&state, addr).await;
    for table in ["events", "items"] {
        for key in ["a", "b"] {
            let resp = api_post(
                addr,
                "/api/mutate",
                &token,
                insert(&db, table, &format!("{table}-{key}")),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "insert {table}");
        }
    }
    let bulk = |table: &str| {
        json!({"db": db, "table": table,
               "filter": {"op": "eq", "field": "kind", "value": "k"}})
    };

    let resp = api_post(addr, "/api/bulk/delete", &token, bulk("events")).await;
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = resp.json().await.expect("error body");
    assert_eq!(body["code"], json!("SCHEMA_VIOLATION"));
    assert_eq!(row_count(addr, &token, db.as_str(), "events").await, 2);

    let resp = api_post(addr, "/api/bulk/delete", &token, bulk("items")).await;
    assert_eq!(resp.status(), StatusCode::OK, "plain table still works");
    assert!(
        wait_until(Duration::from_secs(10), || async {
            row_count(addr, &token, db.as_str(), "items").await == 0
        })
        .await,
        "bulk delete of the plain table did not finish"
    );
}

#[tokio::test]
async fn imp058_access_toggle_patches_reject_unknown_fields() {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let (_guard, db, _token) = setup(&state, addr).await;

    for route in ["anonymous-access", "verified-email-access"] {
        let path = format!("/admin/db/{}/{route}", db.as_str());
        let before: Value = admin_get(addr, &path).await.json().await.expect("GET");
        let resp = reqwest::Client::new()
            .patch(format!("http://{addr}{path}"))
            .header("Authorization", "Bearer test-admin-key")
            .json(&json!({"enabled": true, "zz": 1}))
            .send()
            .await
            .expect("PATCH");
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{route}");
        let body: Value = resp.json().await.expect("error body");
        assert_eq!(body["code"], json!("BAD_REQUEST"), "{route}");
        assert!(
            body["message"].as_str().is_some_and(|m| m.contains("zz")),
            "{route}: {body}"
        );
        let after: Value = admin_get(addr, &path).await.json().await.expect("GET");
        assert_eq!(before, after, "{route}: flag must be unchanged");
    }

    let resp = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/db/{}/readonly", db.as_str()))
        .header("Authorization", "Bearer test-admin-key")
        .json(&json!({"readOnly": true, "zz": 1}))
        .send()
        .await
        .expect("PATCH readonly");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "readonly");
}

#[tokio::test]
async fn imp067_over_limit_json_body_is_payload_too_large() {
    const LIMIT: usize = 2 * 1024 * 1024;
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let (_guard, db, token) = setup(&state, addr).await;
    // Trailing whitespace pads to an exact length with a tiny document. Only
    // just over the limit: a much larger upload can be cut off before the
    // client reads the response.
    let post = |len: usize| {
        let mut raw = json!({"db": db.as_str(), "txn": {"steps": [
            {"op": "insert", "table": "items", "doc": {"kind": "k"}}
        ]}})
        .to_string();
        raw.push_str(&" ".repeat(len - raw.len()));
        reqwest::Client::new()
            .post(format!("http://{addr}/api/mutate"))
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .body(raw)
            .send()
    };

    let resp = post(LIMIT).await.expect("send at-limit body");
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "a body at the limit is accepted"
    );

    let resp = post(LIMIT + 1).await.expect("send over-limit body");
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let error: Value = resp.json().await.expect("error body");
    assert_eq!(error["code"], json!("PAYLOAD_TOO_LARGE"));
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|m| m.contains(&LIMIT.to_string())),
        "{error}"
    );
}
