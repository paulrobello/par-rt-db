//! Regression tests from adversarial round 3 (build 72b17a36): the webhook group.
//! One module of the single server integration-test binary (see main.rs).
//!
//! RT-067 one hung receiver stalls every other webhook, RT-068 a disabled webhook
//! keeps delivering queued rows, RT-069 no stable delivery id, RT-070 delivery
//! never re-checks the SSRF policy, IMP-018 strict create/edit bodies.

use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::common::{
    admin_get, admin_post, admin_put, fresh_db, spawn_app, test_state_with_webhooks, wait_until,
};
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

#[derive(Clone, Debug)]
struct Seen {
    delivery_id: Option<String>,
    body: Value,
}

#[derive(Clone)]
struct ReceiverState {
    seen: Arc<Mutex<Vec<Seen>>>,
    requests: Arc<AtomicUsize>,
    /// Answer this many initial requests with a 500.
    fail_first: usize,
}

async fn receive(
    State(st): State<ReceiverState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> StatusCode {
    let n = st.requests.fetch_add(1, Ordering::SeqCst);
    st.seen.lock().await.push(Seen {
        delivery_id: headers
            .get("x-rtdb-delivery-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
    });
    if n < st.fail_first {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::OK
    }
}

struct Receiver {
    url: String,
    state: ReceiverState,
    task: JoinHandle<()>,
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn spawn_receiver(fail_first: usize) -> Receiver {
    let state = ReceiverState {
        seen: Arc::new(Mutex::new(Vec::new())),
        requests: Arc::new(AtomicUsize::new(0)),
        fail_first,
    };
    let app = Router::new()
        .route("/hook", axum::routing::post(receive))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind receiver");
    let addr = listener.local_addr().expect("receiver addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).into_future().await;
    });
    Receiver {
        url: format!("http://{addr}/hook"),
        state,
        task,
    }
}

/// A listener that accepts connections and never reads or answers, so every
/// request to it runs into the delivery timeout.
async fn spawn_hanging_receiver() -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind hanging receiver");
    let addr = listener.local_addr().expect("hanging receiver addr");
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    (addr, task)
}

async fn insert_project(addr: SocketAddr, db: &str, name: &str) -> String {
    let resp = admin_post(
        addr,
        &format!("/admin/db/{db}/mutate"),
        json!({"txn": {"steps": [{"op": "insert", "table": "projects", "doc": {
            "name": name, "status": "active", "tags": [], "updatedAt": 0
        }}]}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("mutate json");
    body["results"][0]["id"]
        .as_str()
        .expect("insert id")
        .to_string()
}

async fn create_webhook(addr: SocketAddr, db: &str, url: &str) -> i64 {
    let resp = admin_post(
        addr,
        &format!("/admin/db/{db}/webhooks"),
        json!({"url": url, "events": ["*"]}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "create webhook");
    resp.json::<Value>().await.expect("json")["id"]
        .as_i64()
        .expect("webhook id")
}

async fn row_status(pool: &sqlx::PgPool, webhook_id: i64) -> Vec<(i64, String, Option<String>)> {
    sqlx::query_as(
        "SELECT id, status, last_error FROM rtdb.webhook_deliveries \
         WHERE webhook_id = $1 ORDER BY id",
    )
    .bind(webhook_id)
    .fetch_all(pool)
    .await
    .expect("delivery rows")
}

// RT-067: ten queued deliveries to a receiver that never answers must not delay
// a delivery to a healthy webhook of another database.
#[tokio::test]
#[serial_test::serial]
async fn rt067_hung_receiver_does_not_stall_other_webhooks() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let slow_db = fresh_db(&state).await;
    let ok_db = fresh_db(&state).await;

    let (hang_addr, hang_task) = spawn_hanging_receiver().await;
    let healthy = spawn_receiver(0).await;
    let slow_id = create_webhook(addr, &slow_db, &format!("http://{hang_addr}/slow")).await;
    let ok_id = create_webhook(addr, &ok_db, &healthy.url).await;

    for i in 0..10 {
        insert_project(addr, &slow_db, &format!("slow{i}")).await;
    }
    let victim = insert_project(addr, &ok_db, "victim").await;

    let worker = tokio::spawn(rtdb_server::webhook::run_delivery_worker_for(
        pool.clone(),
        true,
        vec![slow_id, ok_id],
    ));
    let delivered = wait_until(Duration::from_secs(8), || async {
        healthy
            .state
            .seen
            .lock()
            .await
            .iter()
            .any(|s| s.body["docId"] == victim.as_str())
    })
    .await;
    worker.abort();
    hang_task.abort();
    // Other test processes drain the shared outbox; rows that hang for the
    // whole delivery timeout must not be left in it for them to pick up.
    sqlx::query("DELETE FROM rtdb.webhooks WHERE id = $1")
        .bind(slow_id)
        .execute(&pool)
        .await
        .expect("remove the hung webhook and its deliveries");
    assert!(
        delivered,
        "healthy webhook must be delivered while another webhook's receiver hangs"
    );
    Ok(())
}

// RT-068: queued rows of a paused webhook stay pending, send nothing, and
// resume when it is re-enabled.
#[tokio::test]
#[serial_test::serial]
async fn rt068_disabled_webhook_stops_queued_deliveries_until_reenabled() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(0).await;
    let id = create_webhook(addr, &db, &rx.url).await;
    insert_project(addr, &db, "queued").await;
    assert_eq!(row_status(&pool, id).await.len(), 1);

    let resp = admin_put(
        addr,
        &format!("/admin/db/{db}/webhooks/{id}"),
        json!({"enabled": false}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    for _ in 0..3 {
        rtdb_server::webhook::drain_once_for(&pool, true, &[id]).await?;
    }
    assert_eq!(
        rx.state.requests.load(Ordering::SeqCst),
        0,
        "a paused webhook must receive no requests"
    );
    assert_eq!(row_status(&pool, id).await[0].1, "pending");

    let resp = admin_put(
        addr,
        &format!("/admin/db/{db}/webhooks/{id}"),
        json!({"enabled": true}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let delivered = wait_until(Duration::from_secs(30), || async {
        rtdb_server::webhook::drain_once_for(&pool, true, &[id])
            .await
            .expect("drain");
        row_status(&pool, id).await[0].1 == "delivered"
    })
    .await;
    assert!(delivered, "re-enabled webhook resumes delivery");
    assert!(rx.state.requests.load(Ordering::SeqCst) >= 1);
    Ok(())
}

// RT-069: every delivery carries `X-Rtdb-Delivery-Id` = its outbox row id, distinct
// per event and unchanged across a retry of the same delivery.
#[tokio::test]
#[serial_test::serial]
async fn rt069_delivery_id_header_is_distinct_per_event_and_stable_across_retries()
-> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(1).await;
    let id = create_webhook(addr, &db, &rx.url).await;

    let doc = insert_project(addr, &db, "twice").await;
    let resp = admin_post(
        addr,
        &format!("/admin/db/{db}/mutate"),
        json!({"txn": {"steps": [
            {"op": "patch", "table": "projects", "id": doc, "fields": {"status": "paused"}},
            {"op": "patch", "table": "projects", "id": doc, "fields": {"name": "x"}}
        ]}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let row_ids: Vec<i64> = row_status(&pool, id).await.iter().map(|r| r.0).collect();
    assert_eq!(row_ids.len(), 3, "insert + two patches");

    // The forced 500 puts one row into `retrying` with a 2 s backoff; each
    // poll pulls retries forward and drains. Under a full-suite run a single
    // delivery can run into the 10 s delivery timeout, so the bound is 60 s.
    let done = wait_until(Duration::from_secs(60), || async {
        sqlx::query("UPDATE rtdb.webhook_deliveries SET next_attempt = 0 WHERE webhook_id = $1 AND status = 'retrying'")
            .bind(id)
            .execute(&pool)
            .await
            .expect("pull retries forward");
        rtdb_server::webhook::drain_once_for(&pool, true, &[id])
            .await
            .expect("drain");
        row_status(&pool, id).await.iter().all(|r| r.1 == "delivered")
    })
    .await;
    let rows = row_status(&pool, id).await;
    let requests = rx.state.requests.load(Ordering::SeqCst);
    assert!(
        done,
        "all deliveries eventually delivered; rows (id, status, last_error) = {rows:?}, requests seen by the receiver = {requests}"
    );

    let seen = rx.state.seen.lock().await.clone();
    let mut ids: Vec<i64> = seen
        .iter()
        .map(|s| {
            s.delivery_id
                .as_deref()
                .expect("X-Rtdb-Delivery-Id header present")
                .parse()
                .expect("numeric delivery id")
        })
        .collect();
    let first_failed = ids[0];
    assert!(
        ids.iter().filter(|i| **i == first_failed).count() >= 2,
        "the 500'd delivery is retried under the same id"
    );
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids, row_ids,
        "one distinct id per event, equal to the row id"
    );
    Ok(())
}

// RT-070: with the dev hatch off, a webhook registered while it was on neither
// sends to its http target nor retries: the row fails with a clear reason.
#[tokio::test]
#[serial_test::serial]
async fn rt070_delivery_rechecks_scheme_when_allow_http_is_off() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(0).await;
    let id = create_webhook(addr, &db, &rx.url).await;

    // Every test process drains the shared outbox, most with the escape hatch
    // on and they would deliver these rows. Enqueue them with a due time far
    // in the future so only this test's direct call reaches them.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let far_future = now_ms + 86_400_000;
    let mut deliveries = Vec::new();
    for name in ["blocked", "allowed"] {
        let (delivery_id,): (i64,) = sqlx::query_as(
            "INSERT INTO rtdb.webhook_deliveries \
             (webhook_id, payload, attempts, next_attempt, status) \
             VALUES ($1, $2, 0, $3, 'pending') RETURNING id",
        )
        .bind(id)
        .bind(json!({ "db": db.as_str(), "table": "projects", "docId": name }))
        .bind(far_future)
        .fetch_one(&pool)
        .await
        .expect("enqueue delivery");
        deliveries.push(delivery_id);
    }

    rtdb_server::webhook::deliver_row_for_test(&pool, false, deliveries[0])
        .await
        .expect("deliver with the policy on");
    assert_eq!(
        rx.state.requests.load(Ordering::SeqCst),
        0,
        "no request may reach an http target when allow_http is off"
    );
    let rows = row_status(&pool, id).await;
    assert_eq!(
        rows[0].1, "failed",
        "the blocked delivery is failed, not retried"
    );
    let err = rows[0].2.clone().unwrap_or_default();
    assert!(
        err.contains("delivery blocked") && err.contains("https"),
        "last_error names the blocked target: {err}"
    );

    rtdb_server::webhook::deliver_row_for_test(&pool, true, deliveries[1])
        .await
        .expect("deliver with the policy off");
    assert_eq!(rx.state.requests.load(Ordering::SeqCst), 1);
    assert_eq!(row_status(&pool, id).await[1].1, "delivered");
    Ok(())
}

// IMP-018: strict bodies, schema-checked table filter, normalized URL.
#[tokio::test]
#[serial_test::serial]
async fn imp018_create_and_edit_reject_bad_bodies_and_store_normalized_url() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let create = format!("/admin/db/{db}/webhooks");
    let ok_url = "http://127.0.0.1:9093/u";

    for body in [
        json!({"url": ok_url, "events": ["*"], "bogus": true}),
        json!({"url": ok_url, "table": "zzz"}),
        json!({"url": "http://127.0.0.1:9093/f\r\nX: y"}),
    ] {
        let resp = admin_post(addr, &create, body.clone()).await;
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(resp.json::<Value>().await?["code"], "BAD_REQUEST");
    }

    let resp = admin_post(
        addr,
        &create,
        json!({"url": "HTTP://127.0.0.1:9093/U", "table": "projects"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let id = resp.json::<Value>().await?["id"].as_i64().expect("id");
    let listed: Value = admin_get(addr, &create).await.json().await?;
    assert_eq!(listed["webhooks"][0]["url"], "http://127.0.0.1:9093/U");

    let edit = format!("/admin/db/{db}/webhooks/{id}");
    for body in [
        json!({"table": "zzz", "bogus": 1}),
        json!({"table": "zzz"}),
        json!({"url": "http://127.0.0.1:9093/f\r\nX: y"}),
        json!({"bogus": 1}),
    ] {
        let resp = admin_put(addr, &edit, body.clone()).await;
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "{body}");
    }
    let listed: Value = admin_get(addr, &create).await.json().await?;
    assert_eq!(
        listed["webhooks"][0]["table"], "projects",
        "edit left it intact"
    );
    Ok(())
}

// Tests share one outbox. A worker left unfiltered would send, and settle, the
// queued deliveries of other tests.
#[tokio::test]
#[serial_test::serial]
async fn a_test_delivery_worker_leaves_other_webhooks_queued() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let own_db = fresh_db(&state).await;
    let other_db = fresh_db(&state).await;
    let own = spawn_receiver(0).await;
    let other = spawn_receiver(0).await;
    let own_id = create_webhook(addr, &own_db, &own.url).await;
    let other_id = create_webhook(addr, &other_db, &other.url).await;
    insert_project(addr, &other_db, "theirs").await;
    insert_project(addr, &own_db, "mine").await;

    let worker = tokio::spawn(rtdb_server::webhook::run_delivery_worker_for(
        pool.clone(),
        true,
        vec![own_id],
    ));
    let delivered = wait_until(Duration::from_secs(8), || async {
        row_status(&pool, own_id)
            .await
            .iter()
            .all(|(_, status, _)| status == "delivered")
    })
    .await;
    worker.abort();

    assert!(delivered, "the worker's own webhook must be delivered");
    assert!(other.state.seen.lock().await.is_empty());
    let queued = row_status(&pool, other_id).await;
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].1, "pending");
    Ok(())
}
