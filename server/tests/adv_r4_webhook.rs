//! Regression tests from adversarial round 4 (build 0868f236): the webhook group.
//! One module of the single server integration-test binary (see main.rs).
//!
//! RT-130 one hung receiver holds a delivery permit for its whole batch,
//! RT-133 later events overtake a retrying head row, RT-135 a mixed `*` event
//! list silently drops events, IMP-038 the outbox never prunes delivered rows,
//! IMP-039 `rotateSecret` re-signs retries with the new secret immediately.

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

const DAY_MS: i64 = 24 * 3600 * 1000;

#[derive(Clone, Debug)]
struct Seen {
    delivery_id: Option<String>,
    signature: Option<String>,
    /// True when the receiver answered this request with a 500.
    was_failed: bool,
    body: Value,
    /// The exact bytes POSTed — signatures verify over these.
    body_bytes: Vec<u8>,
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
        signature: headers
            .get("x-rtdb-signature")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        was_failed: n < st.fail_first,
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
        body_bytes: body.to_vec(),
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

/// A receiver that records every request immediately, then holds the FIRST
/// request open until the test releases it — the shape needed to observe a
/// dispatch tick running while a head row's POST is mid-flight.
#[derive(Clone)]
struct GatedState {
    seen: Arc<Mutex<Vec<Seen>>>,
    requests: Arc<AtomicUsize>,
    release: Arc<tokio::sync::Semaphore>,
}

struct GatedReceiver {
    url: String,
    state: GatedState,
    task: JoinHandle<()>,
}

impl Drop for GatedReceiver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn receive_gated(
    State(st): State<GatedState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> StatusCode {
    let n = st.requests.fetch_add(1, Ordering::SeqCst);
    st.seen.lock().await.push(Seen {
        delivery_id: headers
            .get("x-rtdb-delivery-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        signature: None,
        was_failed: false,
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
        body_bytes: body.to_vec(),
    });
    if n == 0 {
        let _ = st.release.acquire().await.expect("release gate");
    }
    StatusCode::OK
}

async fn spawn_gated_receiver() -> (GatedReceiver, Arc<tokio::sync::Semaphore>) {
    let state = GatedState {
        seen: Arc::new(Mutex::new(Vec::new())),
        requests: Arc::new(AtomicUsize::new(0)),
        release: Arc::new(tokio::sync::Semaphore::new(0)),
    };
    let gate = state.release.clone();
    let app = Router::new()
        .route("/hook", axum::routing::post(receive_gated))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind gated receiver");
    let addr = listener.local_addr().expect("gated receiver addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).into_future().await;
    });
    (
        GatedReceiver {
            url: format!("http://{addr}/hook"),
            state,
            task,
        },
        gate,
    )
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

async fn create_webhook(addr: SocketAddr, db: &str, body: Value) -> i64 {
    let resp = admin_post(addr, &format!("/admin/db/{db}/webhooks"), body).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "create webhook");
    resp.json::<Value>().await.expect("json")["id"]
        .as_i64()
        .expect("webhook id")
}

async fn rows(pool: &sqlx::PgPool, webhook_id: i64) -> Vec<(i64, String, i32)> {
    sqlx::query_as(
        "SELECT id, status, attempts FROM rtdb.webhook_deliveries \
         WHERE webhook_id = $1 ORDER BY id",
    )
    .bind(webhook_id)
    .fetch_all(pool)
    .await
    .expect("delivery rows")
}

/// Splits an `X-Rtdb-Signature` header (`t=<ms>,v1=<hex>[,v1=<hex>]`) into its
/// timestamp and the list of `v1` tags.
fn split_signature(header: &str) -> (i64, Vec<&str>) {
    let parts: Vec<&str> = header.split(',').collect();
    assert!(parts.len() >= 2, "signature header malformed: {header}");
    let ts: i64 = parts[0]
        .strip_prefix("t=")
        .unwrap_or_else(|| panic!("signature header missing t=: {header}"))
        .parse()
        .unwrap_or_else(|_| panic!("signature timestamp numeric: {header}"));
    let tags = parts[1..]
        .iter()
        .map(|p| {
            p.strip_prefix("v1=")
                .unwrap_or_else(|| panic!("signature tag malformed: {header}"))
        })
        .collect();
    (ts, tags)
}

// RT-130: a receiver that hangs burns one delivery attempt, then its webhook's
// task stops — the permit is not held for the rest of the batch, the webhook's
// remaining rows wait behind the retrying head (head-of-line), and a healthy
// webhook drains in the same pass.
#[tokio::test]
#[serial_test::serial]
async fn rt130_hanging_receiver_holds_its_permit_for_one_attempt_only() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let slow_db = fresh_db(&state).await;
    let ok_db = fresh_db(&state).await;

    let (hang_addr, hang_task) = spawn_hanging_receiver().await;
    let healthy = spawn_receiver(0).await;
    let slow_id = create_webhook(
        addr,
        &slow_db,
        json!({"url": format!("http://{hang_addr}/slow"), "events": ["*"]}),
    )
    .await;
    let ok_id = create_webhook(addr, &ok_db, json!({"url": healthy.url, "events": ["*"]})).await;

    insert_project(addr, &slow_db, "slow0").await;
    insert_project(addr, &slow_db, "slow1").await;
    let victim = insert_project(addr, &ok_db, "victim").await;

    rtdb_server::webhook::drain_once_for(&pool, true, &[slow_id, ok_id])
        .await
        .expect("drain");

    // Snapshot before cleanup: deleting the webhook cascades its rows.
    let hang_rows = rows(&pool, slow_id).await;
    assert_eq!(
        hang_rows.len(),
        2,
        "two queued rows for the hanging webhook"
    );

    // Cleanup FIRST: the still-pending rows of the hanging webhook must not be
    // left in the shared outbox for other test processes' global drains.
    sqlx::query("DELETE FROM rtdb.webhooks WHERE id = $1")
        .bind(slow_id)
        .execute(&pool)
        .await
        .expect("remove the hung webhook and its deliveries");
    hang_task.abort();

    let healthy_rows = rows(&pool, ok_id).await;
    assert_eq!(
        healthy_rows.len(),
        1,
        "one delivery row for the healthy webhook"
    );
    assert!(
        healthy
            .state
            .seen
            .lock()
            .await
            .iter()
            .any(|s| s.body["docId"] == victim.as_str()),
        "the healthy webhook's row must be delivered in the same pass as the hanging webhook's timeout"
    );

    let (_, head_status, head_attempts) = &hang_rows[0];
    let (_, tail_status, tail_attempts) = &hang_rows[1];
    assert_eq!(
        head_status, "retrying",
        "the head row timed out once and is backing off"
    );
    assert_eq!(*head_attempts, 1, "head row attempted exactly once");
    assert_eq!(
        tail_status, "pending",
        "RT-130/RT-133: the task must stop after the failed attempt — the \
         second row must be unattempted, not dragged through the same hang"
    );
    assert_eq!(*tail_attempts, 0, "the tail row was never attempted");
    Ok(())
}

// RT-133: when a webhook's head row fails its first attempt, later rows are not
// delivered until the retry lands — the receiver sees events in commit order.
#[tokio::test]
#[serial_test::serial]
async fn rt133_later_rows_wait_behind_a_retrying_head() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(1).await;
    let id = create_webhook(addr, &db, json!({"url": rx.url, "events": ["*"]})).await;

    for name in ["e1", "e2", "e3"] {
        insert_project(addr, &db, name).await;
    }
    let all = rows(&pool, id).await;
    assert_eq!(all.len(), 3, "three queued rows");

    // First pass: the forced 500 on the head row must end that webhook's work
    // for the tick — rows 2 and 3 stay pending with zero attempts. (Before the
    // fix the same task delivered them right behind the 500, overtaking the
    // retrying head.)
    rtdb_server::webhook::drain_once_for(&pool, true, &[id])
        .await
        .expect("first drain");
    let after_first = rows(&pool, id).await;
    assert_eq!(
        rx.state.requests.load(Ordering::SeqCst),
        1,
        "only the head row is attempted in the first pass"
    );
    assert_eq!(
        (after_first[0].1.as_str(), after_first[0].2),
        ("retrying", 1),
        "head row entered retry backoff"
    );
    for r in &after_first[1..] {
        assert_eq!(
            (r.1.as_str(), r.2),
            ("pending", 0),
            "RT-133: later rows must not overtake the retrying head"
        );
    }

    // Pull the retry forward and drain again: the head is delivered, then the
    // followers in commit order. The receiver's successful sequence must equal
    // the delivery-id order.
    sqlx::query(
        "UPDATE rtdb.webhook_deliveries SET next_attempt = 0 \
         WHERE webhook_id = $1 AND status = 'retrying'",
    )
    .bind(id)
    .execute(&pool)
    .await
    .expect("pull retry forward");
    rtdb_server::webhook::drain_once_for(&pool, true, &[id])
        .await
        .expect("second drain");

    let seen = rx.state.seen.lock().await.clone();
    let successful: Vec<i64> = seen
        .iter()
        .filter(|s| !s.was_failed)
        .map(|s| {
            s.delivery_id
                .as_deref()
                .expect("delivery id header")
                .parse()
                .expect("numeric id")
        })
        .collect();
    let mut sorted = successful.clone();
    sorted.sort_unstable();
    assert_eq!(
        successful, sorted,
        "RT-133: successful deliveries must arrive in commit (delivery-id) order"
    );
    assert_eq!(successful.len(), 3, "all three rows eventually delivered");
    Ok(())
}

// RT-133 (round-2 replay bar): at the tick when a retried head's backoff
// elapses, the head's next_attempt is the webhook's LARGEST — mark_retry moved
// it to now+backoff while the followers still carry their enqueue-time
// next_attempt. Ordering the group by (next_attempt, id) delivers the
// followers first at exactly that tick (the replay's successful order 2, 3,
// 1), and neither the blocked clause (nothing is in the future any more) nor
// the in-flight exclusion (the failed task already ended) applies. The group
// must be delivered in delivery-id (commit) order instead.
#[tokio::test]
#[serial_test::serial]
async fn rt133_retry_tick_delivers_head_before_followers() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(1).await;
    let id = create_webhook(addr, &db, json!({"url": rx.url, "events": ["*"]})).await;

    for name in ["e1", "e2", "e3"] {
        insert_project(addr, &db, name).await;
    }
    let all = rows(&pool, id).await;
    assert_eq!(all.len(), 3, "three queued rows");
    let head = all[0].0;

    // First pass: the forced 500 stops the webhook's work at the head (the
    // row-level states are asserted in detail by
    // rt133_later_rows_wait_behind_a_retrying_head).
    rtdb_server::webhook::drain_once_for(&pool, true, &[id])
        .await
        .expect("first drain");
    assert_eq!(
        rx.state.requests.load(Ordering::SeqCst),
        1,
        "only the head was attempted in the first pass"
    );

    // Compress the real retry state into a deterministic tick: mark_retry
    // leaves the head's next_attempt strictly greater than the followers'
    // while every row is due at the natural retry tick. next_attempt 1 vs 0
    // reproduces exactly that relationship without sleeping out the 2 s
    // backoff.
    sqlx::query(
        "UPDATE rtdb.webhook_deliveries \
         SET next_attempt = CASE WHEN id = $2 THEN 1 ELSE 0 END \
         WHERE webhook_id = $1 AND status IN ('pending','retrying')",
    )
    .bind(id)
    .bind(head)
    .execute(&pool)
    .await
    .expect("rewrite retry timestamps");

    // The retry-due tick: the head must be delivered first, then the
    // followers, in commit order.
    rtdb_server::webhook::drain_once_for(&pool, true, &[id])
        .await
        .expect("second drain");

    let seen = rx.state.seen.lock().await.clone();
    let successful: Vec<i64> = seen
        .iter()
        .filter(|s| !s.was_failed)
        .map(|s| {
            s.delivery_id
                .as_deref()
                .expect("delivery id header")
                .parse()
                .expect("numeric id")
        })
        .collect();
    let mut sorted = successful.clone();
    sorted.sort_unstable();
    assert_eq!(
        successful, sorted,
        "RT-133: at the retry-due tick the head must deliver before its followers"
    );
    assert_eq!(successful.len(), 3, "all three rows eventually delivered");
    Ok(())
}

// RT-133 in-flight variant (round-2 replay): while a head row's POST is
// mid-flight, the next dispatch tick must not select the same webhook's later
// rows. The production worker keeps ONE dispatcher whose in-flight set
// excludes the webhook until its task ends; the per-call drain helpers build
// a fresh dispatcher every call and cannot exercise that exclusion, so this
// runs a persistent dispatcher across two ticks.
#[tokio::test]
#[serial_test::serial]
async fn rt133_inflight_head_blocks_followers_between_ticks() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let (rx, gate) = spawn_gated_receiver().await;
    let id = create_webhook(addr, &db, json!({"url": rx.url, "events": ["*"]})).await;

    for name in ["e1", "e2", "e3"] {
        insert_project(addr, &db, name).await;
    }

    let dispatcher = rtdb_server::webhook::TestDispatcher::new(&pool, true).expect("dispatcher");
    let first = dispatcher.tick(&[id]).await.expect("first tick");
    assert_eq!(first.len(), 1, "one webhook had due rows");

    // The head row is mid-POST: the receiver has recorded request 0 and is
    // holding it open.
    assert!(
        wait_until(Duration::from_secs(5), || async {
            rx.state.seen.lock().await.len() == 1
        })
        .await,
        "the head POST reached the receiver"
    );

    // Next tick, same dispatcher: the webhook is in flight, so nothing may be
    // selected — followers 2 and 3 must not overtake the head's POST.
    let second = dispatcher.tick(&[id]).await.expect("second tick");
    assert_eq!(
        second.len(),
        0,
        "RT-133: a webhook with a mid-flight head must not be re-selected"
    );
    assert_eq!(
        rx.state.requests.load(Ordering::SeqCst),
        1,
        "followers were not attempted while the head was mid-POST"
    );

    // Let the head finish; the same task continues with the followers in
    // commit order.
    gate.add_permits(1);
    for handle in first {
        handle.await.expect("first tick task");
    }
    assert!(
        wait_until(Duration::from_secs(30), || async {
            rows(&pool, id).await.iter().all(|r| r.1 == "delivered")
        })
        .await,
        "all rows delivered after the gate opened"
    );
    let seen = rx.state.seen.lock().await.clone();
    let order: Vec<i64> = seen
        .iter()
        .map(|s| {
            s.delivery_id
                .as_deref()
                .expect("delivery id header")
                .parse()
                .expect("numeric id")
        })
        .collect();
    let mut sorted = order.clone();
    sorted.sort_unstable();
    assert_eq!(
        order, sorted,
        "RT-133: commit order holds across a head whose POST was held mid-flight"
    );
    Ok(())
}

// RT-135: a mixed wildcard list is normalized on write — `["*", "delete"]`
// stores as `["*"]` and both the insert and the delete event are delivered.
#[tokio::test]
#[serial_test::serial]
async fn rt135_mixed_wildcard_event_list_matches_every_kind() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(0).await;
    let id = create_webhook(
        addr,
        &db,
        json!({"url": rx.url, "events": ["*", "delete", "delete"]}),
    )
    .await;

    let listed: Value = admin_get(addr, &format!("/admin/db/{db}/webhooks"))
        .await
        .json()
        .await?;
    assert_eq!(
        listed["webhooks"][0]["events"],
        json!(["*"]),
        "RT-135: any list containing '*' must collapse to the bare wildcard"
    );

    let doc = insert_project(addr, &db, "wildcard").await;
    let resp = admin_post(
        addr,
        &format!("/admin/db/{db}/mutate"),
        json!({"txn": {"steps": [{"op": "delete", "table": "projects", "id": doc}]}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let delivered = wait_until(Duration::from_secs(30), || async {
        rtdb_server::webhook::drain_once_for(&pool, true, &[id])
            .await
            .expect("drain");
        rows(&pool, id).await.iter().all(|r| r.1 == "delivered")
    })
    .await;
    assert!(delivered, "both events eventually delivered");

    let seen = rx.state.seen.lock().await.clone();
    let kinds: Vec<String> = seen
        .iter()
        .map(|s| s.body["kind"].as_str().expect("kind").to_string())
        .collect();
    assert!(
        kinds.contains(&"insert".to_string()) && kinds.contains(&"delete".to_string()),
        "RT-135: '*' in a mixed list must match every kind; got {kinds:?}"
    );
    Ok(())
}

// IMP-038: the retention sweep removes delivered rows past the retention
// window and failed rows past the failed window, and never touches
// pending/retrying rows.
#[tokio::test]
#[serial_test::serial]
async fn imp038_retention_sweep_prunes_terminal_rows_only() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let id = create_webhook(
        addr,
        &db,
        json!({"url": "http://127.0.0.1:9/hook", "events": ["*"]}),
    )
    .await;

    let now: i64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let seed = |status: &'static str, age_ms: i64| {
        let pool = pool.clone();
        async move {
            let row: i64 = sqlx::query_scalar(
                "INSERT INTO rtdb.webhook_deliveries \
                 (webhook_id, payload, attempts, next_attempt, status) \
                 VALUES ($1, '{}', 0, $2, $3) RETURNING id",
            )
            .bind(id)
            .bind(now - age_ms)
            .bind(status)
            .fetch_one(&pool)
            .await
            .expect("seed delivery row");
            row
        }
    };
    let delivered_old = seed("delivered", 8 * DAY_MS).await;
    let delivered_fresh = seed("delivered", DAY_MS).await;
    let failed_old = seed("failed", 31 * DAY_MS).await;
    let failed_fresh = seed("failed", 8 * DAY_MS).await;
    let pending_ancient = seed("pending", 31 * DAY_MS).await;
    let retrying_ancient = seed("retrying", 31 * DAY_MS).await;

    // The sweep is global in production; under nextest it also sees
    // concurrent test processes' rows in the shared outbox, so only this
    // webhook's own rows may be asserted on.
    rtdb_server::webhook::prune_delivered_deliveries(&pool, 7 * DAY_MS, 30 * DAY_MS)
        .await
        .expect("sweep");

    let surviving: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM rtdb.webhook_deliveries WHERE webhook_id = $1")
            .bind(id)
            .fetch_all(&pool)
            .await
            .expect("survivors");
    for stale in [delivered_old, failed_old] {
        assert!(
            !surviving.contains(&stale),
            "terminal row past retention must be pruned: {stale}"
        );
    }
    for kept in [
        delivered_fresh,
        failed_fresh,
        pending_ancient,
        retrying_ancient,
    ] {
        assert!(
            surviving.contains(&kept),
            "row inside retention or still undelivered must survive: {kept}"
        );
    }
    Ok(())
}

// IMP-039: after rotateSecret, deliveries inside the overlap window carry both
// v1 tags — the new secret's first, the previous secret's second — and outside
// the window only the new tag is sent.
#[tokio::test]
#[serial_test::serial]
async fn imp039_rotation_overlap_carries_both_signatures() -> anyhow::Result<()> {
    let state = test_state_with_webhooks().await;
    let pool = state.pool.clone();
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let rx = spawn_receiver(0).await;
    let id = create_webhook(addr, &db, json!({"url": rx.url, "events": ["*"]})).await;

    let secret_before: String = admin_get(addr, &format!("/admin/db/{db}/webhooks"))
        .await
        .json::<Value>()
        .await
        .expect("list")["webhooks"][0]["secret"]
        .as_str()
        .expect("secret on create")
        .to_string();

    insert_project(addr, &db, "rot0").await;
    insert_project(addr, &db, "rot1").await;
    let deliveries = rows(&pool, id).await;
    assert_eq!(deliveries.len(), 2);
    let (row_a, row_b) = (deliveries[0].0, deliveries[1].0);

    let resp = admin_put(
        addr,
        &format!("/admin/db/{db}/webhooks/{id}"),
        json!({"rotateSecret": true}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let secret_after = resp.json::<Value>().await.expect("edit json")["secret"]
        .as_str()
        .expect("secret after rotation")
        .to_string();
    assert_ne!(secret_before, secret_after, "rotation changed the secret");

    let (previous, rotated_at): (Option<String>, Option<i64>) =
        sqlx::query_as("SELECT previous_secret, rotated_at FROM rtdb.webhooks WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .expect("rotation state");
    assert_eq!(
        previous.as_deref(),
        Some(secret_before.as_str()),
        "the outgoing secret is kept for the overlap window"
    );
    assert!(rotated_at.is_some(), "rotation timestamp recorded");

    // In-window delivery: both tags, each verifying over the same bytes/ts.
    rtdb_server::webhook::deliver_row_with_overlap_for_test(&pool, true, row_a, 24 * 3600 * 1000)
        .await
        .expect("deliver with overlap");
    let seen = rx.state.seen.lock().await.clone();
    let cap = seen
        .iter()
        .find(|s| s.delivery_id.as_deref() == Some(row_a.to_string().as_str()))
        .expect("first delivery captured");
    let sig = cap.signature.as_deref().expect("signature header");
    let (ts, tags) = split_signature(sig);
    assert_eq!(
        tags.len(),
        2,
        "IMP-039: in-window delivery carries both v1 tags: {sig}"
    );
    assert!(
        rtdb_server::webhook::verify_signature(&secret_after, ts, &cap.body_bytes, tags[0]),
        "first tag verifies with the NEW secret"
    );
    assert!(
        rtdb_server::webhook::verify_signature(&secret_before, ts, &cap.body_bytes, tags[1]),
        "second tag verifies with the PREVIOUS secret"
    );

    // Expired window: only the new secret's tag.
    rtdb_server::webhook::deliver_row_with_overlap_for_test(&pool, true, row_b, 0)
        .await
        .expect("deliver without overlap");
    let seen = rx.state.seen.lock().await.clone();
    let cap = seen
        .iter()
        .find(|s| s.delivery_id.as_deref() == Some(row_b.to_string().as_str()))
        .expect("second delivery captured");
    let sig = cap.signature.as_deref().expect("signature header");
    let (ts, tags) = split_signature(sig);
    assert_eq!(
        tags.len(),
        1,
        "expired overlap sends only the new tag: {sig}"
    );
    assert!(
        rtdb_server::webhook::verify_signature(&secret_after, ts, &cap.body_bytes, tags[0]),
        "the single tag verifies with the new secret"
    );
    assert!(
        !rtdb_server::webhook::verify_signature(&secret_before, ts, &cap.body_bytes, tags[0]),
        "the old secret no longer verifies"
    );
    Ok(())
}
