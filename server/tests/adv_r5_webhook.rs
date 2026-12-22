//! Round-5 adversarial fix-train regression tests (webhook area).
//! One module of the single server integration-test binary (see main.rs).
//!
//! RT-220/223 fairness across webhooks, RT-224 one delivering replica, RT-227
//! target edits reach a running batch, RT-228 immediate redispatch, RT-226
//! delivery time, RT-225 event normalization, IMP-061 SSRF rows, IMP-063 knobs.
//! RT-229 and RT-231 are README-only.

use std::future::IntoFuture;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use rtdb_server::webhook::{
    DeliveryLease, TestDispatcher, WebhookPatch, create_webhook, delete_webhook,
    deliver_row_for_test, edit_webhook, generate_secret, is_blocked_ip, parse_duration_knob,
};
use sqlx::PgPool;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::common::{test_state_with_webhooks, wait_until};

/// Counts requests. With a gate, each request waits for a permit before the
/// 200, so an unreleased gate is a hanging receiver.
#[derive(Clone)]
struct Rx {
    requests: Arc<AtomicUsize>,
    gate: Option<Arc<Semaphore>>,
}

struct Receiver {
    url: String,
    rx: Rx,
    task: JoinHandle<()>,
}

impl Receiver {
    fn count(&self) -> usize {
        self.rx.requests.load(Ordering::SeqCst)
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn receive(State(rx): State<Rx>) -> StatusCode {
    rx.requests.fetch_add(1, Ordering::SeqCst);
    if let Some(gate) = &rx.gate
        && let Ok(permit) = gate.acquire().await
    {
        permit.forget();
    }
    StatusCode::OK
}

async fn spawn_receiver(gated: bool) -> Receiver {
    let rx = Rx {
        requests: Arc::new(AtomicUsize::new(0)),
        gate: gated.then(|| Arc::new(Semaphore::new(0))),
    };
    let app = Router::new()
        .route("/hook", axum::routing::post(receive))
        .with_state(rx.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind receiver");
    let addr = listener.local_addr().expect("receiver addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).into_future().await;
    });
    Receiver {
        url: format!("http://{addr}/hook"),
        rx,
        task,
    }
}

fn unique_db() -> String {
    format!("advr5wh{}", &generate_secret()[..16])
}

async fn hook(pool: &PgPool, db: &str, url: &str) -> i64 {
    create_webhook(pool, db, None, url, &["*".to_string()], true)
        .await
        .expect("create webhook")
        .id
}

async fn queue(pool: &PgPool, webhook_id: i64, rows: i64) {
    sqlx::query(
        "INSERT INTO rtdb.webhook_deliveries \
         (webhook_id, payload, attempts, next_attempt, status) \
         SELECT $1, '{}'::jsonb, 0, 0, 'pending' FROM generate_series(1, $2)",
    )
    .bind(webhook_id)
    .bind(rows)
    .execute(pool)
    .await
    .expect("queue rows");
}

async fn cleanup(pool: &PgPool, db: &str, ids: &[i64]) {
    for id in ids {
        delete_webhook(pool, *id, db).await.expect("delete webhook");
    }
}

async fn join(handles: Vec<JoinHandle<()>>) {
    for handle in handles {
        handle.await.expect("delivery task");
    }
}

#[tokio::test]
async fn rt220_backlogged_webhooks_do_not_crowd_out_another() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let busy = spawn_receiver(false).await;
    let quiet = spawn_receiver(false).await;
    let mut ids = Vec::new();
    for _ in 0..5 {
        let id = hook(&pool, &db, &busy.url).await;
        queue(&pool, id, 60).await;
        ids.push(id);
    }
    let quiet_id = hook(&pool, &db, &quiet.url).await;
    queue(&pool, quiet_id, 1).await;
    ids.push(quiet_id);

    let dispatcher = TestDispatcher::new(&pool, true)?;
    let handles = dispatcher.tick(&ids).await?;
    assert_eq!(handles.len(), 6, "every webhook got a task in one tick");
    join(handles).await;
    let delivered = quiet.count();
    cleanup(&pool, &db, &ids).await;
    assert_eq!(delivered, 1);
    Ok(())
}

#[tokio::test]
async fn rt223_hanging_webhooks_leave_permits_for_a_healthy_one() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let hanging = spawn_receiver(true).await;
    let healthy = spawn_receiver(false).await;
    let healthy_id = hook(&pool, &db, &healthy.url).await;
    let dispatcher = TestDispatcher::new(&pool, true)?;
    queue(&pool, healthy_id, 1).await;
    join(dispatcher.tick(&[healthy_id]).await?).await;

    let mut ids = Vec::new();
    for _ in 0..40 {
        let id = hook(&pool, &db, &hanging.url).await;
        queue(&pool, id, 1).await;
        ids.push(id);
    }
    // The hanging webhooks fill the general permits first.
    let held = dispatcher.tick(&ids).await?;
    queue(&pool, healthy_id, 1).await;
    ids.push(healthy_id);
    let next = dispatcher.tick(&ids).await?;
    let delivered = wait_until(Duration::from_secs(5), || async { healthy.count() == 2 }).await;
    for handle in held.into_iter().chain(next) {
        handle.abort();
    }
    cleanup(&pool, &db, &ids).await;
    assert!(delivered, "the healthy webhook used a reserved permit");
    Ok(())
}

#[tokio::test]
async fn rt223_fresh_webhook_is_not_crowded_out_by_failing_ones() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let hanging = spawn_receiver(true).await;
    let fresh = spawn_receiver(false).await;
    let mut ids = Vec::new();
    for _ in 0..40 {
        let id = hook(&pool, &db, &hanging.url).await;
        sqlx::query("UPDATE rtdb.webhooks SET last_attempt_ok = false WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await?;
        queue(&pool, id, 1).await;
        ids.push(id);
    }
    let dispatcher = TestDispatcher::new(&pool, true)?;
    let held = dispatcher.tick(&ids).await?;
    let fresh_id = hook(&pool, &db, &fresh.url).await;
    queue(&pool, fresh_id, 1).await;
    ids.push(fresh_id);
    let next = dispatcher.tick(&ids).await?;
    let delivered = wait_until(Duration::from_secs(5), || async { fresh.count() == 1 }).await;
    for handle in held.into_iter().chain(next) {
        handle.abort();
    }
    cleanup(&pool, &db, &ids).await;
    assert!(delivered, "the fresh webhook used a reserved permit");
    Ok(())
}

#[tokio::test]
async fn rt223_last_attempt_outcome_survives_a_restart() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let hanging = spawn_receiver(true).await;
    let good = spawn_receiver(false).await;
    let good_id = hook(&pool, &db, &good.url).await;
    queue(&pool, good_id, 1).await;
    let before = TestDispatcher::new(&pool, true)?;
    join(before.tick(&[good_id]).await?).await;
    drop(before);
    let (stored,): (Option<bool>,) =
        sqlx::query_as("SELECT last_attempt_ok FROM rtdb.webhooks WHERE id = $1")
            .bind(good_id)
            .fetch_one(&pool)
            .await?;

    // A new dispatcher, with never-attempted hanging webhooks ahead of it.
    let after = TestDispatcher::new(&pool, true)?;
    let mut ids = Vec::new();
    for _ in 0..40 {
        let id = hook(&pool, &db, &hanging.url).await;
        queue(&pool, id, 1).await;
        ids.push(id);
    }
    let held = after.tick(&ids).await?;
    queue(&pool, good_id, 1).await;
    ids.push(good_id);
    let next = after.tick(&ids).await?;
    let delivered = wait_until(Duration::from_secs(5), || async { good.count() == 2 }).await;
    for handle in held.into_iter().chain(next) {
        handle.abort();
    }
    cleanup(&pool, &db, &ids).await;
    assert_eq!(stored, Some(true));
    assert!(delivered, "the proven webhook kept its reserved permit");
    Ok(())
}

#[tokio::test]
async fn rt224_only_one_holder_of_the_delivery_lease() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let options = pool.connect_options();
    // A random key: the production key is shared by the whole test database.
    let key = i64::from_str_radix(&generate_secret()[..15], 16)?;
    let mut first = DeliveryLease::new(key);
    let mut second = DeliveryLease::new(key);
    assert!(first.acquire_or_verify(&options).await);
    assert!(!second.acquire_or_verify(&options).await);
    assert!(first.acquire_or_verify(&options).await, "still held");
    drop(first);
    let mut took_over = false;
    for _ in 0..50 {
        took_over = second.acquire_or_verify(&options).await;
        if took_over {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(took_over, "the lease fails over when the holder goes away");
    Ok(())
}

#[tokio::test]
async fn rt227_url_edit_reaches_the_running_batch() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let old = spawn_receiver(true).await;
    let new = spawn_receiver(false).await;
    let id = hook(&pool, &db, &old.url).await;
    queue(&pool, id, 3).await;

    let dispatcher = TestDispatcher::new(&pool, true)?;
    let handles = dispatcher.tick(&[id]).await?;
    assert!(wait_until(Duration::from_secs(5), || async { old.count() == 1 }).await);
    edit_webhook(
        &pool,
        id,
        &db,
        WebhookPatch {
            url: Some(&new.url),
            rotate_secret: true,
            ..Default::default()
        },
    )
    .await?;
    if let Some(gate) = &old.rx.gate {
        gate.add_permits(3);
    }
    join(handles).await;
    let counts = (old.count(), new.count());
    cleanup(&pool, &db, &[id]).await;
    assert_eq!(counts, (1, 2));
    Ok(())
}

#[tokio::test]
async fn rt228_clean_full_batch_requests_an_immediate_redispatch() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let rx = spawn_receiver(false).await;
    let full = hook(&pool, &db, &rx.url).await;
    let partial = hook(&pool, &db, &rx.url).await;
    queue(&pool, full, 25).await;
    queue(&pool, partial, 3).await;

    let dispatcher = TestDispatcher::new(&pool, true)?;
    join(dispatcher.tick(&[partial]).await?).await;
    let after_partial = tokio::time::timeout(
        Duration::from_millis(200),
        dispatcher.redispatch_requested(),
    )
    .await;
    join(dispatcher.tick(&[full]).await?).await;
    let after_full =
        tokio::time::timeout(Duration::from_secs(1), dispatcher.redispatch_requested()).await;
    cleanup(&pool, &db, &[full, partial]).await;
    assert!(
        after_partial.is_err(),
        "a drained webhook waits for the poll"
    );
    assert!(after_full.is_ok(), "a full batch redispatches at once");
    Ok(())
}

#[tokio::test]
async fn rt226_delivery_stamps_the_delivery_time() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let rx = spawn_receiver(false).await;
    let id = hook(&pool, &db, &rx.url).await;
    // Far-future next_attempt keeps other processes' drains off the row.
    let (row,): (i64,) = sqlx::query_as(
        "INSERT INTO rtdb.webhook_deliveries \
         (webhook_id, payload, attempts, next_attempt, status) \
         VALUES ($1, '{}'::jsonb, 0, $2, 'pending') RETURNING id",
    )
    .bind(id)
    .bind(i64::MAX)
    .fetch_one(&pool)
    .await?;
    deliver_row_for_test(&pool, true, row).await?;
    let (status, stamped): (String, i64) =
        sqlx::query_as("SELECT status, next_attempt FROM rtdb.webhook_deliveries WHERE id = $1")
            .bind(row)
            .fetch_one(&pool)
            .await?;
    cleanup(&pool, &db, &[id]).await;
    assert_eq!(status, "delivered");
    assert!(stamped < i64::MAX, "next_attempt records the delivery time");
    Ok(())
}

#[tokio::test]
async fn rt225_edit_normalizes_events_like_create() -> anyhow::Result<()> {
    let pool = test_state_with_webhooks().await.pool.clone();
    let db = unique_db();
    let id = hook(&pool, &db, "http://127.0.0.1:1/hook").await;
    let events = vec!["insert".to_string(), "*".to_string()];
    let edited = edit_webhook(
        &pool,
        id,
        &db,
        WebhookPatch {
            events: Some(&events),
            ..Default::default()
        },
    )
    .await?;
    cleanup(&pool, &db, &[id]).await;
    assert_eq!(edited.map(|w| w.events), Some(vec!["*".to_string()]));
    Ok(())
}

#[test]
fn imp061_special_use_ranges_are_blocked() {
    for ip in [
        "fec0::1",
        "192.0.0.1",
        "240.0.0.1",
        "::ffff:0:7f00:1",
        "2001::1",
    ] {
        assert!(
            is_blocked_ip(ip.parse().expect("ip")),
            "{ip} must be blocked"
        );
    }
    for ip in ["192.0.1.1", "2001:4860:4860::8888"] {
        assert!(!is_blocked_ip(ip.parse().expect("ip")), "{ip} is public");
    }
}

#[test]
fn imp063_malformed_knob_is_an_error_naming_it() {
    let parse = |raw| parse_duration_knob("RTDB_WEBHOOK_SECRET_OVERLAP_MINUTES", raw, 60_000);
    assert_eq!(parse(None), Ok(None));
    assert_eq!(parse(Some("")), Ok(None));
    assert_eq!(parse(Some("2")), Ok(Some(120_000)));
    let err = parse(Some("1o")).expect_err("junk is rejected");
    assert!(err.contains("RTDB_WEBHOOK_SECRET_OVERLAP_MINUTES"), "{err}");
}
