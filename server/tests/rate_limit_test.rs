//! Integration tests for the in-memory HTTP rate limiter (`server/src/rate_limit.rs`).
//! Exercises the per-token and per-db fixed-window ceilings end-to-end through
//! the real `/api/query` HTTP route, the `Retry-After` header on the 429, and
//! the disabled-by-default (0) escape hatch.
//!
//! Determinism: every request in a single test fires within the same wall-clock
//! minute (tests run in milliseconds), so the fixed-window bucket is the same
//! across all N requests — the assertions are deterministic, not flaky.

use std::net::SocketAddr;

use crate::common::{
    admin_post, fresh_db, spawn_app, test_state_with_rate_limit_exemptions,
    test_state_with_rate_limits,
};
use serde_json::json;

/// POSTs `body` to `path` with a Bearer token; mirrors `http_api_test::api_post`.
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

/// Pins the rate limiter's clock to the middle of the current wall-clock
/// minute for the test's duration: a boundary-exact test can otherwise
/// straddle a minute rollover when CI load stretches its request sequence,
/// which flaked the Release gate twice in one evening. Drop restores the
/// wall clock, so pins never leak into other tests sharing the process.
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

/// Mints a real machine token for `db` via the admin route. Returns
/// `(token_id, token)` — the id is unused here but mirrors `http_api_test`.
async fn mint_token(addr: SocketAddr, db: &str) -> (String, String) {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "rate-limit-test-token"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("parse mint-token response");
    (
        body["tokenId"].as_str().expect("tokenId").to_string(),
        body["token"].as_str().expect("token").to_string(),
    )
}

// (a) Per-token ceiling: with limit 3, three requests succeed and the fourth is
// 429 with a `Retry-After` header and a `RATE_LIMITED` body code.
// SEC-005: the route namespacing must hold on the Postgres-backed path too —
// that is the branch multi-instance deploys actually run, and it folds the
// route into `key_text` rather than into the enum's hash. A unique IP literal
// per run keeps this safe against the shared `rtdb_auth.rate_counters` table
// that sibling tests in this binary also write to.
#[tokio::test]
async fn sec005_pg_backed_ip_buckets_are_route_namespaced() -> anyhow::Result<()> {
    use rtdb_server::rate_limit::{RateDecision, RateKey, RateLimiter};

    let state = crate::common::test_state().await;
    // Exact mode: this test exercises `check_pg`'s route-namespacing directly
    // against Postgres — the approximate path's convergence is covered
    // separately below.
    let limiter = RateLimiter::new_pg(state.pool.clone(), true);
    let ip = format!("198.51.100.{}", rtdb_server::db::new_id());
    let key = |route: &'static str| RateKey::Ip {
        route,
        ip: ip.clone(),
    };

    for _ in 0..11 {
        let _ = limiter.check(key("storage"), 10).await;
    }
    assert!(
        matches!(
            limiter.check(key("storage"), 10).await,
            RateDecision::Denied { .. }
        ),
        "the storage budget for this IP must be exhausted"
    );
    assert_eq!(
        limiter.check(key("admin_login"), 10).await,
        RateDecision::Allowed,
        "SEC-005: exhausting one route's per-IP budget must not spend another's"
    );
    assert_eq!(
        limiter.check(key("anon_mint"), 10).await,
        RateDecision::Allowed
    );
    Ok(())
}

// ARC-007: two "replicas" (independent `RateLimiter::new_pg(.., exact: false)`
// instances sharing one Postgres table) each admit their local budget without
// knowing about the other's — that's the documented overshoot, bounded by one
// sync window per replica. After giving both replicas a couple of flush
// cycles to reconcile through `rtdb_auth.rate_counters`, the shared count has
// propagated to both, and further requests on either replica are denied even
// though neither replica's own local counter ever exceeded the limit.
#[tokio::test]
async fn arc007_approx_limiters_converge_within_two_sync_windows() -> anyhow::Result<()> {
    use rtdb_server::rate_limit::{RateDecision, RateKey, RateLimiter};
    use std::time::Duration;

    let state = crate::common::test_state().await;
    let pool = state.pool.clone();

    let sync_every = Duration::from_millis(80);
    let replica_a = RateLimiter::new_pg(pool.clone(), false);
    let replica_b = RateLimiter::new_pg(pool.clone(), false);
    let flush_a = tokio::spawn(rtdb_server::rate_limit::run_approx_flush(
        replica_a.clone(),
        sync_every,
    ));
    let flush_b = tokio::spawn(rtdb_server::rate_limit::run_approx_flush(
        replica_b.clone(),
        sync_every,
    ));

    let key = RateKey::Db(format!("arc007-{}", rtdb_server::db::new_id()));
    let limit = 4u32;

    // Each replica admits 3 requests against a limit of 4 purely locally —
    // 6 total admissions the shared ceiling would never have allowed had
    // both replicas been checking the same synchronous counter.
    for i in 1..=3 {
        assert_eq!(
            replica_a.check(key.clone(), limit).await,
            RateDecision::Allowed,
            "replica A request {i} is within its own local budget"
        );
    }
    for i in 1..=3 {
        assert_eq!(
            replica_b.check(key.clone(), limit).await,
            RateDecision::Allowed,
            "replica B request {i} is within its own local budget"
        );
    }

    // Convergence is polled, not slept for. A fixed sleep makes this test
    // timing-fragile: a replica only refreshes its `last_seen_shared` on its
    // OWN next flush, so replica A must flush again *after* replica B's delta
    // has landed in the shared row. Under a loaded suite that can take more
    // wall-clock than a couple of nominal sync windows, so both stages below
    // wait for the observable condition under a generous deadline instead.
    let key_text = match &key {
        RateKey::Db(d) => d.clone(),
        _ => unreachable!("this test uses a Db key"),
    };

    // Stage 1: both replicas' local deltas reconcile into the shared row.
    // Queried straight from Postgres so polling does not perturb either
    // limiter's in-memory state.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let shared = loop {
        let total: Option<i64> = sqlx::query_scalar(
            "SELECT SUM(count)::bigint FROM rtdb_auth.rate_counters \
             WHERE key_type = 'db' AND key = $1",
        )
        .bind(&key_text)
        .fetch_one(&pool)
        .await?;
        let total = total.unwrap_or(0);
        if total >= 6 {
            break total;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the two replicas' deltas never reconciled into rtdb_auth.rate_counters \
             (saw {total} of the expected 6)"
        );
        tokio::time::sleep(sync_every).await;
    };
    assert_eq!(
        shared, 6,
        "both replicas flushed exactly their own 3 admissions into the shared row"
    );

    // Stage 2: each replica picks the converged count up on its next flush and
    // denies, even though neither one's own local counter ever reached the
    // limit. A replica may still admit a request or two before its next flush
    // observes the shared row — that is precisely the documented bounded
    // overshoot — so poll rather than demanding denial on the first call.
    for (label, replica) in [("A", &replica_a), ("B", &replica_b)] {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            if matches!(
                replica.check(key.clone(), limit).await,
                RateDecision::Denied { .. }
            ) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "replica {label} never saw the converged shared count and kept admitting"
            );
            tokio::time::sleep(sync_every).await;
        }
    }

    flush_a.abort();
    flush_b.abort();
    Ok(())
}

#[tokio::test]
async fn per_token_limit_allows_n_then_denials_carry_retry_after() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(3, 0).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let query = json!({"db": name, "query": {"table": "workItems"}});
    for i in 1..=3 {
        let resp = api_post(addr, "/api/query", &token, query.clone()).await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "request {i} under the per-token limit should succeed"
        );
    }

    // 4th in the same minute → 429.
    let resp = api_post(addr, "/api/query", &token, query).await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    // Retry-After header present and parses as a positive seconds count.
    let retry_after = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .expect("Retry-After header on 429");
    let secs: u32 = retry_after
        .to_str()
        .expect("ascii Retry-After")
        .parse()
        .expect("numeric Retry-After");
    assert!(
        (1..=60).contains(&secs),
        "Retry-After within one fixed-window minute: got {secs}"
    );

    // Body is the standard wire envelope with code RATE_LIMITED.
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], json!("RATE_LIMITED"));
    assert!(
        body["message"].is_string(),
        "rate-limited body carries a message: {body}"
    );

    Ok(())
}

// (b) Per-db ceiling is shared across tokens: with limit 2, two requests from
// token A exhaust the db budget; a third request from a *different* token for
// the same db is denied — the per-db bucket doesn't care which token spent it.
#[tokio::test]
async fn per_db_limit_is_shared_across_tokens() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(0, 2).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;

    let (_, token_a) = mint_token(addr, &name).await;
    let (_, token_b) = mint_token(addr, &name).await;

    let query = json!({"db": name, "query": {"table": "workItems"}});
    let resp = api_post(addr, "/api/query", &token_a, query.clone()).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let resp = api_post(addr, "/api/query", &token_a, query.clone()).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Token B is a fresh principal, but the db-wide budget is exhausted.
    let resp = api_post(addr, "/api/query", &token_b, query).await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert!(
        resp.headers().get(reqwest::header::RETRY_AFTER).is_some(),
        "Retry-After header on per-db 429"
    );
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], json!("RATE_LIMITED"));

    Ok(())
}

// (c) Disabled (the default): with both ceilings 0, a rapid burst never hits a
// 429. Guards the default-config behavior the rest of the test suite relies on.
#[tokio::test]
async fn disabled_limits_never_throttle() -> anyhow::Result<()> {
    let state = test_state_with_rate_limits(0, 0).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let query = json!({"db": name, "query": {"table": "workItems"}});
    for _ in 0..25 {
        let resp = api_post(addr, "/api/query", &token, query.clone()).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    }

    Ok(())
}

// (d) Per-db budget is per-db: db A exhausting its budget does not consume db
// B's. With per_db_rpm = 1, after one request to db A, db A is denied but db B
// still serves its first request. (Also exercises that per-db is independent of
// per-token, which is 0 here.)
#[tokio::test]
async fn per_db_budget_does_not_leak_across_dbs() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    // per_db_rpm=1 makes the cross-db contrast crisp: one request saturates a
    // db's bucket for the minute, so the second db is the only place a fresh
    // request can still succeed.
    let state = test_state_with_rate_limits(0, 1).await;
    let addr = spawn_app(state.clone()).await;
    let name_a = fresh_db(&state).await;
    let name_b = fresh_db(&state).await;
    let (_, token_a) = mint_token(addr, &name_a).await;
    let (_, token_b) = mint_token(addr, &name_b).await;

    // First request against db A succeeds and exhausts its per-db budget.
    let resp = api_post(
        addr,
        "/api/query",
        &token_a,
        json!({"db": name_a, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let resp = api_post(
        addr,
        "/api/query",
        &token_a,
        json!({"db": name_a, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    // db B has its own budget; its first request still succeeds.
    let resp = api_post(
        addr,
        "/api/query",
        &token_b,
        json!({"db": name_b, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    Ok(())
}

// (d2) The boot-pinned db exemption (`RTDB_RATE_LIMIT_EXEMPT_DBS`): every
// request against an exempt db skips BOTH buckets, so it serves a burst that
// would deny under per-token = per-db = 1, while a regular db under the same
// ceilings still denies its second request.
#[tokio::test]
async fn exempt_db_skips_both_buckets() -> anyhow::Result<()> {
    use rtdb_server::schema::SchemaDef;
    use rtdb_server::{db, ddl};

    // The exemption must name the db before the state exists, so the name is
    // reserved up front and the db is created below — mirroring `fresh_db`'s
    // create + kanban fixture push.
    let name = crate::common::wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    let state = test_state_with_rate_limit_exemptions(1, 1, vec![name.to_string()]).await;
    let addr = spawn_app(state.clone()).await;

    db::create_database(&state.pool, &name).await?;
    let schema: SchemaDef = serde_json::from_value(crate::common::kanban_schema_json())
        .expect("parse kanban schema fixture");
    ddl::push_schema(&state.pool, &name, schema).await?;

    let (_, token) = mint_token(addr, &name).await;
    let query = json!({"db": name, "query": {"table": "workItems"}});
    for i in 1..=5 {
        let resp = api_post(addr, "/api/query", &token, query.clone()).await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "exempt-db request {i} must bypass both buckets"
        );
    }

    // Control: a non-exempt db keeps its ceilings — with per-token = 1, its
    // token's second request is denied even though the exempt db above never
    // charged any bucket.
    let other = fresh_db(&state).await;
    let (_, other_token) = mint_token(addr, other.as_str()).await;
    let other_query = json!({"db": other, "query": {"table": "workItems"}});
    assert_eq!(
        api_post(addr, "/api/query", &other_token, other_query.clone())
            .await
            .status(),
        reqwest::StatusCode::OK
    );
    assert_eq!(
        api_post(addr, "/api/query", &other_token, other_query)
            .await
            .status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS
    );

    Ok(())
}

// (e) The mutate-arm replay exemption: with the per-token budget exhausted, a
// replayed IDEMPOTENCY KEY this token already submitted skips the per-token
// check and reaches the dedup (200 with the recorded outcome), while a fresh
// key still denies. Scoping is per-token: another token resubmitting the same
// key string is fresh for it and still denied once its own budget is gone.
// Mirrors the recovery shape that motivated the exemption (see
// docs/ARCHITECTURE.md "Transports and rate limiting").
fn insert_work_item_txn() -> serde_json::Value {
    json!({"steps": [{"op": "insert", "table": "workItems", "doc": {
        "projectId": "0".repeat(32),
        "title": "item",
        "status": "backlog",
        "order": 1.0,
        "completedAt": null
    }}]})
}

#[tokio::test]
async fn replayed_idempotent_mutate_skips_the_per_token_budget() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(2, 0).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token_a) = mint_token(addr, &name).await;
    let (_, token_b) = mint_token(addr, &name).await;

    // Token A: first submit charges; the replay of the same key is exempt.
    let body_a =
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "retry-key-a"});
    let resp = api_post(addr, "/api/mutate", &token_a, body_a.clone()).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let first: serde_json::Value = resp.json().await?;
    let resp = api_post(addr, "/api/mutate", &token_a, body_a).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let replayed: serde_json::Value = resp.json().await?;
    assert_eq!(first, replayed, "the replay returns the recorded outcome");

    // One more unique key fills the token's last slot; the next fresh key is
    // denied — the plain per-token ceiling is intact for fresh writes.
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_a,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "unique-1"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_a,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "unique-2"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    let denied: serde_json::Value = resp.json().await?;
    assert_eq!(denied["code"], json!("RATE_LIMITED"));

    // The denied fresh write's OWN key was marked before the denial, so its
    // Retry-After-conformant retry converges: same key, admitted, and the
    // first actual execution of that txn.
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_a,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "unique-2"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Per-token scoping: token B has its own budget and its own seen keys.
    let body_b1 = json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "b-1"});
    let resp = api_post(addr, "/api/mutate", &token_b, body_b1.clone()).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let resp = api_post(addr, "/api/mutate", &token_b, body_b1).await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "token B replays its own key"
    );
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_b,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "b-2"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_b,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "b-3"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    // Resubmitting token A's key with token B is fresh for B, and B's budget
    // is already exhausted, so it denies.
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_b,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "retry-key-a"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    Ok(())
}

#[tokio::test]
async fn patched_rate_limits_apply_on_next_request_without_restart() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    for field in ["perTokenRpm", "perDbRpm"] {
        let state = test_state_with_rate_limits(10, 10).await;
        let addr = spawn_app(state.clone()).await;
        let name = fresh_db(&state).await;
        let (_, token) = mint_token(addr, &name).await;
        let query = json!({"db": name, "query": {"table": "workItems"}});
        assert_eq!(
            api_post(addr, "/api/query", &token, query.clone())
                .await
                .status(),
            reqwest::StatusCode::OK
        );
        for (limit, expected) in [
            (1u32, reqwest::StatusCode::TOO_MANY_REQUESTS),
            (100, reqwest::StatusCode::OK),
        ] {
            // The PATCH persists to the GLOBAL rtdb_config row: hold the
            // harness row lock across the send (CI flake — see
            // common::cluster::config_row_guard).
            let _row_guard = crate::common::cluster::config_row_guard().await;
            let patched = reqwest::Client::new()
                .patch(format!("http://{addr}/admin/config"))
                .header("Authorization", "Bearer test-admin-key")
                .json(&json!({field: limit}))
                .send()
                .await?;
            assert_eq!(patched.status(), reqwest::StatusCode::OK);
            let resp = api_post(addr, "/api/query", &token, query.clone()).await;
            assert_eq!(resp.status(), expected, "{field} patched to {limit}");
            if expected == reqwest::StatusCode::TOO_MANY_REQUESTS {
                let error: serde_json::Value = resp.json().await?;
                assert_eq!(error["code"], "RATE_LIMITED");
            }
        }
    }
    Ok(())
}
