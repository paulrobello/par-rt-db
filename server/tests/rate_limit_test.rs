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
        let _ = limiter.check(key("storage"), 10, 1).await;
    }
    assert!(
        matches!(
            limiter.check(key("storage"), 10, 1).await,
            RateDecision::Denied { .. }
        ),
        "the storage budget for this IP must be exhausted"
    );
    assert_eq!(
        limiter.check(key("admin_login"), 10, 1).await,
        RateDecision::Allowed,
        "SEC-005: exhausting one route's per-IP budget must not spend another's"
    );
    assert_eq!(
        limiter.check(key("anon_mint"), 10, 1).await,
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
            replica_a.check(key.clone(), limit, 1).await,
            RateDecision::Allowed,
            "replica A request {i} is within its own local budget"
        );
    }
    for i in 1..=3 {
        assert_eq!(
            replica_b.check(key.clone(), limit, 1).await,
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
                replica.check(key.clone(), limit, 1).await,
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

    // A denied fresh write's OWN key is not recorded (RT-205): the key is
    // marked only after the rate check admits it, so resubmitting it is
    // still charged and denied again.
    let resp = api_post(
        addr,
        "/api/mutate",
        &token_a,
        json!({"db": name, "txn": insert_work_item_txn(), "idempotencyKey": "unique-2"}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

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

// ==== RT-090 / RT-122 / RT-124 / RT-172: the per-peer-address bucket ====
//
// Shaped after the campaign repros: on the shipped compose
// (`RTDB_TRUSTED_PROXY=true`, `RTDB_TRUSTED_PROXY_CIDRS` empty) the per-IP
// key is derived from caller-chosen forwarding headers, so rotating
// `X-Forwarded-For` minted a fresh bucket per request and any limiter keyed
// only on it was decorative. Each test below sets a small per-IP limit with
// a trusted proxy and proves the peer-address bucket
// (`limit * PEER_IP_RPM_MULTIPLIER`) denies from the same peer even though
// every request carries a fresh header key. The distinct-legitimate-peer
// independence property is pinned at the mechanism level by the unit tests
// on `check_ip_with_peer` — a single reqwest client cannot vary the TCP
// peer, only the headers.

async fn spawn_with(
    config: rtdb_server::config::Config,
) -> anyhow::Result<(std::sync::Arc<rtdb_server::AppState>, SocketAddr)> {
    let pool = crate::common::test_pool(&config.database_url)
        .await
        .expect("connect to test postgres");
    rtdb_server::db::bootstrap(&pool)
        .await
        .expect("bootstrap rtdb_auth");
    let state = rtdb_server::AppState::new(pool, config, crate::common::test_hot());
    let addr = spawn_app(state.clone()).await;
    Ok((state, addr))
}

// RT-090 (HIGH): POST /admin/login brute-force limit is bypassed by rotating
// X-Forwarded-For. With limit 1 the peer ceiling is 10: the first 10 rotated
// guesses still reach the key compare (401), then the peer bucket denies
// before the compare. On the pre-fix code every request landed in a fresh
// per-IP bucket, so all 12 answered 401 and this test failed at the 429
// assertions.
#[tokio::test]
async fn rt090_rotating_xff_cannot_escape_the_admin_login_peer_bucket() -> anyhow::Result<()> {
    let mut config = crate::common::test_config();
    config.trusted_proxy = true;
    config.limits.admin_per_ip_rpm = 1;
    let (_state, addr) = spawn_with(config).await?;
    let client = reqwest::Client::new();

    let mut statuses = Vec::new();
    for i in 0..12 {
        let resp = client
            .post(format!("http://{addr}/admin/login"))
            .header("x-forwarded-for", format!("10.0.0.{i}"))
            .json(&serde_json::json!({"adminKey": "wrong"}))
            .send()
            .await?;
        statuses.push(resp.status().as_u16());
    }

    assert_eq!(
        &statuses[..10],
        &[401u16; 10],
        "each rotated guess below the peer ceiling reaches the key compare"
    );
    assert!(
        statuses[10..].iter().all(|s| *s == 429),
        "past the peer ceiling ({statuses:?}) every further rotated guess must be denied"
    );
    Ok(())
}

// RT-122: public GET /storage/{id} per-IP limiter bypassed by rotating
// X-Forwarded-For. Limit 2 -> peer ceiling 20: twenty rotated GETs are
// served, the 21st is 429.
#[tokio::test]
async fn rt122_rotating_xff_cannot_escape_the_storage_serve_peer_bucket() -> anyhow::Result<()> {
    let mut config = crate::common::test_config();
    config.trusted_proxy = true;
    config.limits.storage_per_ip_rpm = 2;
    let (state, addr) = spawn_with(config).await?;
    let db = fresh_db(&state).await;
    let client = reqwest::Client::new();
    let token_resp = admin_post(
        addr,
        "/admin/mint-token",
        serde_json::json!({"db": db, "name": "rt122"}),
    )
    .await;
    assert_eq!(token_resp.status(), reqwest::StatusCode::OK);
    let token_body: serde_json::Value = token_resp.json().await?;
    let token = token_body["token"].as_str().expect("token").to_string();
    let id: String = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "text/plain")
        .body("hello")
        .send()
        .await?
        .json::<serde_json::Value>()
        .await?["id"]
        .as_str()
        .expect("blob id")
        .to_string();

    let mut statuses = Vec::new();
    for i in 0..21 {
        let resp = client
            .get(format!("http://{addr}/storage/{id}"))
            .header("x-forwarded-for", format!("10.9.{}.{}", i / 250, i % 250))
            .send()
            .await?;
        statuses.push(resp.status().as_u16());
    }

    assert_eq!(
        &statuses[..20],
        &[200u16; 20],
        "each rotated GET below the peer ceiling is served"
    );
    assert_eq!(statuses[20], 429, "the 21st rotated GET must be denied");
    Ok(())
}

// RT-172 (share read): GET /share/{token} rides the same storage limiter and
// now the same peer bucket. Limit 2 -> peer ceiling 20; the token is garbage
// (the limiter runs before grant resolution, so denials are observable 429s).
#[tokio::test]
async fn rt172_rotating_xff_cannot_escape_the_share_read_peer_bucket() -> anyhow::Result<()> {
    let mut config = crate::common::test_config();
    config.trusted_proxy = true;
    config.limits.storage_per_ip_rpm = 2;
    config.storage.share_grants_enabled = true;
    let (_state, addr) = spawn_with(config).await?;
    let client = reqwest::Client::new();

    let mut statuses = Vec::new();
    for i in 0..21 {
        let resp = client
            .get(format!("http://{addr}/share/abc"))
            .header("x-forwarded-for", format!("10.1.0.{i}"))
            .send()
            .await?;
        statuses.push(resp.status().as_u16());
    }

    assert!(
        statuses[..20].iter().all(|s| *s != 429),
        "each rotated share read below the peer ceiling must not be limited"
    );
    assert_eq!(
        statuses[20], 429,
        "the 21st rotated share read must be denied"
    );
    Ok(())
}

// RT-124: POST /auth/anonymous per-IP mint limit bypassed by rotating
// X-Forwarded-For. Limit 1 -> peer ceiling 10: ten mints succeed, the 11th
// is 429 (before the fix all 12 minted).
#[tokio::test]
async fn rt124_rotating_xff_cannot_escape_the_anonymous_mint_peer_bucket() -> anyhow::Result<()> {
    let mut config = crate::common::test_config();
    config.trusted_proxy = true;
    config.auth_anonymous_enabled = true;
    config.limits.anonymous_per_ip_rpm = 1;
    let (state, addr) = spawn_with(config).await?;
    // RT-173: every mint names an opted-in database.
    let db_mint = crate::common::wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    rtdb_server::db::create_database(&state.pool, &db_mint).await?;
    sqlx::query("UPDATE rtdb_auth.databases SET anonymous_enabled = TRUE WHERE name = $1")
        .bind(db_mint.as_str())
        .execute(&state.pool)
        .await?;
    let client = reqwest::Client::new();

    let mut statuses = Vec::new();
    for i in 0..12 {
        let resp = client
            .post(format!("http://{addr}/auth/anonymous"))
            .header("x-forwarded-for", format!("10.7.0.{i}"))
            .json(&serde_json::json!({ "db": db_mint.as_str() }))
            .send()
            .await?;
        statuses.push(resp.status().as_u16());
    }

    assert_eq!(
        &statuses[..10],
        &[200u16; 10],
        "each rotated mint below the peer ceiling succeeds"
    );
    assert!(
        statuses[10..].iter().all(|s| *s == 429),
        "past the peer ceiling ({statuses:?}) minting must be denied"
    );
    Ok(())
}

// RT-172 (enroll): POST /auth/enroll carries the anonymous per-IP ceiling
// under the distinct `enroll` route key; the peer bucket bounds it the same
// way. Limit 1 -> peer ceiling 10; the grant is garbage — the limiter runs
// before redemption, so the 429s are observable.
#[tokio::test]
async fn rt172_rotating_xff_cannot_escape_the_enroll_peer_bucket() -> anyhow::Result<()> {
    let mut config = crate::common::test_config();
    config.trusted_proxy = true;
    config.limits.anonymous_per_ip_rpm = 1;
    let (_state, addr) = spawn_with(config).await?;
    let client = reqwest::Client::new();

    let mut statuses = Vec::new();
    for i in 0..12 {
        let resp = client
            .post(format!("http://{addr}/auth/enroll"))
            .header("x-forwarded-for", format!("10.4.0.{i}"))
            .json(&serde_json::json!({"grant": "garbage"}))
            .send()
            .await?;
        statuses.push(resp.status().as_u16());
    }

    assert!(
        statuses[..10].iter().all(|s| *s != 429),
        "each rotated redemption below the peer ceiling must not be limited"
    );
    assert!(
        statuses[10..].iter().all(|s| *s == 429),
        "past the peer ceiling ({statuses:?}) redemption must be denied"
    );
    Ok(())
}

// RT-120: a batch is charged one rate-limit unit per ENTRY, not one per
// request. With perTokenRpm=3, a 5-query batch cannot fit in a whole window and
// is denied outright (429); a 3-query batch spends exactly the window; the next
// single query is denied because the budget is spent. On the pre-fix behavior
// the first assertion fails: every request charged 1, so the 5-query batch
// returned 200.
#[tokio::test]
async fn batch_query_is_charged_one_unit_per_entry() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(3, 0).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    // Five queries against a three-per-minute budget: denied whole, 429 with
    // the standard envelope.
    let queries: Vec<serde_json::Value> = (0..5)
        .map(|_| serde_json::json!({"table": "workItems"}))
        .collect();
    let resp = api_post(
        addr,
        "/api/query-batch",
        &token,
        json!({"db": name, "queries": queries}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        "a batch whose entry count exceeds the whole per-token window is denied"
    );
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], json!("RATE_LIMITED"));

    // Exactly the window: admitted once, and it consumes the budget.
    let queries: Vec<serde_json::Value> = (0..3)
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

    // The window is spent: even a single query is denied now.
    let resp = api_post(
        addr,
        "/api/query",
        &token,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        "the batch consumed the window, so a single query is denied"
    );

    Ok(())
}

// RT-120 mirror for the write transport: a 3-entry mutate-batch charges all 3
// units of the per-token budget, so a following single /api/mutate is denied.
// Pre-fix, the batch charged 1 and the mutate succeeded.
#[tokio::test]
async fn batch_mutate_is_charged_one_unit_per_entry() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(3, 0).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token) = mint_token(addr, &name).await;

    let entry = json!({"txn": insert_work_item_txn()});
    let txns: Vec<serde_json::Value> = (0..3).map(|_| entry.clone()).collect();
    let resp = api_post(
        addr,
        "/api/mutate-batch",
        &token,
        json!({"db": name, "txns": txns}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "a batch exactly the size of the window is admitted"
    );
    let body: serde_json::Value = resp.json().await?;
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| r["ok"] == json!(true)));

    // Budget spent by the batch: the next single mutate is denied.
    let resp = api_post(
        addr,
        "/api/mutate",
        &token,
        json!({"db": name, "txn": insert_work_item_txn()}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        "a 3-entry batch spends the whole per-token budget"
    );

    Ok(())
}

// RT-120: the per-db aggregate bucket is also charged per entry — with
// perDbRpm=2, one token's 2-query batch consumes the db-wide budget and a
// DIFFERENT token's single query for the same db is denied. Pre-fix the batch
// charged the db bucket 1, so token B's query succeeded.
#[tokio::test]
async fn batch_query_charges_the_per_db_budget_per_entry() -> anyhow::Result<()> {
    let _pinned = PinnedMinute::pin();
    let state = test_state_with_rate_limits(0, 2).await;
    let addr = spawn_app(state.clone()).await;
    let name = fresh_db(&state).await;
    let (_, token_a) = mint_token(addr, &name).await;
    let (_, token_b) = mint_token(addr, &name).await;

    let queries: Vec<serde_json::Value> = (0..2)
        .map(|_| serde_json::json!({"table": "workItems"}))
        .collect();
    let resp = api_post(
        addr,
        "/api/query-batch",
        &token_a,
        json!({"db": name, "queries": queries}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let resp = api_post(
        addr,
        "/api/query",
        &token_b,
        json!({"db": name, "query": {"table": "workItems"}}),
    )
    .await;
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        "the batch consumed the shared per-db budget"
    );
    assert!(resp.headers().get(reqwest::header::RETRY_AFTER).is_some());

    Ok(())
}
