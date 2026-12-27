use rtdb_server::config::HotConfig;
use rtdb_server::{
    AppState, build_router,
    config::{Config, OAuthConfig},
};

fn test_config() -> Config {
    Config {
        port: 0,
        admin_key: "canary-secret-admin-key".into(),
        public_url: "http://localhost:0".into(),
        oauth: OAuthConfig::default(),
        max_affected_docs: 100,
        static_dir: None,
        pool_max_connections: 75,
        schema_cache_max_entries: 1024,
        slow_query_ms: 0,
        slow_query_capacity: 200,
        slow_query_log_params: false,
        audit_log_enabled: false,
        audit_log_retention_days: 0,
        oauth_login_csrf: true,
        webhooks_enabled: false,
        webhook_allow_http: false,
        subs_verify_skip_every: 0,
        ttl_sweep_interval_secs: 60,
        ttl_batch: 5000,
        presence_enabled: false,
        presence_max_state_bytes: 1024,
        presence_max_room_size: 100,
        presence_max_rooms_per_conn: 32,
        presence_max_room_bytes: 256,
        presence_broadcast_interval_ms: 50,
        presence_update_limit_per_sec: 20,
        presence_max_ttl_ms: 300_000,
        presence_beat_interval_ms: 5000,
        presence_beat_timeout_ms: 15000,
        auth_anonymous_enabled: false,
        anonymous_session_ttl_days: 1,
        quota_cache_ttl_secs: 60,
        db_idle_reclaim_secs: 0,
        wake_sweep_interval_secs: 0,
        cookie_secure: false,
        trusted_proxy: false,
        shutdown_drain_ms: 30_000,
        otel_enabled: false,
        otel_endpoint: String::new(),
        otel_service_name: String::new(),
        otel_sample_ratio: 0.0,
        limits: rtdb_server::config::LimitsConfig {
            exact: false,
            sync_ms: 1000,
            storage_per_ip_rpm: 0,
            anonymous_per_ip_rpm: 0,
            admin_per_ip_rpm: 0,
            oauth_begin_per_ip_rpm: 0,
            rate_limit_exempt_dbs: Vec::new(),
        },
        storage: rtdb_server::config::StorageConfig {
            require_signed_urls: rtdb_server::config::SignedUrlsScope::Off,
            share_grants_enabled: false,
            image: rtdb_server::config::ImageTransformConfig {
                enabled: true,
                max_dim: 2048,
                max_pixels: 25_000_000,
                cache_bytes: 256 * 1024 * 1024,
                concurrency: 4,
                default_quality: 80,
            },
        },
        backup: rtdb_server::config::BackupConfig {
            enabled: false,
            cron: "0 3 * * *".into(),
            dir: "./backups".into(),
            retention: 7,
        },
        multi_instance: rtdb_server::config::MultiInstanceConfig {
            enabled: false,
            instance_id: None,
            forward_timeout_ms: 5000,
            forward_concurrency: 64,
        },
        database_url: std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into()),
        ..Default::default()
    }
}

fn test_hot() -> HotConfig {
    HotConfig {
        allowed_origins: vec!["http://localhost:5173".into()],
        session_ttl_days: 30,
        max_file_size: 50 * 1024 * 1024,
        idempotency_ttl_ms: rtdb_server::mutation_log::DEFAULT_DEDUP_TTL_MS,
        max_tables_per_db: 0,
        max_storage_bytes_per_db: 0,
        max_subs_per_db: 0,
        change_log_max_rows: rtdb_server::change_log::DEFAULT_MAX_ROWS,
        per_token_rpm: 0,
        per_db_rpm: 0,
    }
}

#[tokio::test]
async fn healthz_returns_diagnostics() -> anyhow::Result<()> {
    let pool = crate::common::test_pool(&test_config().database_url).await?;
    let state = AppState::new(pool, test_config(), test_hot());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(axum::serve(listener, build_router(state)).into_future());

    let resp = reqwest::get(format!("http://{addr}/healthz")).await?;
    assert_eq!(resp.status(), 200);
    let text = resp.text().await?;
    // The route is unauthenticated: no configured secret may appear in the body.
    assert!(!text.contains("canary"), "healthz leaked a secret: {text}");

    let body: serde_json::Value = serde_json::from_str(&text)?;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["postgres"], true);
    // SEC-129: the build fingerprint (version/git_commit/build_timestamp) is
    // gated behind admin auth; an unauthenticated request must not leak it.
    assert!(
        body["version"].is_null(),
        "version leaked unauthenticated: {text}"
    );
    assert!(
        body["git_commit"].is_null(),
        "git_commit leaked unauthenticated: {text}"
    );
    assert!(
        body["build_timestamp"].is_null(),
        "build_timestamp leaked unauthenticated: {text}"
    );
    assert!(body["started_at"].is_string());
    assert!(
        body["uptime_seconds"].as_u64().unwrap() < 120,
        "uptime should be near zero for a freshly spawned server"
    );

    // Pool-stall watchdog (prod degradation hardening): the monitor probes
    // the pool immediately on spawn; poll briefly so the assertion doesn't
    // race the probe cadence. The probe latency must land as a plain number
    // and every degradation reason must stay within the two known watchdog
    // values (structural pin for consumers — no threshold-dependent assert,
    // so a loaded CI box cannot flake it).
    let mut probed: Option<serde_json::Value> = None;
    let mut reasons = Vec::new();
    let mut primary_reason = Option::<String>::None;
    for _ in 0..40 {
        let text = reqwest::get(format!("http://{addr}/healthz"))
            .await?
            .text()
            .await?;
        let polled: serde_json::Value = serde_json::from_str(&text)?;
        if polled["pool_probe_wait_us"].is_u64() {
            probed = Some(polled["pool_probe_wait_us"].clone());
        }
        reasons = polled["degraded_reasons"]
            .as_array()
            .map(|a| a.to_vec())
            .unwrap_or_default();
        primary_reason = polled["degraded_reason"].as_str().map(str::to_string);
        if probed.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let wait = probed.expect("pool monitor should complete its first probe within ~4s of spawn");
    assert!(
        wait.as_u64().unwrap() < 5_000_000,
        "probe latency must stay under the probe timeout: {wait}"
    );
    let known = ["pool_stalled", "committer_queue_sustained_wait"];
    for r in &reasons {
        let v = r.as_str().expect("degraded_reasons entries are strings");
        assert!(
            known.contains(&v),
            "unknown degraded_reason value {v:?} — a new watchdog reason must be added here"
        );
    }
    // `degraded_reason` mirrors the PRIMARY (first) reason; null when none.
    assert_eq!(
        primary_reason.as_deref(),
        reasons.first().and_then(|r| r.as_str()),
        "degraded_reason must equal degraded_reasons[0]"
    );

    // An admin-authed request DOES surface the fingerprint (SEC-129).
    let admin_resp = reqwest::Client::new()
        .get(format!("http://{addr}/healthz"))
        .header("Authorization", "Bearer canary-secret-admin-key")
        .send()
        .await?;
    assert_eq!(admin_resp.status(), 200);
    let admin_body: serde_json::Value = serde_json::from_str(&admin_resp.text().await?)?;
    assert_eq!(admin_body["version"], env!("CARGO_PKG_VERSION"));
    assert!(admin_body["git_commit"].is_string());
    assert!(admin_body["build_timestamp"].is_string());
    Ok(())
}

// IMP-020 follow-up: `/healthz` names the hot knobs a persisted row (or live
// PATCH) pins away from env, so an operator sees an ignored env edit without
// the boot log. The route is public, so the field carries names only: the env
// value (555 here) must never appear in the body.
#[tokio::test]
async fn healthz_lists_overridden_hot_knobs_by_name_only() -> anyhow::Result<()> {
    // nextest runs this test in its own process, so the env edit cannot reach
    // another test.
    unsafe {
        std::env::set_var("RTDB_RATE_LIMIT_PER_DB_RPM", "555");
        std::env::remove_var("RTDB_MAX_SUBS_PER_DB");
    }
    let pool = crate::common::test_pool(&test_config().database_url).await?;
    // `test_hot` pins per_db_rpm to 0, which differs from the env value above,
    // exactly as a persisted row would after a PATCH.
    let state = AppState::new(pool, test_config(), test_hot());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(axum::serve(listener, build_router(state)).into_future());

    let text = reqwest::get(format!("http://{addr}/healthz"))
        .await?
        .text()
        .await?;
    let body: serde_json::Value = serde_json::from_str(&text)?;
    let overridden: Vec<&str> = body["hot_overridden"]
        .as_array()
        .expect("hot_overridden is present when a knob is overridden")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        overridden.contains(&"RTDB_RATE_LIMIT_PER_DB_RPM"),
        "overridden knob missing: {text}"
    );
    assert!(
        !overridden.contains(&"RTDB_MAX_SUBS_PER_DB"),
        "an unset knob is not an override: {text}"
    );
    assert!(!text.contains("555"), "healthz leaked an env value: {text}");
    Ok(())
}

async fn spawn_for_cors() -> anyhow::Result<std::net::SocketAddr> {
    let pool = crate::common::test_pool(&test_config().database_url).await?;
    let state = AppState::new(pool, test_config(), test_hot());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(axum::serve(listener, build_router(state)).into_future());
    Ok(addr)
}

#[tokio::test]
async fn cors_preflight_echoes_allowed_origin() -> anyhow::Result<()> {
    let addr = spawn_for_cors().await?;

    let resp = reqwest::Client::new()
        .request(reqwest::Method::OPTIONS, format!("http://{addr}/api/query"))
        .header("Origin", "http://localhost:5173")
        .header("Access-Control-Request-Method", "POST")
        .send()
        .await?;

    assert_eq!(
        resp.headers()
            .get("access-control-allow-origin")
            .map(|v| v.to_str().unwrap()),
        Some("http://localhost:5173")
    );
    Ok(())
}

// ARC-013: `X-Rtdb-Protocol` rides every SDK HTTP call, so it must survive the
// CORS preflight — a cross-origin browser caller lists it in
// `Access-Control-Request-Headers`, and an `allow_headers` set that omits it
// fails the preflight and blocks the request before any handler runs.
#[tokio::test]
async fn cors_preflight_allows_the_protocol_version_header() -> anyhow::Result<()> {
    let addr = spawn_for_cors().await?;

    let resp = reqwest::Client::new()
        .request(reqwest::Method::OPTIONS, format!("http://{addr}/api/query"))
        .header("Origin", "http://localhost:5173")
        .header("Access-Control-Request-Method", "POST")
        .header("Access-Control-Request-Headers", "x-rtdb-protocol")
        .send()
        .await?;

    let allowed = resp
        .headers()
        .get("access-control-allow-headers")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    assert!(
        allowed.contains("x-rtdb-protocol"),
        "preflight must allow the protocol-version header, got: {allowed:?}"
    );
    Ok(())
}

#[tokio::test]
async fn cors_preflight_omits_header_for_disallowed_origin() -> anyhow::Result<()> {
    let addr = spawn_for_cors().await?;

    let resp = reqwest::Client::new()
        .request(reqwest::Method::OPTIONS, format!("http://{addr}/api/query"))
        .header("Origin", "http://evil.example")
        .header("Access-Control-Request-Method", "POST")
        .send()
        .await?;

    assert!(resp.headers().get("access-control-allow-origin").is_none());
    Ok(())
}

// SEC-205: the /metrics Prometheus text carries `rtdb_build_info` (exact
// build identity), so the text branch is admin-gated like /admin/metrics.
// The SPA-fallback HTML branch is deployment-dependent and not covered here.
#[tokio::test]
async fn metrics_prometheus_branch_is_admin_gated() -> anyhow::Result<()> {
    let pool = crate::common::test_pool(&test_config().database_url).await?;
    let state = AppState::new(pool, test_config(), test_hot());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(axum::serve(listener, build_router(state)).into_future());

    // No bearer: the Prometheus branch must not render metrics or build
    // identity.
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/metrics"))
        .header("Accept", "text/plain")
        .send()
        .await?;
    assert_eq!(resp.status(), 401);
    let body = resp.text().await?;
    assert!(
        !body.contains("rtdb_build_info"),
        "unauthenticated /metrics leaked build info: {body}"
    );

    // With the admin key: full export renders.
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/metrics"))
        .header("Accept", "text/plain")
        .header("Authorization", "Bearer canary-secret-admin-key")
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let body = resp.text().await?;
    assert!(
        body.contains("rtdb_build_info"),
        "admin-authed /metrics must still render the export"
    );
    Ok(())
}
