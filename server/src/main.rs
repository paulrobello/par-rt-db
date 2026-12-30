//! Binary entry point: loads `Config` from the `RTDB_*` environment, connects
//! the Postgres pool, builds `AppState` and the router (API routes, admin
//! plane, storage, SPA fallback), and serves HTTP with graceful shutdown on
//! SIGTERM (the OTel exporter, if enabled, flushes on the way down).

use rtdb_server::serve::HEADER_READ_TIMEOUT;
use rtdb_server::{AppState, auth, build_router, config::Config, db};
use sqlx::postgres::PgPoolOptions;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// A read whose client went away closes its connection (`query::ReadConn`), but
/// Postgres only looks while a statement runs when asked to. Not every platform
/// can, so a refusal is logged and the connection is used as it is.
async fn stop_statements_of_gone_clients(conn: &mut sqlx::PgConnection) {
    let set = sqlx::query("SET client_connection_check_interval = '1s'")
        .execute(conn)
        .await;
    if let Err(err) = set {
        tracing::warn!(error = %err, "failed to set client_connection_check_interval");
    }
}

/// Once a minute, for the process lifetime. Replicas may all run it.
async fn sweep_expired_share_grants(pool: sqlx::PgPool) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
    interval.tick().await; // skip the immediate first tick
    loop {
        interval.tick().await;
        match rtdb_server::http_api::sweep_expired_grants(&pool).await {
            Ok(n) if n > 0 => tracing::debug!(expired = n, "share grant sweep: pruned rows"),
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, "share grant sweep failed"),
        }
    }
}

#[tokio::main]
async fn main() {
    // Config is parsed BEFORE the tracing subscriber is installed so the
    // runtime RTDB_OTEL_* knobs (master switch, endpoint, sample ratio) can
    // gate the OTLP layer at boot (ENH-018). Any boot error from config is
    // printed directly — there is no subscriber to log through yet.
    let config = Config::from_env().unwrap_or_else(|err| {
        eprintln!("failed to load configuration: {err}");
        std::process::exit(1);
    });
    // The hot settings are seeded from env, so their knobs are boot knobs
    // too: parsed here, with the rest, so a bad value exits before any
    // connection is opened (RT-021).
    let env_hot = rtdb_server::config::HotConfig::from_env().unwrap_or_else(|err| {
        eprintln!("failed to load configuration: {err}");
        std::process::exit(1);
    });

    // ENH-018: install the global tracing subscriber. Default build → stdout
    // fmt layer (byte-compatible with pre-ENH-018 behavior). `otel` feature +
    // RTDB_OTEL_ENABLED=true → composes an OpenTelemetryLayer exporting OTLP
    // spans to a collector. The guard flushes the exporter on shutdown_signal
    // resolution (held for the process lifetime below).
    let _otel_guard = rtdb_server::tracing_setup::init(&config);

    // ARC-126 / ENH-022: multi-instance status. With `RTDB_MULTI_INSTANCE=true`
    // (Stages 1–4), OAuth login state, the op-feed, presence, rate-limit
    // budgets (`rtdb_auth.rate_counters`), and per-database write ownership
    // (advisory-lock lease on a dedicated connection; the owner runs the db's
    // committer on it, kill -9 hands the lease to the next taker) all
    // coordinate across replicas. Remaining limitation (Stage 4c): a
    // non-owner replica replies CONFLICT to writes until it takes the lease —
    // writes must reach the owning replica; automatic forwarding is the
    // follow-up. Without the flag every process is its own writer for every
    // database, so the boot guard below (RT-073) keeps it to one process per
    // deployment.
    let lost_single_instance = CancellationToken::new();
    let guard_shutdown = CancellationToken::new();
    let mut guard_task: Option<JoinHandle<()>> = None;
    if !config.multi_instance.enabled {
        tracing::info!(
            "single-instance topology: multi-instance coordination (login \
             state, op-feed, presence, shared rate budgets, per-db write \
             ownership) activates with RTDB_MULTI_INSTANCE=true (ENH-022). A \
             second server process on this Postgres without the flag fails \
             boot (RT-073)"
        );
        let guard = acquire_single_instance_guard(&config).await;
        guard_task = Some(tokio::spawn(rtdb_server::single_instance::supervise(
            guard,
            rtdb_server::single_instance::LIVENESS_INTERVAL,
            guard_shutdown.clone(),
            lost_single_instance.clone(),
        )));
    }
    if let Some(warning) =
        trusted_proxy_without_cidrs_warning(config.trusted_proxy, &config.trusted_proxy_cidrs)
    {
        tracing::warn!("{warning}");
    }

    let pool = PgPoolOptions::new()
        .max_connections(config.pool_max_connections)
        // A small warm pool keeps first-of-burst requests off the connect
        // critical path; the committer-per-db model holds connections during
        // fan-out re-runs so a non-zero floor reduces latency variance.
        .min_connections(5)
        // Fail fast under saturation (the sqlx default is 30s, which is a
        // long stall before the eventual `PoolAcquireTimeout` surfaces). 10s
        // is long enough to ride out a brief fan-out spike, short enough that
        // a saturated pool surfaces a diagnosable error to the client.
        .acquire_timeout(std::time::Duration::from_secs(10))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                stop_statements_of_gone_clients(conn).await;
                Ok(())
            })
        })
        .connect(&config.database_url)
        .await
        .unwrap_or_else(|err| {
            eprintln!("{}", db::connect_failure_message(&err));
            std::process::exit(1);
        });

    db::bootstrap(&pool).await.unwrap_or_else(|err| {
        eprintln!("failed to bootstrap database: {err}");
        std::process::exit(1);
    });

    // ARC-009: cancellation + join handles for the fire-and-forget tasks this
    // function spawns directly (the oauth-state sweep, the webhook delivery
    // worker, and the managed-backup task) — separate from `AppState`'s own
    // `background` field (its tasks are spawned inside `AppState::new`).
    // Graceful shutdown below cancels and joins both sets.
    let main_shutdown_token = CancellationToken::new();
    let mut main_bg_handles: Vec<JoinHandle<()>> = Vec::new();

    // ENH-022 Stage 1: gated background sweep of expired OAuth state rows.
    // `rtdb_auth.oauth_states` is the cross-replica login-state table; rows
    // live for the 10-minute login TTL and are also pruned opportunistically at
    // `/begin`, but this task bounds the table even when `/begin` is idle
    // (closes the SEC-132 unbounded-map note). It writes nothing to document
    // tables — a pure reader+DELETE on a side table — so the committer's
    // single-writer invariant is untouched. Runs for the process lifetime;
    // best-effort (errors logged, never aborts).
    {
        let sweep_pool = pool.clone();
        let guest_ttl_days = config.anonymous_session_ttl_days;
        let token = main_shutdown_token.clone();
        main_bg_handles.push(tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = async {
                    let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
                    interval.tick().await; // skip the immediate first tick
                    loop {
                        interval.tick().await;
                        match auth::provider::sweep_oauth_states(&sweep_pool).await {
                            Ok(n) if n > 0 => {
                                tracing::debug!(expired = n, "oauth state sweep: pruned rows");
                            }
                            Ok(_) => {}
                            Err(err) => tracing::warn!(error = %err, "oauth state sweep failed"),
                        }
                        match auth::session::sweep_revoked_tombstones(&sweep_pool).await {
                            Ok(n) if n > 0 => {
                                tracing::debug!(pruned = n, "session tombstone sweep: pruned rows");
                            }
                            Ok(_) => {}
                            Err(err) => {
                                tracing::warn!(error = %err, "session tombstone sweep failed")
                            }
                        }
                        match auth::guest_sweep::sweep_abandoned_guests(&sweep_pool, guest_ttl_days)
                            .await
                        {
                            Ok(n) if n > 0 => {
                                tracing::debug!(pruned = n, "abandoned guest sweep: pruned rows");
                            }
                            Ok(_) => {}
                            Err(err) => {
                                tracing::warn!(error = %err, "abandoned guest sweep failed")
                            }
                        }
                    }
                } => {}
            }
        }));
    }

    if config.storage.share_grants_enabled {
        let sweep = sweep_expired_share_grants(pool.clone());
        let token = main_shutdown_token.clone();
        main_bg_handles.push(tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = sweep => {}
            }
        }));
    }

    // Audit log retention, off by default. Not tied to `audit_log_enabled`:
    // a purge writes audit rows either way.
    if config.audit_log_retention_days > 0 {
        let sweep =
            rtdb_server::audit::run_retention_sweep(pool.clone(), config.audit_log_retention_days);
        let token = main_shutdown_token.clone();
        main_bg_handles.push(tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = sweep => {}
            }
        }));
    }

    // Webhook registry + delivery outbox: only ensured when the feature is
    // enabled at boot. When on, also spawn the single delivery worker that
    // drains the outbox. The worker is best-effort (never panics on transient
    // errors) and runs until the process exits.
    if config.webhooks_enabled {
        db::ensure_webhooks_tables(&pool)
            .await
            .unwrap_or_else(|err| {
                tracing::warn!(error = %err, "failed to ensure rtdb.webhooks tables");
            });
        // SEC-115: every webhook needs a signing secret before the delivery
        // worker drains, so backfill any legacy NULL-secret rows now.
        rtdb_server::webhook::backfill_webhook_secrets(&pool)
            .await
            .unwrap_or_else(|err| {
                tracing::warn!(error = %err, "failed to backfill webhook secrets");
            });
        let (worker_pool, allow_http) = (pool.clone(), config.webhook_allow_http);
        let multi_instance = config.multi_instance.enabled;
        let token = main_shutdown_token.clone();
        main_bg_handles.push(tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = async {
                    // RT-224: replicas share the outbox, so only one delivers.
                    if multi_instance {
                        rtdb_server::webhook::run_leased_delivery_worker(worker_pool, allow_http)
                            .await;
                    } else {
                        rtdb_server::webhook::run_delivery_worker_with(worker_pool, allow_http)
                            .await;
                    }
                } => {}
            }
        }));
    }

    // Managed pg_dump backup task: off by default. When on, a single
    // background task runs `pg_dump` on the configured cron into `backup_dir`,
    // retaining the newest `backup_retention` dumps. The task sleeps in bounded
    // chunks and never aborts the server on a pg_dump/prune failure (logged +
    // continued). The connection string is passed as PG* env vars, never argv.
    // Spawned AFTER `AppState::new` below because each dump opens the schema
    // gate's backup window (`AppState::runtime.schema_gate`) to serialize
    // against tenant schema migrations (2026-11-05 incident) — the task only
    // sleeps until its first cron fire, so the later spawn changes nothing
    // observable.
    let mut spawn_backup_task: Option<(String, String, String, u32)> = None;
    if config.backup.enabled {
        spawn_backup_task = Some((
            config.database_url.clone(),
            config.backup.dir.clone(),
            config.backup.cron.clone(),
            config.backup.retention,
        ));
    } else {
        tracing::info!(
            "managed backups are disabled (RTDB_BACKUP_ENABLED is false); \
             no scheduled pg_dump will run — set RTDB_BACKUP_ENABLED=true to enable"
        );
    }

    let admin_emails: Vec<String> = match std::env::var("RTDB_ADMIN_EMAILS") {
        Ok(v) if !v.is_empty() => v
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        _ => Vec::new(),
    };
    auth::seed_admin_emails(&pool, &admin_emails)
        .await
        .unwrap_or_else(|err| {
            tracing::warn!(error = %err, "failed to seed admin emails");
        });

    // Hot config: load the persisted row if present, else seed from env. A
    // missing row is normal (first boot). A row missing newer fields is NOT an
    // error — `load_hot` overlays it onto the env seed field by field, so an
    // operator's persisted PATCH survives a release that adds a setting. Only a
    // DB error or a structurally invalid row falls back wholesale, logged.
    let hot = match rtdb_server::config::load_hot(&pool, &env_hot).await {
        Ok(Some(h)) => {
            // IMP-003: the overlay is documented ("hot config beats env") but
            // used to leave no trace in the log. Say so once, then name every
            // env knob the row overrides.
            tracing::info!(
                "hot config: the persisted rtdb_config row is overlaid on env; env edits to \
                 the hot settings take effect only through PATCH /admin/config"
            );
            rtdb_server::config::warn_env_overridden(&env_hot, &h);
            h
        }
        Ok(None) => env_hot,
        Err(e) => {
            tracing::warn!(error = %e, "failed to load rtdb_config; falling back to env defaults");
            env_hot
        }
    };

    let port = config.port;
    // Read before `config` moves into `AppState`.
    let drain_bound = std::time::Duration::from_millis(config.shutdown_drain_ms);
    let trusted_proxy = config.trusted_proxy;
    let state = AppState::new(pool, config, hot);
    rtdb_server::log_spa_mode(state.config.static_dir.as_deref());

    // Restarts and owner deaths leave due jobs and workflows with no tasks
    // running them; the sweep runs beside serving, so readiness never waits.
    if let Some(sweep) = state
        .realtime
        .committers
        .spawn_wake_sweep(std::time::Duration::from_secs(
            state.config.wake_sweep_interval_secs,
        ))
    {
        let token = main_shutdown_token.clone();
        main_bg_handles.push(tokio::spawn(async move {
            let abort = sweep.abort_handle();
            tokio::select! {
                () = token.cancelled() => abort.abort(),
                _ = sweep => {}
            }
        }));
    }

    // The managed backup task (see the block above for why it waits for
    // `AppState`): each dump opens the shared schema gate's backup window so
    // schema DDL defers and in-flight DDL drains before the dump reads.
    if let Some((db_url, dir, cron, retention)) = spawn_backup_task {
        let schema_gate = state.runtime.schema_gate.clone();
        let fut = rtdb_server::backup::run_backup_task(db_url, dir, cron, retention, schema_gate);
        let token = main_shutdown_token.clone();
        main_bg_handles.push(tokio::spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = fut => {}
            }
        }));
    }
    // Cloned so `state` survives past `build_router` (which consumes its
    // argument into the router's extension state) for the ARC-009 shutdown
    // drain below — cheap, `AppState` is only ever held behind an `Arc`.
    let shutdown_state = state.clone();
    let router = build_router(state);

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .unwrap_or_else(|err| {
            eprintln!("failed to bind to port {port}: {err}");
            std::process::exit(1);
        });

    tracing::info!("listening on 0.0.0.0:{port}");

    // Audit 2026-11-11 (SEC-001): with the flag false, `client_ip_key` keys
    // every per-IP rate-limit bucket off the connection peer address — the safe
    // posture for a directly reachable deploy (SEC-201), but behind a reverse
    // proxy or tunnel every request shares the proxy hop's peer address, so
    // per-IP ceilings (admin login, anonymous mint, public storage serve)
    // collapse onto one bucket an attacker can exhaust to lock operators out.
    if !trusted_proxy {
        tracing::warn!(
            "RTDB_TRUSTED_PROXY is unset/false: per-IP rate-limit buckets key \
             off the connection peer address. Directly reachable, this is the \
             safe posture; behind a reverse proxy or tunnel every client \
             collapses into one shared bucket — set RTDB_TRUSTED_PROXY=true \
             (see deploy/README.md, \"Rate limiting behind the tunnel\")"
        );
    }

    // The serve loop passes the peer `SocketAddr` to handlers as
    // `ConnectInfo<SocketAddr>` — used by the per-IP rate limit on the
    // unauthenticated public storage serve route (SEC-004). When deploying
    // behind a trusted proxy (the Cloudflare tunnel in production) the IP is
    // read from `X-Forwarded-For` first, with ConnectInfo as the fallback for
    // direct connections.
    // The shutdown signal has two consumers — the serve loop's drain and the
    // deadline that bounds it (`RTDB_SHUTDOWN_DRAIN_MS`) — but
    // each takes its future by value, so a token carries
    // the single `shutdown_signal()` await to both.
    let serve_token = CancellationToken::new();
    tokio::spawn({
        let token = serve_token.clone();
        let shutdown_state = shutdown_state.clone();
        let lost_single_instance = lost_single_instance.clone();
        async move {
            tokio::select! {
                () = shutdown_signal() => {}
                () = lost_single_instance.cancelled() => {}
            }
            // RT-038: tell every open `/sync` socket to close politely while
            // the HTTP drain starts — the drain cannot complete until the
            // WS handlers return, and `BackgroundTasks::shutdown` (which
            // cancels `background.token`) runs only after the drain.
            shutdown_state.ws_shutdown.cancel();
            token.cancel();
        }
    });

    let serve = rtdb_server::serve::serve(listener, router, HEADER_READ_TIMEOUT, {
        let token = serve_token.clone();
        async move { token.cancelled().await }
    });

    rtdb_server::shutdown::serve_with_drain_bound(
        serve,
        async move { serve_token.cancelled().await },
        drain_bound,
    )
    .await
    .unwrap_or_else(|err| {
        eprintln!("server error: {err}");
        std::process::exit(1);
    });

    // ARC-009: the serve loop has already stopped accepting new
    // connections and has either drained in-flight requests or hit the
    // `RTDB_SHUTDOWN_DRAIN_MS` bound — now stop the fire-and-forget
    // background tasks that outlive it. `AppState`'s own tasks (idle
    // reclaimer*, presence flush, PgListener loops, rate-limit sweep, forward
    // listener/sweeper) go through `BackgroundTasks::shutdown`; the tasks
    // spawned directly in this function (oauth sweep, webhook delivery
    // worker, backup task) go through `main_shutdown_token`/`main_bg_handles`.
    // (*idle reclaimer is not yet tracked — see the ARC-009 note in
    // `AppState::new`.)
    let shutdown_timeout = std::time::Duration::from_secs(5);
    main_shutdown_token.cancel();
    for h in &main_bg_handles {
        h.abort();
    }
    let n = main_bg_handles.len();
    match tokio::time::timeout(shutdown_timeout, futures::future::join_all(main_bg_handles)).await {
        Ok(_) => tracing::info!(count = n, "main-owned background tasks exited on shutdown"),
        Err(_) => tracing::warn!(
            count = n,
            "main-owned background tasks did not exit within the shutdown timeout"
        ),
    }
    shutdown_state.background.shutdown(shutdown_timeout).await;
    guard_shutdown.cancel();
    if let Some(task) = guard_task {
        let _ = tokio::time::timeout(shutdown_timeout, task).await;
    }
    tracing::info!("shutdown complete");
    if lost_single_instance.is_cancelled() {
        std::process::exit(1);
    }
}

/// RT-073: takes the single-instance lock or exits the process. Called only
/// with `RTDB_MULTI_INSTANCE` off, before the pool opens or any DDL runs, so a
/// second process on the same deployment never serves and never touches the
/// schema.
async fn acquire_single_instance_guard(
    config: &Config,
) -> rtdb_server::single_instance::SingleInstanceGuard {
    use rtdb_server::single_instance as guard;
    let options = guard::parse_options(&config.database_url).unwrap_or_else(|err| {
        eprintln!("failed to parse RTDB_DATABASE_URL: {err}");
        std::process::exit(1);
    });
    let key = guard::lock_key(&options, &config.public_url);
    match guard::SingleInstanceGuard::acquire(&options, key).await {
        Ok(Some(held)) => held,
        Ok(None) => {
            eprintln!("{}", already_serving_message());
            tracing::error!("{}", already_serving_message());
            std::process::exit(1);
        }
        Err(err) if db::is_auth_failure(&err) => {
            eprintln!("{}", db::connect_failure_message(&err));
            std::process::exit(1);
        }
        Err(err) => {
            eprintln!("failed to take the single-instance lock: {err}");
            std::process::exit(1);
        }
    }
}

fn already_serving_message() -> &'static str {
    "another server process already serves this deployment (same Postgres database and \
     RTDB_PUBLIC_URL): running two servers without RTDB_MULTI_INSTANCE=true splits writes \
     and realtime pushes, so this process is exiting. Set RTDB_MULTI_INSTANCE=true on every \
     replica to run more than one, or stop the other process"
}

/// RT-049: with `RTDB_TRUSTED_PROXY=true` and no `RTDB_TRUSTED_PROXY_CIDRS`,
/// forwarding headers are believed from every peer, so any client that can
/// reach the port directly can spoof its IP and session-binding headers.
fn trusted_proxy_without_cidrs_warning(
    trusted_proxy: bool,
    cidrs: &[(std::net::IpAddr, u8)],
) -> Option<&'static str> {
    (trusted_proxy && cidrs.is_empty()).then_some(
        "RTDB_TRUSTED_PROXY=true with RTDB_TRUSTED_PROXY_CIDRS unset: forwarding \
         headers are trusted from every peer, so a client that reaches this port \
         directly can forge its IP; set RTDB_TRUSTED_PROXY_CIDRS to the proxy's \
         address range",
    )
}

/// Resolves on SIGINT or SIGTERM, whichever arrives first. If a signal
/// handler fails to install, that branch never resolves (logged once) rather
/// than panicking — the other signal (or an operator's stronger signal) still
/// terminates the process.
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to install SIGINT handler");
            std::future::pending::<()>().await;
        }
    };

    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }

    tracing::info!("shutting down");
}

#[cfg(test)]
mod tests {
    use super::{already_serving_message, trusted_proxy_without_cidrs_warning};

    #[test]
    fn already_serving_message_names_the_flag() {
        assert!(already_serving_message().contains("RTDB_MULTI_INSTANCE"));
    }

    #[test]
    fn warns_only_when_trusted_proxy_has_no_cidrs() {
        let cidr = (
            std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 0)),
            8,
        );
        let warning = trusted_proxy_without_cidrs_warning(true, &[]).unwrap_or_default();
        assert!(warning.contains("RTDB_TRUSTED_PROXY_CIDRS"));
        assert!(trusted_proxy_without_cidrs_warning(true, &[cidr]).is_none());
        assert!(trusted_proxy_without_cidrs_warning(false, &[]).is_none());
        assert!(trusted_proxy_without_cidrs_warning(false, &[cidr]).is_none());
    }

    /// Both long-lived services of the shipped compose file must cap their
    /// container logs: an unbounded `json-file` log grows by megabytes per
    /// second under a write flood (RT-072).
    #[test]
    fn shipped_compose_rotates_container_logs() {
        let compose = include_str!("../../docker-compose.yml");
        for service in ["postgres", "server"] {
            let block = service_block(compose, service)
                .unwrap_or_else(|| panic!("{service} service missing from docker-compose.yml"));
            assert!(
                block.contains("logging:"),
                "{service} has no logging section"
            );
            assert!(
                block.contains("max-size:"),
                "{service} log size is not capped"
            );
            assert!(
                block.contains("max-file:"),
                "{service} log file count is not capped"
            );
        }
    }

    /// The body of one top-level compose service: every line up to the next
    /// service or top-level key.
    fn service_block(compose: &str, service: &str) -> Option<String> {
        let mut lines = compose.lines();
        lines.find(|line| *line == format!("  {service}:"))?;
        Some(
            lines
                .take_while(|line| {
                    line.is_empty()
                        || line.starts_with("    ")
                        || (line.starts_with("  ") && line.trim_start().starts_with('#'))
                })
                .collect::<Vec<_>>()
                .join("\n"),
        )
    }
}
