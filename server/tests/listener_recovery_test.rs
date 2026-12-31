//! Recovery paths of the multi-instance LISTEN listeners. The victim is a
//! standalone replica on its own pool, tagged with a unique
//! `application_name` so a test can terminate exactly its listener sessions.
//! The cluster's A replica is always the writer.

use std::time::Duration;

use serde_json::json;
use sqlx::PgPool;

use crate::common::cluster::{
    Cluster, ReplicaId, ReplicaOpts, config_row_guard, named_pool, standalone_replica,
};
use crate::config_convergence_test::{patch_config, poll_until};

/// Only catches a hang: a listener waits 2 s before it even reconnects.
const RECOVER_WAIT: Duration = Duration::from_secs(60);

fn unique_app(tag: &str) -> String {
    format!("rtdb-test-{tag}-{}", uuid::Uuid::now_v7().simple())
}

async fn two_bare_cluster() -> Cluster {
    Cluster::two_bare(
        ReplicaOpts {
            label: "rec-a".into(),
            ..ReplicaOpts::default()
        },
        ReplicaOpts {
            label: "rec-b".into(),
            ..ReplicaOpts::default()
        },
    )
    .await
}

async fn standalone_observer(app: &str) -> crate::common::cluster::Replica {
    standalone_replica(
        &named_pool(app),
        ReplicaOpts {
            label: format!("rec-c-{app}"),
            ..ReplicaOpts::default()
        },
    )
    .await
}

/// Terminates every LISTEN session of the replica tagged `app` in the control
/// database, the way an operator's `pg_terminate_backend` would. A listener
/// that was idle long enough to probe its connection shows the probe
/// (`SELECT 1`) as its last statement instead of its `LISTEN`.
async fn terminate_listener_sessions(pool: &PgPool, app: &str) -> u64 {
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND application_name = $1 \
           AND backend_type = 'client backend' AND (query LIKE 'LISTEN%' OR query = 'SELECT 1') \
           AND pid <> pg_backend_pid()",
    )
    .bind(app)
    .execute(pool)
    .await
    .expect("terminate listener sessions")
    .rows_affected()
}

/// Reads `rtdb_listener_reconnects_total{listener="<name>"}` off the
/// replica's scrape.
async fn listener_reconnects(addr: std::net::SocketAddr, listener: &str) -> anyhow::Result<u64> {
    let body = crate::common::admin_get(addr, "/metrics")
        .await
        .text()
        .await?;
    let series = format!("rtdb_listener_reconnects_total{{listener=\"{listener}\"}}");
    let line = body
        .lines()
        .find(|line| line.starts_with(&series))
        .unwrap_or_default();
    Ok(line
        .rsplit(' ')
        .next()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or_default())
}

async fn write_set_reconnects(addr: std::net::SocketAddr) -> anyhow::Result<u64> {
    let body = crate::common::admin_get(addr, "/metrics")
        .await
        .text()
        .await?;
    let line = body
        .lines()
        .find(|line| line.starts_with("rtdb_notify_write_set_reconnects_total"))
        .unwrap_or_default();
    Ok(line
        .rsplit(' ')
        .next()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or_default())
}

/// ARC-205: a lost LISTEN connection must run the reconnect sweep (re-run
/// every live subscription) and count it. sqlx 0.9's `PgListener::recv`
/// reconnects on its own without reporting the loss, so the listener has to
/// observe the gap itself.
#[tokio::test]
async fn write_set_listener_sweeps_subscriptions_after_a_connection_loss() -> anyhow::Result<()> {
    let app = unique_app("ws-reconnect");
    let _cluster = two_bare_cluster().await;
    let observer = standalone_observer(&app).await;
    let _background = crate::common::background_guard(&observer.state);
    assert!(
        rtdb_server::notify::wait_listener_ready(
            &observer.instance_id,
            rtdb_server::notify::WRITE_SET_CHANNEL,
            RECOVER_WAIT,
        )
        .await,
        "observer's write-set listener did not come up"
    );

    let killed = terminate_listener_sessions(&observer.state.pool, &app).await;
    assert!(killed >= 1, "found no listener session for {app}");

    let deadline = tokio::time::Instant::now() + RECOVER_WAIT;
    loop {
        let reconnects = write_set_reconnects(observer.addr).await?;
        if reconnects >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "write-set listener lost its connection but never ran the reconnect sweep"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Reads `listeners.<name>` off the replica's unauthenticated `/healthz`.
async fn healthz_listener(
    addr: std::net::SocketAddr,
    listener: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let body: serde_json::Value = reqwest::get(format!("http://{addr}/healthz"))
        .await?
        .json()
        .await?;
    Ok(body["listeners"].get(listener).cloned())
}

/// ENH-058: a killed LISTEN backend must show up as a counted reconnect on the
/// scrape, and `/healthz` must report the listener connected again once the
/// loop has recovered.
#[tokio::test]
async fn listener_health_reports_reconnect_and_recovery() -> anyhow::Result<()> {
    let app = unique_app("health");
    let _cluster = two_bare_cluster().await;
    let observer = standalone_observer(&app).await;
    let _background = crate::common::background_guard(&observer.state);
    assert!(
        rtdb_server::notify::wait_listener_ready(
            &observer.instance_id,
            rtdb_server::notify::SCHEMA_CHANNEL,
            RECOVER_WAIT,
        )
        .await,
        "observer's schema listener did not come up"
    );
    let before = healthz_listener(observer.addr, "schema")
        .await?
        .expect("multi-instance /healthz lists the schema listener");
    assert_eq!(before["connected"], true, "{before}");
    assert_eq!(before["reconnects"], 0, "{before}");
    let body = crate::common::admin_get(observer.addr, "/metrics")
        .await
        .text()
        .await?;
    assert!(
        body.contains("rtdb_listener_connected{listener=\"schema\"} 1"),
        "{body}"
    );

    let killed = terminate_listener_sessions(&observer.state.pool, &app).await;
    assert!(killed >= 1, "found no listener session for {app}");

    let deadline = tokio::time::Instant::now() + RECOVER_WAIT;
    loop {
        if listener_reconnects(observer.addr, "schema").await? >= 1
            && healthz_listener(observer.addr, "schema")
                .await?
                .is_some_and(|l| l["connected"] == true && l["reconnects"].as_u64() >= Some(1))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "schema listener never reported a reconnect and a restored connection"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The deprecated alias keeps rendering for existing dashboards.
    let body = crate::common::admin_get(observer.addr, "/metrics")
        .await
        .text()
        .await?;
    assert!(
        body.contains("rtdb_notify_write_set_reconnects_total"),
        "{body}"
    );
    Ok(())
}

/// ARC-201: a lost LISTEN connection must be visible to the config listener,
/// because only then does its post-reconnect reload replay the notifications
/// lost to the gap.
#[tokio::test]
async fn config_listener_notices_a_connection_loss() -> anyhow::Result<()> {
    let app = unique_app("cfg-reconnect");
    let cluster = two_bare_cluster().await;
    let writer = cluster.replica(ReplicaId::A);
    let observer = standalone_observer(&app).await;
    let _background = crate::common::background_guard(&observer.state);
    let _row = config_row_guard().await;

    // Proves the observer's config listener is LISTENing, so the termination
    // below cannot race its first subscribe.
    patch_config(writer.addr, json!({ "perTokenRpm": 2222 })).await;
    poll_until(
        || observer.state.runtime.hot.load().per_token_rpm,
        |rpm| *rpm == 2222,
        "observer did not converge before the connection loss",
    )
    .await;

    let killed = terminate_listener_sessions(&observer.state.pool, &app).await;
    assert!(killed >= 1, "found no listener session for {app}");

    assert!(
        rtdb_server::notify::wait_listener_ready(
            &observer.instance_id,
            rtdb_server::notify::CONFIG_CONNECTION_LOST,
            RECOVER_WAIT,
        )
        .await,
        "config listener lost its connection without noticing"
    );
    Ok(())
}

/// A failed reload must be retried, not dropped: Postgres never redelivers a
/// consumed notification, so the replica would keep stale config until an
/// unrelated later patch. The failure injected here is an undecodable row,
/// which is also the failure that recurs on its own (a peer on a newer
/// version wrote a field this replica cannot read).
#[tokio::test]
async fn config_listener_retries_a_failed_reload() -> anyhow::Result<()> {
    let app = unique_app("cfg-reload-retry");
    let cluster = two_bare_cluster().await;
    let writer = cluster.replica(ReplicaId::A);
    let observer = standalone_observer(&app).await;
    let _background = crate::common::background_guard(&observer.state);
    let _row = config_row_guard().await;
    let pool = observer.state.pool.clone();

    async fn set_hot_row(pool: &PgPool, hot: &str) {
        sqlx::query("UPDATE rtdb_config SET hot = $1::jsonb WHERE id = 1")
            .bind(hot)
            .execute(pool)
            .await
            .expect("write the hot-config row");
    }
    async fn notify_config_channel(pool: &PgPool) {
        // The listener reloads on a notification from another instance.
        sqlx::query("SELECT pg_notify('rtdb_config', 'listener-recovery-test')")
            .execute(pool)
            .await
            .expect("notify the config channel");
    }

    // Proves the observer's config listener is LISTENing.
    patch_config(writer.addr, json!({ "perTokenRpm": 2222 })).await;
    poll_until(
        || observer.state.runtime.hot.load().per_token_rpm,
        |rpm| *rpm == 2222,
        "observer did not converge before the injection",
    )
    .await;

    set_hot_row(&pool, r#"{"perTokenRpm":"undecodable"}"#).await;
    notify_config_channel(&pool).await;
    let failed = rtdb_server::notify::wait_listener_ready(
        &observer.instance_id,
        rtdb_server::notify::CONFIG_RELOAD_FAILED,
        RECOVER_WAIT,
    )
    .await;
    // Repair the row with no further notification: only a retry can pick it up.
    set_hot_row(&pool, r#"{"perTokenRpm":3333}"#).await;
    assert!(
        failed,
        "no reload failed while the hot-config row was undecodable"
    );

    poll_until(
        || observer.state.runtime.hot.load().per_token_rpm,
        |rpm| *rpm == 3333,
        "observer never converged after a failed reload",
    )
    .await;
    Ok(())
}

const LISTENERS: [(&str, &str); 6] = [
    ("write_set", rtdb_server::notify::WRITE_SET_CHANNEL),
    ("config", rtdb_server::notify::CONFIG_CHANNEL),
    ("schema", rtdb_server::notify::SCHEMA_CHANNEL),
    ("op_feed", rtdb_server::notify::OP_FEED_CHANNEL),
    ("presence", rtdb_server::notify::PRESENCE_CHANNEL),
    ("forward", rtdb_server::forward::WRITE_FORWARD_CHANNEL),
];

/// Every cross-replica listener runs on the shared driver, so each must notice
/// a lost LISTEN connection and report it. sqlx 0.9's `recv` would reconnect
/// silently, which is the defect this pins for the schema, op-feed, presence
/// and forward loops that used it.
#[tokio::test]
async fn every_listener_reports_a_connection_loss() -> anyhow::Result<()> {
    let app = unique_app("all-reconnect");
    let _cluster = two_bare_cluster().await;
    let observer = standalone_replica(
        &named_pool(&app),
        ReplicaOpts {
            label: "rec-all".into(),
            presence_enabled: true,
            ..ReplicaOpts::default()
        },
    )
    .await;
    let _background = crate::common::background_guard(&observer.state);
    for (name, channel) in LISTENERS {
        assert!(
            rtdb_server::notify::wait_listener_ready(&observer.instance_id, channel, RECOVER_WAIT)
                .await,
            "observer's {name} listener did not come up"
        );
    }

    let killed = terminate_listener_sessions(&observer.state.pool, &app).await;
    assert!(killed >= 1, "found no listener session for {app}");

    for (name, _) in LISTENERS {
        let deadline = tokio::time::Instant::now() + RECOVER_WAIT;
        loop {
            if listener_reconnects(observer.addr, name).await? >= 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{name} listener lost its connection but never reported a reconnect"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    Ok(())
}

/// A schema push published while a replica's schema listener is disconnected is
/// lost (LISTEN/NOTIFY has no replay). The reconnect must drop the cached
/// schema so the replica converges instead of serving the old shape until the
/// cache TTL.
#[tokio::test]
async fn schema_cache_converges_after_a_missed_invalidation() -> anyhow::Result<()> {
    let app = unique_app("schema-gap");
    let cluster = two_bare_cluster().await;
    let writer = cluster.replica(ReplicaId::A);
    let observer = standalone_observer(&app).await;
    let _background = crate::common::background_guard(&observer.state);
    let db = cluster.db.as_str().to_string();

    let schema = |tables: serde_json::Value| -> rtdb_server::schema::SchemaDef {
        serde_json::from_value(json!({ "tables": tables })).expect("valid schema")
    };
    let items = json!({
        "fields": { "title": { "type": "string" } },
        "indexes": [{ "name": "by_title", "fields": ["title"] }]
    });
    writer
        .state
        .realtime
        .committers
        .push_schema(&db, schema(json!({ "items": items })))
        .await?;

    assert!(
        rtdb_server::notify::wait_listener_ready(
            &observer.instance_id,
            rtdb_server::notify::SCHEMA_CHANNEL,
            RECOVER_WAIT,
        )
        .await,
        "observer's schema listener did not come up"
    );
    let warmed = observer
        .state
        .schemas
        .get(&observer.state.pool, &db)
        .await?;
    assert!(!warmed.tables.contains_key("extra"));

    let killed = terminate_listener_sessions(&observer.state.pool, &app).await;
    assert!(killed >= 1, "found no listener session for {app}");

    // Published while the observer's schema listener is down.
    writer
        .state
        .realtime
        .committers
        .push_schema(
            &db,
            schema(json!({
                "items": items,
                "extra": {
                    "fields": { "name": { "type": "string" } },
                    "indexes": [{ "name": "by_name", "fields": ["name"] }]
                }
            })),
        )
        .await?;

    let deadline = tokio::time::Instant::now() + RECOVER_WAIT;
    loop {
        let current = observer
            .state
            .schemas
            .get(&observer.state.pool, &db)
            .await?;
        if current.tables.contains_key("extra") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "observer kept serving the stale schema after its listener reconnected"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Subscribes `query_id` on `items` through replica B and swallows the initial
/// empty result, so the next `QueryUpdate` is a real change.
async fn subscribe_peer_to_items(
    cluster: &Cluster,
    query_id: &str,
) -> anyhow::Result<tokio::sync::mpsc::Receiver<rtdb_server::ws::OutboundFrame>> {
    let b = cluster.replica(ReplicaId::B);
    assert!(
        rtdb_server::notify::wait_listener_ready(
            &b.instance_id,
            rtdb_server::notify::WRITE_SET_CHANNEL,
            RECOVER_WAIT,
        )
        .await,
        "replica B's write-set listener did not come up"
    );
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let query: rtdb_server::query::Query = serde_json::from_value(json!({ "table": "items" }))?;
    b.state
        .realtime
        .committers
        .subscribe(
            cluster.db.as_str(),
            rtdb_server::subs::next_conn_id(),
            query_id.to_string(),
            query,
            tx,
            rtdb_server::auth::PrincipalCtx::bypass(),
        )
        .await?;
    let initial =
        crate::multi_instance_stage4_test::await_query_update(&mut rx, query_id, RECOVER_WAIT)
            .await
            .expect("initial query update");
    assert_eq!(
        initial.as_array().map(Vec::len),
        Some(0),
        "table starts empty"
    );
    Ok(rx)
}

/// Inserts a row behind the committer's back, so no write set describes it and
/// only a converging re-run of B's subscription can surface it.
async fn insert_row_without_write_set(pool: &PgPool, db: &str) -> anyhow::Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"db_{db}\".\"t_items\" (id, doc, created_at, version, f_title) \
         VALUES ('qa102', '{{\"title\":\"qa102\"}}'::jsonb, 1, 1, 'qa102')"
    )))
    .execute(pool)
    .await?;
    Ok(())
}

async fn notify_write_set_channel(pool: &PgPool, payload: &str) -> anyhow::Result<()> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(rtdb_server::notify::WRITE_SET_CHANNEL)
        .bind(payload)
        .execute(pool)
        .await?;
    Ok(())
}

async fn assert_peer_converges(
    rx: &mut tokio::sync::mpsc::Receiver<rtdb_server::ws::OutboundFrame>,
    query_id: &str,
) {
    let pushed = crate::multi_instance_stage4_test::await_query_update(rx, query_id, RECOVER_WAIT)
        .await
        .expect("replica B's subscription re-ran after the lossy invalidation");
    assert_eq!(
        pushed.as_array().map(Vec::len),
        Some(1),
        "B sees the new row"
    );
}

/// QA-102: a spooled write set that is gone by the time the receiver loads it
/// names no database, so the receiver must converge every live subscription
/// instead of dropping the invalidation.
#[tokio::test]
async fn write_set_notification_with_a_lost_spool_row_refans_every_subscription()
-> anyhow::Result<()> {
    let cluster = Cluster::two(crate::multi_instance_stage4_test::items_schema(false)).await;
    let mut rx = subscribe_peer_to_items(&cluster, "q-lost-spool").await?;
    let pool = cluster.replica(ReplicaId::A).state.pool.clone();

    insert_row_without_write_set(&pool, cluster.db.as_str()).await?;
    notify_write_set_channel(&pool, &uuid::Uuid::now_v7().to_string()).await?;

    assert_peer_converges(&mut rx, "q-lost-spool").await;
    Ok(())
}

/// QA-102: the publisher's fallback when it cannot spool an oversized write
/// set is a compact `all: true` payload, which re-runs that database's
/// subscriptions on the receiver.
#[tokio::test]
async fn db_only_write_set_invalidation_refans_the_database() -> anyhow::Result<()> {
    let cluster = Cluster::two(crate::multi_instance_stage4_test::items_schema(false)).await;
    let mut rx = subscribe_peer_to_items(&cluster, "q-db-only").await?;
    let pool = cluster.replica(ReplicaId::A).state.pool.clone();

    insert_row_without_write_set(&pool, cluster.db.as_str()).await?;
    let payload = json!({
        "instanceId": "some-other-replica",
        "db": cluster.db.as_str(),
        "writeSet": { "tables": [], "docs": [], "ops": [] },
        "all": true,
    });
    notify_write_set_channel(&pool, &payload.to_string()).await?;

    assert_peer_converges(&mut rx, "q-db-only").await;
    Ok(())
}

/// A TCP relay to Postgres that can make the LISTEN connections open right now
/// go silent: both sockets stay open and nothing is carried any more (a dead
/// peer, a dropped NAT entry). Connections made later work.
struct SilencingRelay {
    port: u16,
    listeners: std::sync::Arc<std::sync::Mutex<Vec<std::sync::Arc<std::sync::atomic::AtomicBool>>>>,
}

impl SilencingRelay {
    async fn start(host: String, port: u16) -> anyhow::Result<Self> {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let relay = Self {
            port: socket.local_addr()?.port(),
            listeners: Arc::default(),
        };
        let listeners: Arc<Mutex<Vec<Arc<AtomicBool>>>> = relay.listeners.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = socket.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect((host.as_str(), port)).await else {
                    continue;
                };
                let silent = Arc::new(AtomicBool::new(false));
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                for (mut from, mut to, from_client) in [
                    (client_read, server_write, true),
                    (server_read, client_write, false),
                ] {
                    let silent = silent.clone();
                    let listeners = listeners.clone();
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 65_536];
                        while let Ok(n @ 1..) = from.read(&mut buf).await {
                            if from_client && buf[..n].windows(8).any(|w| w == b"LISTEN \"") {
                                listeners
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push(silent.clone());
                            }
                            if silent.load(Ordering::SeqCst) {
                                continue;
                            }
                            if to.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                        if silent.load(Ordering::SeqCst) {
                            std::future::pending::<()>().await;
                        }
                    });
                }
            }
        });
        Ok(relay)
    }

    fn silence_listeners(&self) -> usize {
        let listeners = self.listeners.lock().unwrap_or_else(|e| e.into_inner());
        for silent in listeners.iter() {
            silent.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        listeners.len()
    }
}

/// A LISTEN connection that goes silent without a close must be noticed and
/// replaced: without a liveness probe the replica serves stale live queries
/// and reports its listeners connected for ever.
#[tokio::test]
async fn silent_listener_connection_is_replaced() -> anyhow::Result<()> {
    let _cluster = two_bare_cluster().await;
    let upstream: sqlx::postgres::PgConnectOptions =
        crate::common::test_config().database_url.parse()?;
    let relay = SilencingRelay::start(upstream.get_host().to_string(), upstream.get_port()).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(16)
        .acquire_timeout(crate::common::TEST_POOL_ACQUIRE_TIMEOUT)
        .connect_lazy_with(
            upstream
                .host("127.0.0.1")
                .port(relay.port)
                .ssl_mode(sqlx::postgres::PgSslMode::Disable),
        );
    let observer = standalone_replica(
        &pool,
        ReplicaOpts {
            label: unique_app("silent"),
            ..ReplicaOpts::default()
        },
    )
    .await;
    let _background = crate::common::background_guard(&observer.state);
    for channel in [
        rtdb_server::notify::SCHEMA_CHANNEL,
        rtdb_server::notify::WRITE_SET_CHANNEL,
    ] {
        assert!(
            rtdb_server::notify::wait_listener_ready(
                &observer.instance_id,
                channel,
                Duration::from_secs(60)
            )
            .await,
            "observer's {channel} listener did not come up"
        );
    }
    assert!(
        relay.silence_listeners() >= 2,
        "relay saw no LISTEN session"
    );

    let recovered = crate::common::wait_until(Duration::from_secs(120), || async {
        for listener in ["schema", "write_set"] {
            let ok = healthz_listener(observer.addr, listener)
                .await
                .ok()
                .flatten()
                .is_some_and(|l| l["connected"] == true && l["reconnects"].as_u64() >= Some(1));
            if !ok {
                return false;
            }
        }
        true
    })
    .await;
    assert!(recovered, "a silent LISTEN connection was never replaced");
    Ok(())
}
