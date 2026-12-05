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

const RECOVER_WAIT: Duration = Duration::from_secs(10);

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
            label: "rec-c".into(),
            ..ReplicaOpts::default()
        },
    )
    .await
}

/// Terminates every LISTEN session of the replica tagged `app` in the control
/// database, the way an operator's `pg_terminate_backend` would.
async fn terminate_listener_sessions(pool: &PgPool, app: &str) -> u64 {
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND application_name = $1 \
           AND backend_type = 'client backend' AND query LIKE 'LISTEN%' \
           AND pid <> pg_backend_pid()",
    )
    .bind(app)
    .execute(pool)
    .await
    .expect("terminate listener sessions")
    .rows_affected()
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
