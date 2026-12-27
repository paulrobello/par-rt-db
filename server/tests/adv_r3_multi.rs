//! Regression tests from adversarial round 3 (build 72b17a36): the multi group.
//! One module of the single server integration-test binary (see main.rs).

use std::net::TcpListener;
use std::process::Stdio;
use std::time::Duration;

use tokio::process::{Child, Command};

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.local_addr().expect("local addr").port()
}

/// Spawns the real server binary in single-instance mode (no
/// `RTDB_MULTI_INSTANCE`) on `port`, with a deployment identity of
/// `public_url`. stdout is discarded and stderr is piped when `capture_stderr`.
fn spawn_server(port: u16, public_url: &str, admin_key: &str, capture_stderr: bool) -> Child {
    let database_url = crate::common::test_config().database_url;
    Command::new(env!("CARGO_BIN_EXE_rtdb-server"))
        .env_clear()
        .env("RTDB_DATABASE_URL", database_url)
        .env("RTDB_ADMIN_KEY", admin_key)
        .env("RTDB_PUBLIC_URL", public_url)
        .env("RTDB_PORT", port.to_string())
        // The sweep would run other tests' jobs on the shared Postgres.
        .env("RTDB_WAKE_SWEEP_INTERVAL_SECS", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(if capture_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .kill_on_drop(true)
        .spawn()
        .expect("spawn rtdb-server")
}

async fn healthz_ok(port: u16) -> bool {
    match reqwest::Client::new()
        .get(format!("http://127.0.0.1:{port}/healthz"))
        .timeout(Duration::from_secs(2))
        .send()
        .await
    {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}

async fn wait_healthy(port: u16, child: &mut Child, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        if healthz_ok(port).await {
            return;
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("{what} exited early with {status}");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} did not answer /healthz within 60s"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// RT-073: two server processes on one deployment without
/// `RTDB_MULTI_INSTANCE` would each run a committer for every database. The
/// second process must fail boot naming the flag while the first keeps
/// serving, and the lock must free up when the first process dies.
#[tokio::test]
async fn second_single_instance_server_fails_boot_naming_the_flag() {
    // A unique public URL scopes the lock to this test: other suites and
    // worktrees share the dev Postgres but never this deployment identity.
    let public_url = format!("http://single-instance-{}", uuid::Uuid::now_v7().simple());
    let admin_key = format!("adv-r3-multi-{}", uuid::Uuid::now_v7().simple());

    let (port_a, port_b, port_c) = (free_port(), free_port(), free_port());
    let mut first = spawn_server(port_a, &public_url, &admin_key, false);
    wait_healthy(port_a, &mut first, "first server").await;

    let second = spawn_server(port_b, &public_url, &admin_key, true);
    let output = tokio::time::timeout(Duration::from_secs(30), second.wait_with_output())
        .await
        .expect("the second server must exit within 30s instead of serving")
        .expect("wait for the second server");
    assert!(
        !output.status.success(),
        "the second server must exit non-zero, got {}",
        output.status
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("RTDB_MULTI_INSTANCE"),
        "stderr must name RTDB_MULTI_INSTANCE, got: {stderr}"
    );
    assert!(
        stderr.contains("already serves"),
        "stderr must say another server process already serves the deployment, got: {stderr}"
    );
    assert!(
        !healthz_ok(port_b).await,
        "the refused server must not be serving"
    );
    assert!(
        healthz_ok(port_a).await,
        "the first server must keep answering /healthz"
    );

    let first_pid = first.id().expect("the first server is still running");
    first
        .kill()
        .await
        .expect("kill the first server by its pid");
    let status = first.wait().await.expect("reap the first server");
    assert!(!status.success(), "pid {first_pid} was killed");

    let mut third = spawn_server(port_c, &public_url, &admin_key, false);
    wait_healthy(port_c, &mut third, "server started after the first died").await;
    third
        .kill()
        .await
        .expect("kill the third server by its pid");
    third.wait().await.expect("reap the third server");
}

/// Counts `tracing` events whose message contains `needle` and whose `db`
/// field equals `db`, on the dispatcher it is installed into.
struct EventCounter {
    needle: &'static str,
    db: String,
    count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Default)]
struct MessageAndDb {
    message: String,
    db: String,
}

impl tracing::field::Visit for MessageAndDb {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "message" => self.message = format!("{value:?}"),
            "db" => self.db = format!("{value:?}"),
            _ => {}
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EventCounter {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = MessageAndDb::default();
        event.record(&mut visitor);
        if visitor.message.contains(self.needle) && visitor.db == self.db {
            self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

async fn scrape_metric(addr: std::net::SocketAddr, series: &str) -> f64 {
    let body = reqwest::Client::new()
        .get(format!("http://{addr}/metrics"))
        .header("Accept", "text/plain")
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("read /metrics body");
    body.lines()
        .find(|l| l.starts_with(series))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("series {series} missing or not a number in: {body}"))
}

/// IMP-022: when the owner dies under forwarded load, every stale forward
/// times out on its own schedule and reaches the takeover path. The
/// "attempting ownership-lease takeover" warning is the failover alert, so it
/// must fire once per retired shadow, not once per stale forward. The test
/// runs on the default current-thread runtime, so a thread-local dispatcher
/// sees every task the cluster spawns.
#[tokio::test]
async fn imp022_failover_logs_one_takeover_warning_for_many_stale_forwards() -> anyhow::Result<()> {
    use crate::common::cluster::{Cluster, ReplicaId, insert_item};
    use rtdb_server::auth::PrincipalCtx;
    use tracing_subscriber::layer::SubscriberExt as _;

    let mut cluster = Cluster::two(crate::multi_instance_stage4_test::items_schema(false)).await;
    let b = cluster.replica(ReplicaId::B).state.clone();
    let b_addr = cluster.replica(ReplicaId::B).addr;
    let db = cluster.db.as_str().to_string();

    // B is a shadow: its first write is forwarded to A and lands.
    crate::common::cluster::mutate_until_landed(
        &b,
        &db,
        insert_item("before-failover"),
        PrincipalCtx::bypass(),
    )
    .await?;
    assert_eq!(
        scrape_metric(b_addr, "rtdb_lease_acquired_total").await,
        0.0
    );

    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(EventCounter {
        needle: "attempting ownership-lease takeover",
        db: db.clone(),
        count: count.clone(),
    });
    let _dispatch = tracing::subscriber::set_default(subscriber);

    cluster.kill(ReplicaId::A).await;

    let writes = (0..5).map(|i| {
        let b = b.clone();
        let db = db.clone();
        async move {
            b.realtime
                .committers
                .mutate(
                    &db,
                    None,
                    insert_item(&format!("stale-forward-{i}")),
                    PrincipalCtx::bypass(),
                )
                .await
        }
    });
    for (i, result) in futures_util::future::join_all(writes)
        .await
        .into_iter()
        .enumerate()
    {
        result.unwrap_or_else(|err| panic!("write {i} must land after the takeover: {err}"));
    }

    assert!(
        scrape_metric(b_addr, "rtdb_forward_timeouts_total").await >= 2.0,
        "the five writes must have gone stale together, or the test proves nothing"
    );
    assert_eq!(
        count.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "one failover must log exactly one takeover warning"
    );
    assert_eq!(
        scrape_metric(b_addr, "rtdb_lease_acquired_total").await,
        1.0
    );
    Ok(())
}
