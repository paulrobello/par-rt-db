//! ENH-029: Multi-instance test harness cluster module.
//! Implements Cluster, Replica, and ReplicaId.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::error::{ErrorCode, RtDbError};
use rtdb_server::protocol::{ClientMessage, ServerMessage};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::{Step, Transaction, TxnOutcome, WriteSet};
use sqlx::PgPool;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const RETRY_DEADLINE: Duration = Duration::from_secs(30);
/// Deadline of the setup waits: it only catches a hang.
const HANG_DEADLINE: Duration = Duration::from_secs(60);
const SERVER_STOP_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaId {
    A,
    B,
}

#[derive(Debug, Clone)]
pub struct ReplicaOpts {
    pub label: String,
    pub per_token_rpm: u32,
    pub per_db_rpm: u32,
    pub exact_limits: bool,
    pub forward_timeout_ms: u64,
    pub forward_concurrency: usize,
    pub presence_enabled: bool,
    pub presence_broadcast_interval_ms: u64,
}

impl Default for ReplicaOpts {
    fn default() -> Self {
        Self {
            label: "replica".to_string(),
            per_token_rpm: 0,
            per_db_rpm: 0,
            exact_limits: true, // defaults to true matching stage4 replica() helper
            forward_timeout_ms: 2_000,
            forward_concurrency: 64,
            presence_enabled: false,
            presence_broadcast_interval_ms: 50,
        }
    }
}

pub struct Replica {
    pub state: Arc<AppState>,
    pub instance_id: String,
    pub app: axum::Router,
    pub addr: SocketAddr,
    pub shutdown: Option<oneshot::Sender<()>>,
    /// Axum serve task joined by `Cluster::kill` for guaranteed HTTP teardown.
    task: Option<tokio::task::JoinHandle<()>>,
}
impl Drop for Replica {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
        self.state.background.cancel();
    }
}

pub struct Cluster {
    pub a: Option<Replica>,
    pub b: Option<Replica>,
    pub db: crate::common::TestDb,
    /// Bearer token for mutate_http/ws client connections, minted lazily on first call.
    auth: tokio::sync::OnceCell<String>,
}

impl Cluster {
    pub async fn two(schema: SchemaDef) -> Cluster {
        let a_opts = ReplicaOpts {
            label: "cluster-a".to_string(),
            ..ReplicaOpts::default()
        };
        let b_opts = ReplicaOpts {
            label: "cluster-b".to_string(),
            ..ReplicaOpts::default()
        };

        Self::two_with(schema, a_opts, b_opts).await
    }

    pub async fn two_with(
        schema: SchemaDef,
        mut a_opts: ReplicaOpts,
        mut b_opts: ReplicaOpts,
    ) -> Cluster {
        let cluster_id = uuid::Uuid::now_v7().simple().to_string();
        a_opts.label = format!("{}-{cluster_id}", a_opts.label);
        b_opts.label = format!("{}-{cluster_id}", b_opts.label);
        let cluster = Self::two_bare(a_opts, b_opts).await;

        // A's push takes the lease (A becomes owner).
        push_schema(cluster.replica(ReplicaId::A), &cluster.db, schema).await;

        #[cfg(feature = "test-support")]
        assert!(
            rtdb_server::scheduler::wait_scheduler_ready(&cluster.db, HANG_DEADLINE).await,
            "owner scheduler did not become ready for {}",
            cluster.db
        );

        // Wait until ownership is settled.
        cluster.wait_owner_settled().await;
        cluster
    }

    pub async fn two_bare(a_opts: ReplicaOpts, b_opts: ReplicaOpts) -> Cluster {
        let pool = shared_pool().await;
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        rtdb_server::db::create_database(&pool, &name)
            .await
            .expect("create cluster database");
        let db = crate::common::wrap_test_db(name.clone());

        let a = spawn_replica(&pool, &name, a_opts).await;
        let b = spawn_replica(&pool, &name, b_opts).await;

        // Wait for the actual cross-replica subscription invalidation listeners
        // instead of relying on a timing sleep. A scheduled write can publish
        // its one-shot NOTIFY immediately after the test subscribes; if B's
        // LISTEN has not completed yet, the notification is intentionally lost.
        #[cfg(feature = "test-support")]
        for replica in [&a, &b] {
            assert!(
                rtdb_server::notify::wait_listener_ready(
                    &replica.instance_id,
                    rtdb_server::notify::WRITE_SET_CHANNEL,
                    HANG_DEADLINE,
                )
                .await,
                "write-set listener did not become ready for {}",
                replica.instance_id
            );
        }
        #[cfg(not(feature = "test-support"))]
        tokio::time::sleep(Duration::from_millis(500)).await;

        Cluster {
            a: Some(a),
            b: Some(b),
            db,
            auth: tokio::sync::OnceCell::new(),
        }
    }

    pub fn replica(&self, id: ReplicaId) -> &Replica {
        match id {
            ReplicaId::A => self.a.as_ref(),
            ReplicaId::B => self.b.as_ref(),
        }
        .unwrap_or_else(|| panic!("replica {id:?} has been killed"))
    }

    pub async fn owner(&self) -> ReplicaId {
        let found = crate::common::wait_until(HANG_DEADLINE, || async {
            self.is_owner_of(ReplicaId::A).await || self.is_owner_of(ReplicaId::B).await
        })
        .await;

        assert!(
            found,
            "cluster: no owner holds the lease for {} in time",
            self.db.0
        );

        if self.is_owner_of(ReplicaId::A).await {
            ReplicaId::A
        } else {
            ReplicaId::B
        }
    }

    pub async fn ws(&self, id: ReplicaId) -> WsClient {
        let token = self.token().await;
        let addr = self.replica(id).addr;
        WsClient::connect(addr, &self.db, token).await
    }

    pub async fn mutate_http(&self, id: ReplicaId, txn: Transaction) -> TxnOutcome {
        let token = self.token().await;
        let addr = self.replica(id).addr;

        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/api/mutate"))
            .header("Authorization", format!("Bearer {token}"))
            .json(&serde_json::json!({
                "db": self.db.0.as_str(),
                "txn": txn
            }))
            .send()
            .await
            .expect("send HTTP mutate request");

        let status = resp.status();
        let body: serde_json::Value = resp.json().await.expect("parse HTTP mutate response");
        assert_eq!(
            status,
            reqwest::StatusCode::OK,
            "mutate_http failed: {body:?}"
        );

        let results = body["results"].as_array().cloned().unwrap_or_default();

        TxnOutcome {
            results,
            write_set: WriteSet::default(), // HTTP does not return write_set
        }
    }

    pub async fn kill(&mut self, id: ReplicaId) {
        let mut replica = match id {
            ReplicaId::A => self.a.take(),
            ReplicaId::B => self.b.take(),
        }
        .unwrap_or_else(|| panic!("replica {id:?} already killed"));

        // 1. Release the ownership lease + per-db committer task (the generalized
        //    `committers.drop_db` pattern).
        replica.state.realtime.committers.drop_db(&self.db).await;

        // 2. Trigger graceful HTTP shutdown.
        if let Some(tx) = replica.shutdown.take() {
            let _ = tx.send(());
        }
        // 3. Await graceful HTTP shutdown; fallback to hard abort on timeout.
        if let Some(task) = replica.task.take() {
            let mut task = task;
            if tokio::time::timeout(SERVER_STOP_TIMEOUT, &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }

        // 4. Cancel background listeners and sweepers.
        replica.state.background.shutdown(HANG_DEADLINE).await;

        // 5. Drop state Arc (releases the remaining database connection clones).
        drop(replica);
    }

    /// Stop every replica before the next cluster test starts. Healthy
    /// replicas otherwise keep their per-db committer, scheduler and poller
    /// tasks alive after `Replica::Drop`, leaking pool connections into later
    /// tests and making scheduled jobs depend on test order.
    pub async fn shutdown(&mut self) {
        if self.a.is_some() {
            self.kill(ReplicaId::A).await;
        }
        if self.b.is_some() {
            self.kill(ReplicaId::B).await;
        }
    }

    pub async fn wait_takeover(&self, id: ReplicaId) {
        let ok = crate::common::wait_until(Duration::from_secs(30), || async {
            self.is_owner_of(id).await
        })
        .await;

        assert!(
            ok,
            "cluster: replica {id:?} did not take over ownership of {} within 30s",
            self.db.0
        );
    }

    #[cfg(feature = "test-support")]
    pub async fn drop_replies(&self, id: ReplicaId, on: bool) {
        let replica = self.replica(id);
        if let Some(forwarder) = replica.state.realtime.committers.forwarder() {
            forwarder.set_drop_replies(on);
        }
    }

    #[cfg(feature = "test-support")]
    pub async fn delay_listener(&self, id: ReplicaId, delay: Duration) {
        let replica = self.replica(id);
        if let Some(forwarder) = replica.state.realtime.committers.forwarder() {
            forwarder.set_delay_listener(Some(delay));
        }
    }

    async fn wait_owner_settled(&self) {
        let ok = crate::common::wait_until(Duration::from_secs(10), || async {
            self.is_owner_of(ReplicaId::A).await || self.is_owner_of(ReplicaId::B).await
        })
        .await;
        assert!(ok, "cluster: lease owner did not settle within 10s");
    }

    async fn is_owner_of(&self, id: ReplicaId) -> bool {
        let replica = match id {
            ReplicaId::A => &self.a,
            ReplicaId::B => &self.b,
        };
        if let Some(r) = replica {
            r.state.realtime.committers.is_owner(&self.db).await
        } else {
            false
        }
    }

    async fn token(&self) -> &str {
        self.auth
            .get_or_init(|| async {
                let addr = if let Some(r) = &self.a {
                    r.addr
                } else if let Some(r) = &self.b {
                    r.addr
                } else {
                    panic!("both replicas are killed, cannot mint token");
                };

                let resp = crate::common::admin_post(
                    addr,
                    "/admin/mint-token",
                    serde_json::json!({
                        "db": self.db.0.as_str(),
                        "name": "cluster-test-token"
                    }),
                )
                .await;

                assert_eq!(
                    resp.status(),
                    reqwest::StatusCode::OK,
                    "failed to mint token for cluster"
                );

                let body: serde_json::Value = resp.json().await.expect("parse token response");
                body["token"].as_str().expect("token string").to_string()
            })
            .await
    }
}

pub struct WsClient {
    pub sink: futures_util::stream::SplitSink<
        WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
        Message,
    >,
    pub stream:
        futures_util::stream::SplitStream<WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>>,
}

impl WsClient {
    pub async fn connect(addr: SocketAddr, db: &str, token: &str) -> Self {
        let (ws, _) = connect_async(format!("ws://{addr}/sync"))
            .await
            .expect("connect /sync websocket");
        let (mut sink, mut stream) = ws.split();

        let auth_msg = ClientMessage::Auth {
            token: Some(token.to_string()),
            db: db.to_string(),
            protocol_version: None,
        };
        let payload = serde_json::to_string(&auth_msg).expect("serialize Auth message");
        sink.send(Message::Text(payload.into()))
            .await
            .expect("send Auth payload");

        loop {
            match stream.next().await {
                Some(Ok(Message::Text(text))) => {
                    let msg: ServerMessage =
                        serde_json::from_str(&text).expect("parse ServerMessage");
                    match msg {
                        ServerMessage::AuthOk { .. } => break,
                        other => panic!("expected AuthOk, got {other:?}"),
                    }
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => panic!("websocket error during auth: {e}"),
                None => panic!("websocket closed before AuthOk"),
            }
        }

        Self { sink, stream }
    }

    pub async fn send(&mut self, msg: &ClientMessage) {
        let payload = serde_json::to_string(msg).expect("serialize ClientMessage");
        self.sink
            .send(Message::Text(payload.into()))
            .await
            .expect("send WS message");
    }

    pub async fn recv(&mut self) -> Option<ServerMessage> {
        while let Some(msg) = self.stream.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    return Some(serde_json::from_str(&text).expect("parse ServerMessage"));
                }
                Ok(_) => continue,
                Err(e) => panic!("websocket read error: {e}"),
            }
        }
        None
    }

    pub async fn recv_timeout(&mut self, timeout: Duration) -> Option<ServerMessage> {
        tokio::time::timeout(timeout, self.recv())
            .await
            .ok()
            .flatten()
    }
}

async fn spawn_replica(pool: &PgPool, _db: &str, opts: ReplicaOpts) -> Replica {
    let state = replica_state(pool, &opts).await;
    let instance_id = state
        .config
        .multi_instance
        .instance_id
        .clone()
        .expect("instance_id must be populated");
    let app = rtdb_server::build_router(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("read local addr");

    let (tx, rx) = oneshot::channel();
    let serve = rtdb_server::serve::serve(
        listener,
        app.clone(),
        rtdb_server::serve::HEADER_READ_TIMEOUT,
        async move {
            let _ = rx.await;
        },
    );

    let task = tokio::spawn(async move {
        let _ = serve.await;
    });

    Replica {
        state,
        instance_id,
        app,
        addr,
        shutdown: Some(tx),
        task: Some(task),
    }
}

/// The hot-config row (`rtdb_config`, id=1) is GLOBAL fixture state on the
/// shared Postgres: `replica_state` wipes it before every multi-instance
/// spawn, and `config_convergence_test` patches it and polls replicas'
/// in-memory `ArcSwap`s while the row must stay intact. This guard serializes
/// every test process that touches it (see `common::rtdb_config_guard`):
/// `replica_state` holds it across the DELETE and the replica's boot, and the
/// convergence tests hold it across their whole patch→converge span. Not
/// re-entrant, so never boot a replica while holding it.
pub async fn config_row_guard() -> sqlx::PgConnection {
    crate::common::rtdb_config_guard()
        .await
        .expect("take the rtdb_config advisory lock")
}

pub async fn replica_state(pool: &PgPool, opts: &ReplicaOpts) -> Arc<AppState> {
    let mut cfg = crate::common::test_config();
    cfg.multi_instance.enabled = true;
    cfg.multi_instance.instance_id = Some(crate::common::unique_instance_id(&opts.label));
    cfg.limits.exact = opts.exact_limits;
    let mut hot = crate::common::test_hot();
    hot.per_token_rpm = opts.per_token_rpm;
    hot.per_db_rpm = opts.per_db_rpm;
    cfg.multi_instance.forward_timeout_ms = opts.forward_timeout_ms;
    cfg.multi_instance.forward_concurrency = opts.forward_concurrency;
    cfg.presence_enabled = opts.presence_enabled;
    cfg.presence_broadcast_interval_ms = opts.presence_broadcast_interval_ms;
    // ARC-201 follow-up: the hot-config row (rtdb_config, id=1) is GLOBAL in
    // the shared dev Postgres, and since the config listener lands, every
    // multi-instance replica RELOADS it at listener connect. A patch persisted
    // by an earlier test (config_convergence_test's 101/202 ceilings, for
    // example) would otherwise override this replica's env seed and corrupt
    // exact-limit expectations (the shared rate-budget test denies at 4). The
    // row is this test harness's own fixture state on the dev db — wipe it so
    // every cluster starts config-clean regardless of test order, serialized
    // against every other test process by config_row_guard (see that doc).
    let _row_guard = config_row_guard().await;
    sqlx::query("DELETE FROM rtdb_config")
        .execute(pool)
        .await
        .expect("wipe shared rtdb_config row");
    AppState::new(pool.clone(), cfg, hot)
}

// --- Moved Helpers from multi_instance_stage4_test.rs ---

pub async fn replica(
    pool: &PgPool,
    instance_id: &str,
    per_token_rpm: u32,
    per_db_rpm: u32,
) -> Arc<AppState> {
    let opts = ReplicaOpts {
        label: instance_id.to_string(),
        per_token_rpm,
        per_db_rpm,
        ..Default::default()
    };
    replica_state(pool, &opts).await
}

/// A pool whose sessions carry `app` as their `application_name`, so a test
/// can find exactly one replica's sessions in `pg_stat_activity`.
pub fn named_pool(app: &str) -> PgPool {
    let options = crate::common::test_config()
        .database_url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .expect("parse test database url")
        .application_name(app);
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(16)
        .idle_timeout(Duration::from_secs(1))
        .acquire_timeout(crate::common::TEST_POOL_ACQUIRE_TIMEOUT)
        .connect_lazy_with(options)
}

/// A TCP relay between a replica and Postgres that can hold new connections
/// open without relaying anything, so a connect through it never completes.
/// That starves exactly the connections opened while it holds — a replica's
/// next ownership-lease connect — and leaves Postgres alone, which every other
/// test shares. Connections opened before it holds stay relayed.
pub struct ConnectGate {
    /// The address a replica's pool connects to instead of Postgres.
    pub addr: SocketAddr,
    holding: Arc<AtomicBool>,
    held: Arc<AtomicUsize>,
    parked: Arc<tokio::sync::Mutex<Vec<tokio::net::TcpStream>>>,
    accept: tokio::task::JoinHandle<()>,
}

impl ConnectGate {
    /// Connections held open so far.
    pub fn held(&self) -> usize {
        self.held.load(Ordering::SeqCst)
    }

    /// From now on, hold every new connection open.
    pub fn hold_new_connections(&self) {
        self.holding.store(true, Ordering::SeqCst);
    }

    /// Relay again, and close the connections that were held.
    pub async fn release(&self) {
        self.holding.store(false, Ordering::SeqCst);
        self.parked.lock().await.clear();
    }
}

impl Drop for ConnectGate {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

pub async fn connect_gate() -> ConnectGate {
    let pg = crate::common::test_config()
        .database_url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .expect("parse test database url");
    let pg_host = pg.get_host().to_string();
    let pg_port = pg.get_port();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the connect gate");
    let addr = listener.local_addr().expect("read the gate's address");
    let holding = Arc::new(AtomicBool::new(false));
    let held = Arc::new(AtomicUsize::new(0));
    let parked: Arc<tokio::sync::Mutex<Vec<tokio::net::TcpStream>>> = Arc::default();
    let accept = tokio::spawn({
        let holding = Arc::clone(&holding);
        let held = Arc::clone(&held);
        let parked = Arc::clone(&parked);
        async move {
            while let Ok((client, _)) = listener.accept().await {
                if holding.load(Ordering::SeqCst) {
                    held.fetch_add(1, Ordering::SeqCst);
                    parked.lock().await.push(client);
                    continue;
                }
                tokio::spawn(relay(client, pg_host.clone(), pg_port));
            }
        }
    });
    ConnectGate {
        addr,
        holding,
        held,
        parked,
        accept,
    }
}

async fn relay(mut client: tokio::net::TcpStream, pg_host: String, pg_port: u16) {
    // A relay that cannot reach Postgres closes its client, which then fails
    // its connect as it would have without the gate.
    let Ok(mut server) = tokio::net::TcpStream::connect((pg_host.as_str(), pg_port)).await else {
        return;
    };
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

/// A replica pool like `named_pool`, but connecting through `gate`. Its
/// connections never idle out, so the pool keeps serving out of what it opened
/// before the gate held.
pub fn gated_pool(gate: &ConnectGate) -> PgPool {
    let options = crate::common::test_config()
        .database_url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .expect("parse test database url")
        .host("127.0.0.1")
        .port(gate.addr.port());
    sqlx::postgres::PgPoolOptions::new()
        .min_connections(8)
        .max_connections(16)
        .acquire_timeout(crate::common::TEST_POOL_ACQUIRE_TIMEOUT)
        .connect_lazy_with(options)
}

/// A replica on its own pool, for tests that single one out: terminate its
/// LISTEN sessions, or starve its pool. The caller keeps it alive.
pub async fn standalone_replica(pool: &PgPool, opts: ReplicaOpts) -> Replica {
    spawn_replica(pool, "", opts).await
}

pub async fn shared_pool() -> PgPool {
    let config = crate::common::test_config();
    let pool = crate::common::test_shared_pool(&config.database_url, 30)
        .await
        .expect("connect to shared cluster test postgres");
    // Cluster tests can run as the first integration module in a fresh
    // process. Bootstrap the registry here instead of depending on another
    // test having initialized rtdb_auth first.
    rtdb_server::db::bootstrap(&pool)
        .await
        .expect("bootstrap shared cluster test postgres");
    pool
}

/// Pushes `schema` to `db` through `replica`'s committers, repeating the push
/// only while the server cannot open its ownership lease connection, whose 5 s
/// acquire limit a loaded machine can miss. Repeating hides no race: the server
/// refused before it took the lease or wrote anything. Every other error
/// panics at once.
pub async fn push_schema(replica: &Replica, db: &str, schema: SchemaDef) {
    let deadline = tokio::time::Instant::now() + HANG_DEADLINE;
    loop {
        let pushed = replica
            .state
            .realtime
            .committers
            .push_schema(db, schema.clone())
            .await;
        match pushed {
            Ok(_) => return,
            Err(e)
                if e.code == ErrorCode::Overloaded
                    && e.message == "failed to establish ownership lease connection"
                    && tokio::time::Instant::now() < deadline => {}
            Err(e) => panic!("cluster push_schema failed: {e:?}"),
        }
    }
}

pub fn insert_item(title: &str) -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: "items".to_string(),
            doc: serde_json::json!({ "title": title })
                .as_object()
                .unwrap()
                .clone(),
        }],
    }
}

/// Whether `mutate_until_landed` retries `err`. CONFLICT is the documented
/// multi-instance retry: the write met a replica that is not the lease owner.
/// OVERLOADED joins it (RT-041): the lease-contested backstop now answers
/// 503 with committed-unknown semantics, and retry-with-backoff is the
/// documented client behavior for that code generally. `committer_gone` is
/// the same takeover seen by a caller whose send met a
/// closed channel: the request never entered the queue, so it did not execute.
/// A dropped reply is NOT retried: the task accepted the request and then died
/// (a panic), so whether it executed is unknown. Nothing else is retried.
fn landing_is_retryable(err: &RtDbError) -> bool {
    err.code == ErrorCode::Conflict || err.code == ErrorCode::Overloaded || err.is_committer_gone()
}

/// Runs `attempt` until it lands, retrying while it fails with an error
/// `landing_is_retryable` accepts, for at most `RETRY_DEADLINE`.
async fn land_with_retry<F, Fut>(mut attempt: F) -> anyhow::Result<TxnOutcome>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<TxnOutcome, RtDbError>>,
{
    let deadline = std::time::Instant::now() + RETRY_DEADLINE;
    loop {
        match attempt().await {
            Ok(outcome) => return Ok(outcome),
            Err(err) if landing_is_retryable(&err) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "write kept conflicting, or kept meeting a committer that was shutting down, past the deadline: {err}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

pub async fn mutate_until_landed(
    state: &Arc<AppState>,
    db: &str,
    txn: Transaction,
    principal: PrincipalCtx,
) -> anyhow::Result<TxnOutcome> {
    land_with_retry(|| {
        state
            .realtime
            .committers
            .mutate(db, None, txn.clone(), principal.clone())
    })
    .await
}

#[cfg(test)]
mod landing_retry_tests {
    use super::*;

    #[test]
    fn landing_retries_conflict_and_a_gone_committer() {
        assert!(landing_is_retryable(&RtDbError::conflict(
            "lease held elsewhere"
        )));
        assert!(landing_is_retryable(&RtDbError::committer_gone()));
        // RT-041: the lease-contested backstop now answers OVERLOADED.
        assert!(landing_is_retryable(&RtDbError::new(
            ErrorCode::Overloaded,
            "database 'db1' is owned by another replica (single-writer lease)",
        )));
    }

    #[test]
    fn landing_retries_nothing_else() {
        assert!(!landing_is_retryable(&RtDbError::committer_dropped_reply()));
        assert!(!landing_is_retryable(&RtDbError::internal(
            "internal error"
        )));
        assert!(!landing_is_retryable(&RtDbError::forbidden("no")));
        assert!(!landing_is_retryable(&RtDbError::bad_request("no")));
        assert!(!landing_is_retryable(&RtDbError::not_found("no")));
    }

    fn outcome() -> TxnOutcome {
        TxnOutcome {
            results: Vec::new(),
            write_set: WriteSet::default(),
        }
    }

    #[tokio::test]
    async fn a_write_that_meets_a_shutting_down_committer_still_lands() {
        let mut attempts = 0;
        let landed = land_with_retry(|| {
            attempts += 1;
            let result = match attempts {
                1 | 2 => Err(RtDbError::committer_gone()),
                3 => Err(RtDbError::conflict("lease held elsewhere")),
                _ => Ok(outcome()),
            };
            async move { result }
        })
        .await;
        assert!(landed.is_ok());
        assert_eq!(attempts, 4);
    }

    #[tokio::test]
    async fn an_error_that_is_not_retryable_is_returned_at_once() {
        let mut attempts = 0;
        let err = land_with_retry(|| {
            attempts += 1;
            let result = Err(RtDbError::internal("internal error"));
            async move { result }
        })
        .await
        .expect_err("not retryable");
        assert_eq!(attempts, 1);
        assert!(err.to_string().contains("internal error"));
    }
}
