//! Round-8 adversarial fixes, storage and account-merge slice: RT-614..RT-619
//! and IMP-151.

use crate::common::{
    TestDb, admin_post, connect_and_bootstrap, fresh_db, spawn_app, test_config, test_hot,
    test_shared_pool, test_state, wrap_test_db,
};
use rtdb_server::AppState;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl::{pg_schema, push_schema};
use rtdb_server::error::ErrorCode;
use rtdb_server::schema::SchemaDef;
use rtdb_server::storage;
use rtdb_server::txn::{Step, Transaction};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MIB: usize = 1024 * 1024;

/// An app whose pool holds only `connections` connections.
async fn small_pool_app(connections: u32) -> anyhow::Result<(Arc<AppState>, SocketAddr)> {
    let config = test_config();
    drop(connect_and_bootstrap(&config.database_url).await?);
    let pool = test_shared_pool(&config.database_url, connections).await?;
    let state = AppState::new(pool, config, test_hot());
    let addr = spawn_app(state.clone()).await;
    Ok((state, addr))
}

async fn mint_token(addr: SocketAddr, db: &str) -> String {
    let resp = admin_post(addr, "/admin/mint-token", json!({"db": db, "name": "r8"})).await;
    resp.json::<Value>().await.expect("body")["token"]
        .as_str()
        .expect("token")
        .to_string()
}

/// Sends the head of an upload and `sent` of its `declared` bytes, then stops.
async fn partial_upload(
    addr: SocketAddr,
    db: &str,
    token: &str,
    declared: usize,
    sent: &[u8],
) -> anyhow::Result<TcpStream> {
    let mut socket = TcpStream::connect(addr).await?;
    let head = format!(
        "POST /api/storage/{db} HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: Bearer {token}\r\nContent-Length: {declared}\r\n\
         Connection: close\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await?;
    socket.write_all(sent).await?;
    socket.flush().await?;
    Ok(socket)
}

async fn upload(addr: SocketAddr, db: &str, token: &str, body: Vec<u8>) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .bearer_auth(token)
        .body(body)
        .send()
        .await
        .expect("upload")
}

async fn count(pool: &sqlx::PgPool, db: &str, relation: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM \"{}\".{relation}",
        pg_schema(db)
    )))
    .fetch_one(pool)
    .await?)
}

async fn insert_project(
    addr: SocketAddr,
    db: &str,
    token: &str,
) -> anyhow::Result<reqwest::StatusCode> {
    Ok(reqwest::Client::new()
        .post(format!("http://{addr}/api/mutate"))
        .bearer_auth(token)
        .json(
            &json!({"db": db, "txn": {"steps": [{"op": "insert", "table": "projects", "doc": {
                "name": "p", "description": "d", "status": "active", "tags": [], "updatedAt": 1.0
            }}]}}),
        )
        .send()
        .await?
        .status())
}

#[tokio::test]
async fn rt614_stalled_uploads_leave_writes_and_the_pool_free() -> anyhow::Result<()> {
    let setup = test_state().await;
    let db = fresh_db(&setup).await;
    let other = fresh_db(&setup).await;
    let (state, addr) = small_pool_app(3).await?;
    let token = mint_token(addr, db.as_str()).await;
    let other_token = mint_token(addr, other.as_str()).await;

    // Three stalled before the first chunk, three after it.
    let past_first_chunk = vec![7u8; MIB + 4096];
    let mut stalled = Vec::new();
    for i in 0..6 {
        let sent: &[u8] = if i % 2 == 0 { b"x" } else { &past_first_chunk };
        stalled.push(partial_upload(addr, db.as_str(), &token, 3 * MIB, sent).await?);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    for (name, token) in [(db.as_str(), &token), (other.as_str(), &other_token)] {
        let status =
            tokio::time::timeout(Duration::from_secs(2), insert_project(addr, name, token))
                .await
                .map_err(|_| anyhow::anyhow!("write to {name} blocked behind stalled uploads"))??;
        assert_eq!(status, 200);
    }
    assert_eq!(count(&state.pool, db.as_str(), "storage").await?, 0);

    // Abandoned uploads leave no chunks behind.
    drop(stalled);
    let mut left = i64::MAX;
    for _ in 0..100 {
        left = count(&state.pool, db.as_str(), "storage_chunks").await?;
        if left == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(left, 0, "abandoned chunks must be removed");
    Ok(())
}

#[tokio::test]
async fn rt614_quiesce_does_not_wait_for_a_stalled_upload() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let mut socket =
        partial_upload(addr, db.as_str(), &token, MIB + 10, &vec![1u8; MIB + 5]).await?;
    tokio::time::sleep(Duration::from_millis(800)).await;

    let generation = tokio::time::timeout(
        Duration::from_secs(3),
        state.realtime.committers.quiesce(db.as_str()),
    )
    .await
    .map_err(|_| anyhow::anyhow!("quiesce waited for a stalled upload"))??;

    socket.write_all(&[1u8; 5]).await?;
    let mut response = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        socket.read_to_string(&mut response),
    )
    .await??;
    assert!(response.contains("READ_ONLY"), "{response}");
    assert_eq!(count(&state.pool, db.as_str(), "storage").await?, 0);
    state
        .realtime
        .committers
        .unquiesce(db.as_str(), generation)
        .await?;
    Ok(())
}

#[tokio::test]
async fn rt614_quota_is_rechecked_when_the_upload_finishes() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let base = rtdb_server::quota::UsageCache::measure(&state.pool, db.as_str()).await?;
    state
        .runtime
        .hot
        .store(Arc::new(rtdb_server::config::HotConfig {
            max_storage_bytes_per_db: base + 1500,
            ..test_hot()
        }));

    let mut slow = partial_upload(addr, db.as_str(), &token, 1000, &[1u8; 500]).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let fast = tokio::time::timeout(
        Duration::from_secs(3),
        upload(addr, db.as_str(), &token, vec![2u8; 1000]),
    )
    .await
    .map_err(|_| anyhow::anyhow!("an upload waited behind a stalled one"))?;
    assert_eq!(fast.status(), 200);

    slow.write_all(&[1u8; 500]).await?;
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(10), slow.read_to_string(&mut response)).await??;
    assert!(response.contains("QUOTA_EXCEEDED"), "{response}");
    assert_eq!(count(&state.pool, db.as_str(), "storage").await?, 1);
    Ok(())
}

#[tokio::test]
async fn rt614_chunks_left_by_a_crashed_upload_are_swept() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let schema = pg_schema(db.as_str());
    storage::ensure_table(&state.pool, db.as_str()).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".storage_chunks (blob_id, seq, bytes, staged_at) \
         VALUES ('dead', 0, '\\x00', 1), ('live', 0, '\\x00', $1)"
    )))
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    storage::ensure_table(&state.pool, db.as_str()).await?;

    let ids: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT blob_id FROM \"{schema}\".storage_chunks"
    )))
    .fetch_all(&state.pool)
    .await?;
    assert_eq!(ids, ["live"]);
    Ok(())
}

// The chunks of a dead upload count against the storage cap until they are
// swept, so the age limit is minutes; an upload is judged by its newest chunk.
#[tokio::test]
async fn abandoned_chunks_are_swept_by_the_newest_chunk_of_their_upload() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let schema = pg_schema(db.as_str());
    storage::ensure_table(&state.pool, db.as_str()).await?;
    let now = db::now_ms();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".storage_chunks (blob_id, seq, bytes, staged_at) \
         VALUES ('dead', 0, '\\x00', $1), ('dead', 1, '\\x00', $1), \
                ('dead', 2, '\\x00', $1), ('dead', 3, '\\x00', $1), \
                ('slow', 0, '\\x00', $1), ('slow', 1, '\\x00', $2)"
    )))
    .bind(now - 20 * 60 * 1000)
    .bind(now)
    .execute(&state.pool)
    .await?;

    let body = vec![7_u8; 3 * MIB];
    storage::put_stream(
        &state.pool,
        db.as_str(),
        None,
        None,
        (4 * MIB) as u64,
        (5 * MIB) as u64,
        |_| async { Ok::<_, rtdb_server::error::RtDbError>(()) },
        futures::stream::iter([Ok::<_, std::io::Error>(bytes::Bytes::from(body))]),
    )
    .await?;

    let left: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT blob_id, count(*) FROM \"{schema}\".storage_chunks \
         WHERE blob_id IN ('dead', 'slow') GROUP BY blob_id"
    )))
    .fetch_all(&state.pool)
    .await?;
    assert_eq!(left, [("slow".to_string(), 2)]);
    Ok(())
}

#[tokio::test]
async fn rt615_unread_downloads_hold_no_database_connection() -> anyhow::Result<()> {
    let setup = test_state().await;
    let db = fresh_db(&setup).await;
    let (state, addr) = small_pool_app(3).await?;
    let token = mint_token(addr, db.as_str()).await;
    let resp = upload(addr, db.as_str(), &token, vec![9u8; 24 * MIB]).await;
    let id = resp.json::<Value>().await?["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut unread = Vec::new();
    for _ in 0..3 {
        let mut socket = TcpStream::connect(addr).await?;
        socket
            .write_all(format!("GET /storage/{id} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
            .await?;
        unread.push(socket);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;

    for _ in 0..5 {
        tokio::time::timeout(
            Duration::from_secs(2),
            sqlx::query("SELECT 1").execute(&state.pool),
        )
        .await
        .map_err(|_| anyhow::anyhow!("unread downloads exhausted the pool"))??;
    }
    Ok(())
}

#[tokio::test]
async fn rt615_a_blob_deleted_mid_download_aborts_the_response() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let size = 24 * MIB;
    let resp = upload(addr, db.as_str(), &token, vec![3u8; size]).await;
    let id = resp.json::<Value>().await?["id"]
        .as_str()
        .expect("id")
        .to_string();

    let download = reqwest::get(format!("http://{addr}/storage/{id}")).await?;
    assert_eq!(download.status(), 200);
    assert!(storage::delete(&state.pool, db.as_str(), &id).await?);
    // The unread body is far larger than the socket buffers, so the delete
    // lands mid-download and the response must fail, never end cleanly short.
    assert!(download.bytes().await.is_err());
    Ok(())
}

#[tokio::test]
async fn rt615_a_chunk_is_read_only_when_the_stream_is_polled() -> anyhow::Result<()> {
    use futures_util::StreamExt;

    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let resp = upload(addr, db.as_str(), &token, vec![5u8; 4 * MIB]).await;
    let id = resp.json::<Value>().await?["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut stream = std::pin::pin!(storage::stream_chunks(
        state.pool.clone(),
        db.as_str().to_string(),
        id.clone(),
        0..4 * MIB as u64,
    ));
    assert_eq!(stream.next().await.expect("first chunk")?.len(), MIB);
    assert!(storage::delete(&state.pool, db.as_str(), &id).await?);
    // A chunk read ahead of the poll would still be delivered after the delete.
    assert!(stream.next().await.expect("an abort").is_err());
    assert!(stream.next().await.is_none());
    Ok(())
}

/// Only catches a hang.
const CEILING: Duration = Duration::from_secs(60);
const STALL_BOUND: Duration = Duration::from_secs(3);
const DOWNLOAD: usize = 24 * MIB;

/// A server whose download write-stall bound is [`STALL_BOUND`], with one blob.
/// Sending on the channel starts a graceful shutdown; the task ends only once
/// every connection has closed.
struct StallApp {
    addr: SocketAddr,
    id: String,
    shutdown: tokio::sync::oneshot::Sender<()>,
    served: tokio::task::JoinHandle<std::io::Result<()>>,
    _db: TestDb,
}

async fn stall_app() -> anyhow::Result<StallApp> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (shutdown, closing) = tokio::sync::oneshot::channel::<()>();
    let router = rtdb_server::build_router_with_timeouts(
        state.clone(),
        rtdb_server::serve::BODY_IDLE_TIMEOUT,
        STALL_BOUND,
    );
    let served = tokio::spawn(rtdb_server::serve::serve(
        listener,
        router,
        rtdb_server::serve::HEADER_READ_TIMEOUT,
        async move {
            let _ = closing.await;
        },
    ));
    let token = mint_token(addr, db.as_str()).await;
    let resp = upload(addr, db.as_str(), &token, vec![9u8; DOWNLOAD]).await;
    let id = resp.json::<Value>().await?["id"]
        .as_str()
        .expect("id")
        .to_string();
    Ok(StallApp {
        addr,
        id,
        shutdown,
        served,
        _db: db,
    })
}

/// HTTP/1.0, so a whole download is the raw bytes up to the close, unframed.
async fn start_download(addr: SocketAddr, id: &str, extra: &str) -> anyhow::Result<TcpStream> {
    let mut socket = TcpStream::connect(addr).await?;
    let head = format!("GET /storage/{id} HTTP/1.0\r\nHost: localhost\r\n{extra}\r\n");
    socket.write_all(head.as_bytes()).await?;
    Ok(socket)
}

async fn stopped_download_is_closed(range: &str) -> anyhow::Result<()> {
    let app = stall_app().await?;
    let mut socket = start_download(app.addr, &app.id, range).await?;
    // Wait for the response to start, without consuming any of it.
    tokio::time::timeout(CEILING, socket.peek(&mut [0u8; 1])).await??;
    app.shutdown.send(()).expect("server is running");
    tokio::time::timeout(CEILING, app.served)
        .await
        .map_err(|_| anyhow::anyhow!("the server still holds the stopped download"))???;
    let mut received = Vec::new();
    // A reset is as good as a clean close here.
    let _ = tokio::time::timeout(CEILING, socket.read_to_end(&mut received)).await?;
    assert!(received.len() < DOWNLOAD - MIB, "got {}", received.len());
    Ok(())
}

#[tokio::test]
async fn a_stopped_download_is_closed() -> anyhow::Result<()> {
    stopped_download_is_closed("").await
}

#[tokio::test]
async fn a_stopped_range_download_is_closed() -> anyhow::Result<()> {
    stopped_download_is_closed("Range: bytes=1-\r\n").await
}

#[tokio::test]
async fn a_slow_download_that_keeps_reading_completes() -> anyhow::Result<()> {
    let app = stall_app().await?;
    let mut socket = start_download(app.addr, &app.id, "").await?;
    let mut received = Vec::with_capacity(DOWNLOAD + 1024);
    let mut buf = vec![0u8; 64 * 1024];
    let mut next_pause = 256 * 1024;
    loop {
        let n = tokio::time::timeout(CEILING, socket.read(&mut buf)).await??;
        if n == 0 {
            break;
        }
        received.extend_from_slice(&buf[..n]);
        // About 2.5 MiB/s, so the whole download outlasts the bound.
        if received.len() >= next_pause {
            next_pause += 256 * 1024;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let body = received
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("response head")
        + 4;
    assert_eq!(received.len() - body, DOWNLOAD);
    assert!(received[body..].iter().all(|&b| b == 9));
    Ok(())
}

#[tokio::test]
async fn rt619_upload_works_without_the_dedup_index() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let schema = pg_schema(db.as_str());
    for name in [
        format!("{schema}_storage_sha_owner_idx"),
        "storage_sha_owner_lookup_idx".to_string(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP INDEX IF EXISTS \"{schema}\".\"{name}\""
        )))
        .execute(&state.pool)
        .await?;
    }
    for _ in 0..2 {
        storage::put(&state.pool, db.as_str(), "dup", 1, None, None, b"d").await?;
    }
    let resp = upload(addr, db.as_str(), &token, b"fresh bytes".to_vec()).await;
    assert_eq!(resp.status(), 200);
    Ok(())
}

#[tokio::test]
async fn imp151_layout_probe_does_not_read_the_blob() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let id = storage::put(&state.pool, db.as_str(), "s", 3, None, None, b"abc").await?;
    // With the column retyped, any probe that selects the bytes themselves
    // fails to decode them.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"{}\".storage ALTER COLUMN bytes TYPE text",
        pg_schema(db.as_str())
    )))
    .execute(&state.pool)
    .await?;
    let probe = storage::probe_layout(&state.pool, db.as_str(), &id).await?;
    assert_eq!(probe.expect("row").0, storage::BlobLayout::Inline);
    Ok(())
}

fn notes_schema() -> SchemaDef {
    serde_json::from_value(json!({"tables": {"notes": {
        "fields": {"title": {"type": "string"}, "owner": {"type": "string"}},
        "indexes": [{"name": "by_owner", "fields": ["owner"]}],
        "ownerField": "owner",
        "softDelete": true
    }}}))
    .expect("schema")
}

async fn notes_db(state: &Arc<AppState>) -> anyhow::Result<TestDb> {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&state.pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&state.pool, &db, notes_schema()).await?;
    Ok(db)
}

async fn user_pair(pool: &sqlx::PgPool) -> anyhow::Result<(String, String)> {
    let anon = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let real = format!("real_{}", uuid::Uuid::now_v7().simple());
    for (id, login, email, anonymous) in [
        (&anon, "anonymous", None, true),
        (&real, "github", Some(format!("{real}@example.com")), false),
    ] {
        sqlx::query(
            "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(id)
        .bind(login)
        .bind(email)
        .bind(anonymous)
        .bind(db::now_ms())
        .execute(pool)
        .await?;
    }
    Ok((anon, real))
}

async fn insert_note(state: &Arc<AppState>, db: &str, owner: &str) -> anyhow::Result<String> {
    let doc = json!({"title": "n", "owner": owner});
    let results = state
        .realtime
        .committers
        .mutate(
            db,
            None,
            Transaction {
                steps: vec![Step::Insert {
                    table: "notes".into(),
                    doc: doc.as_object().expect("object").clone(),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await?;
    let value = serde_json::to_value(&results)?;
    let id = value
        .pointer("/results/0/id")
        .or_else(|| value.pointer("/0/id"))
        .and_then(Value::as_str);
    Ok(id
        .ok_or_else(|| anyhow::anyhow!("no id in {value}"))?
        .to_string())
}

async fn put_blob(pool: &sqlx::PgPool, db: &str, owner: &str, sha: &str) -> anyhow::Result<String> {
    Ok(storage::put(pool, db, sha, 4, None, Some(owner), b"blob").await?)
}

async fn blob_owner(pool: &sqlx::PgPool, db: &str, id: &str) -> anyhow::Result<Option<String>> {
    Ok(storage::get_meta(pool, db, id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("blob {id} is gone"))?
        .owner_id)
}

#[tokio::test]
async fn rt616_merge_keeps_both_copies_of_a_shared_file() -> anyhow::Result<()> {
    let setup = test_state().await;
    let db = notes_db(&setup).await?;
    let (anon, real) = user_pair(&setup.pool).await?;
    let mine = put_blob(&setup.pool, db.as_str(), &real, "same").await?;
    let guests = put_blob(&setup.pool, db.as_str(), &anon, "same").await?;
    // A database created by an earlier release still carries the unique index.
    let schema = pg_schema(db.as_str());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE UNIQUE INDEX IF NOT EXISTS \"{schema}_storage_sha_owner_idx\" \
         ON \"{schema}\".storage (sha256, coalesce(owner_id::text, ''))"
    )))
    .execute(&setup.pool)
    .await?;

    // A new state stands for the upgraded process.
    let state = test_state().await;
    let report = rtdb_server::merge::merge_users(&state, &anon, &real).await?;
    assert!(report.anon_deleted);
    for id in [&mine, &guests] {
        assert_eq!(
            blob_owner(&state.pool, db.as_str(), id).await?.as_deref(),
            Some(real.as_str())
        );
    }
    Ok(())
}

#[tokio::test]
async fn rt617_merge_publishes_nothing_for_soft_deleted_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = notes_db(&state).await?;
    let (anon, real) = user_pair(&state.pool).await?;
    let id = insert_note(&state, db.as_str(), &anon).await?;
    state
        .realtime
        .committers
        .mutate(
            db.as_str(),
            None,
            Transaction {
                steps: vec![Step::Delete {
                    table: "notes".into(),
                    id: id.clone(),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await?;
    let before = count(&state.pool, db.as_str(), "changes").await?;

    rtdb_server::merge::merge_users(&state, &anon, &real).await?;

    assert_eq!(count(&state.pool, db.as_str(), "changes").await?, before);
    let owner: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT doc->>'owner' FROM \"{}\".\"t_notes\" WHERE id = $1",
        pg_schema(db.as_str())
    )))
    .bind(&id)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(owner, real, "the deleted row is still restamped");
    Ok(())
}

#[tokio::test]
async fn rt618_merge_leaves_a_quiesced_database_alone() -> anyhow::Result<()> {
    let state = test_state().await;
    let docs = notes_db(&state).await?;
    let blobs = notes_db(&state).await?;
    let (anon, real) = user_pair(&state.pool).await?;
    insert_note(&state, docs.as_str(), &anon).await?;
    let blob = put_blob(&state.pool, blobs.as_str(), &anon, "q").await?;
    let docs_gen = state.realtime.committers.quiesce(docs.as_str()).await?;
    let blobs_gen = state.realtime.committers.quiesce(blobs.as_str()).await?;
    let before = count(&state.pool, docs.as_str(), "changes").await?;

    let err = tokio::time::timeout(
        Duration::from_secs(30),
        rtdb_server::merge::merge_users(&state, &anon, &real),
    )
    .await?
    .expect_err("merge must be refused");
    assert_eq!(err.code, ErrorCode::ReadOnly);
    assert_eq!(count(&state.pool, docs.as_str(), "changes").await?, before);
    assert_eq!(
        blob_owner(&state.pool, blobs.as_str(), &blob)
            .await?
            .as_deref(),
        Some(anon.as_str())
    );
    let users: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(users, 1, "the anonymous user stays for a retry");

    let committers = &state.realtime.committers;
    committers.unquiesce(docs.as_str(), docs_gen).await?;
    committers.unquiesce(blobs.as_str(), blobs_gen).await?;
    let report = rtdb_server::merge::merge_users(&state, &anon, &real).await?;
    assert!(report.anon_deleted);
    assert_eq!(report.storage_repointed, 1);
    Ok(())
}

#[tokio::test]
async fn rt614_an_upload_does_not_land_in_a_recreated_database() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, db.as_str()).await;
    let mut slow = partial_upload(addr, db.as_str(), &token, 1000, &[1u8; 500]).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    tokio::time::timeout(
        Duration::from_secs(20),
        db::drop_database(&state.pool, db.as_str()),
    )
    .await??;
    db::create_database(&state.pool, db.as_str()).await?;

    slow.write_all(&[1u8; 500]).await?;
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(10), slow.read_to_string(&mut response)).await??;
    assert!(response.contains("READ_ONLY"), "{response}");
    assert_eq!(count(&state.pool, db.as_str(), "storage").await?, 0);
    Ok(())
}

/// The quiesce key held from outside, with the quiesced flag left unset: the
/// window a writer can only answer with a lock timeout.
async fn hold_quiesce_key(db_name: &str) -> anyhow::Result<sqlx::PgConnection> {
    let pool = connect_and_bootstrap(&test_config().database_url).await?;
    Ok(db::acquire_quiesce_lock(&pool, db_name).await?)
}

#[tokio::test]
async fn rt618_a_busy_database_is_not_counted_as_a_unique_conflict() -> anyhow::Result<()> {
    let state = test_state().await;
    let docs = notes_db(&state).await?;
    let (anon, real) = user_pair(&state.pool).await?;
    insert_note(&state, docs.as_str(), &anon).await?;
    let lease = hold_quiesce_key(docs.as_str()).await?;

    let outcome = tokio::time::timeout(
        Duration::from_secs(30),
        rtdb_server::merge::merge_users(&state, &anon, &real),
    )
    .await?;
    assert!(outcome.is_err(), "{outcome:?}");
    let users: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(users, 1, "the anonymous user stays for a retry");

    db::release_quiesce_lock(lease, docs.as_str()).await?;
    let report = rtdb_server::merge::merge_users(&state, &anon, &real).await?;
    assert_eq!(
        report
            .dbs
            .get(docs.as_str())
            .and_then(|r| r.tables.get("notes")),
        Some(&1)
    );
    Ok(())
}

#[tokio::test]
async fn rt614_an_upload_cancelled_during_cleanup_still_cleans_up() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let (fail, failed) = tokio::sync::oneshot::channel::<()>();
    let body = futures::StreamExt::chain(
        futures::stream::iter([Ok::<_, String>(bytes::Bytes::from(vec![5u8; MIB + 1]))]),
        futures::stream::once(async move {
            let _ = failed.await;
            Err("disconnected".to_string())
        }),
    );
    let pool = connect_and_bootstrap(&test_config().database_url).await?;
    let name = db.as_str().to_string();
    let upload = tokio::spawn(async move {
        storage::put_stream(
            &pool,
            &name,
            None,
            None,
            u64::MAX,
            0,
            |_| async { Ok(()) },
            body,
        )
        .await
    });
    for _ in 0..100 {
        if count(&state.pool, db.as_str(), "storage_chunks").await? == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let lease = hold_quiesce_key(db.as_str()).await?;
    let _ = fail.send(());
    tokio::time::sleep(Duration::from_millis(500)).await;
    upload.abort();
    let _ = upload.await;
    db::release_quiesce_lock(lease, db.as_str()).await?;

    let mut left = i64::MAX;
    for _ in 0..100 {
        left = count(&state.pool, db.as_str(), "storage_chunks").await?;
        if left == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(left, 0);
    Ok(())
}
