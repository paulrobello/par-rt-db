//! Adversarial round 8, the change feed and the delete paths (RT-620..RT-628,
//! RT-664).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::common::{TestDb, admin_post, background_guard, spawn_app, test_state, wrap_test_db};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::{Transaction, test_support};
use rtdb_server::{AppState, db};
use serde_json::{Value, json};

struct Harness {
    state: Arc<AppState>,
    addr: SocketAddr,
    db: TestDb,
    token: String,
    schema: SchemaDef,
}

impl Harness {
    async fn new(state: Arc<AppState>, tables: Value) -> anyhow::Result<Harness> {
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        db::create_database(&state.pool, &name).await?;
        let db = wrap_test_db(name);
        let schema: SchemaDef = serde_json::from_value(json!({ "tables": tables }))?;
        state
            .realtime
            .committers
            .push_schema(&db, schema.clone())
            .await?;
        let addr = spawn_app(state.clone()).await;
        let body: Value = admin_post(
            addr,
            "/admin/mint-token",
            json!({"db": db.as_str(), "name": "r8-feed"}),
        )
        .await
        .json()
        .await?;
        let token = body["token"].as_str().expect("token").to_string();
        Ok(Harness {
            state,
            addr,
            db,
            token,
            schema,
        })
    }

    async fn run(&self, steps: Vec<Value>) -> anyhow::Result<Vec<Value>> {
        let txn: Transaction = serde_json::from_value(json!({ "steps": steps }))?;
        Ok(self
            .state
            .realtime
            .committers
            .mutate(self.db.as_str(), None, txn, PrincipalCtx::bypass())
            .await?
            .results)
    }

    async fn insert(&self, table: &str, doc: Value) -> anyhow::Result<String> {
        let out = self
            .run(vec![json!({"op": "insert", "table": table, "doc": doc})])
            .await?;
        Ok(out[0]["id"].as_str().expect("id").to_string())
    }
}

mod rt620 {
    use super::*;

    /// RT-620: a delete keeps the row's owner for the change log, not its body.
    #[tokio::test]
    async fn rt620_a_delete_retains_no_document_body() -> anyhow::Result<()> {
        let marker = "rt620-body-marker";
        let state = test_state().await;
        let _guard = background_guard(&state);
        let owned = json!({"owner": {"type": "string"}, "pad": {"type": "string"}});
        let h = Harness::new(
            state,
            json!({
                "plain": {"fields": owned, "ownerField": "owner"},
                "soft": {"fields": owned, "ownerField": "owner", "softDelete": true},
                "parent": {"fields": owned, "ownerField": "owner"},
                "child": {"fields": {
                    "owner": {"type": "string"}, "pad": {"type": "string"},
                    "parent": {"type": "optional", "inner":
                        {"type": "id", "table": "parent", "onDelete": "cascade"}}
                }, "ownerField": "owner",
                   "indexes": [{"name": "by_parent", "fields": ["parent"]}]}
            }),
        )
        .await?;
        let doc = json!({"owner": "alice", "pad": marker});
        let plain = h.insert("plain", doc.clone()).await?;
        let soft = h.insert("soft", doc.clone()).await?;
        let parent = h.insert("parent", doc.clone()).await?;
        h.insert(
            "child",
            json!({"owner": "alice", "pad": marker, "parent": parent}),
        )
        .await?;

        let txn: Transaction = serde_json::from_value(json!({"steps": [
            {"op": "delete", "table": "plain", "id": plain},
            {"op": "delete", "table": "soft", "id": soft},
            {"op": "delete", "table": "parent", "id": parent},
        ]}))?;
        let outcome = test_support::execute_txn(
            &h.state.pool,
            h.db.as_str(),
            &h.schema,
            &txn,
            &PrincipalCtx::bypass(),
            None,
        )
        .await?;
        assert_eq!(outcome.write_set.ops.len(), 4);
        let held = format!("{:?}", outcome.write_set);
        assert!(!held.contains(marker), "write set holds a body: {held}");
        Ok(())
    }
}

mod rt624 {
    use super::*;
    use crate::common::{test_state_with_ttl_sweep, wait_until};

    pub(super) const WAIT: Duration = Duration::from_secs(20);

    impl Harness {
        async fn exists(&self, table: &str, id: &str) -> anyhow::Result<bool> {
            let sql = format!(
                "SELECT count(*) FROM \"{}\".\"t_{}\" WHERE id = $1",
                rtdb_server::ddl::pg_schema(&self.db.0),
                table.to_lowercase()
            );
            let (n,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .bind(id)
                .fetch_one(&self.state.pool)
                .await?;
            Ok(n == 1)
        }
    }

    /// RT-624: a `restrict` child keeps an expired parent, and everything the
    /// cascade removed before reaching it.
    #[tokio::test]
    async fn rt624_a_restricted_ttl_expiry_deletes_nothing() -> anyhow::Result<()> {
        let state = test_state_with_ttl_sweep(1).await;
        let _guard = background_guard(&state);
        let child = |action: &str| {
            json!({"fields": {"parent": {"type": "optional", "inner":
                       {"type": "id", "table": "parent", "onDelete": action}}},
                   "indexes": [{"name": "by_parent", "fields": ["parent"]}]})
        };
        let h = Harness::new(
            state,
            json!({
                "parent": {"fields": {"at": {"type": "number"}},
                           "indexes": [{"name": "by_at", "fields": ["at"]}],
                           "ttl": {"field": "at"}},
                "aItems": child("cascade"),
                "zLocks": child("restrict")
            }),
        )
        .await?;
        let later = db::now_ms() + 3_600_000;
        let held = h.insert("parent", json!({"at": later})).await?;
        let item = h.insert("aItems", json!({"parent": held})).await?;
        h.insert("zLocks", json!({"parent": held})).await?;
        // Expires after `held`, so its removal shows `held` has been processed.
        let control = h.insert("parent", json!({"at": later})).await?;
        h.run(vec![
            json!({"op": "patch", "table": "parent", "id": held, "fields": {"at": 1}}),
            json!({"op": "patch", "table": "parent", "id": control, "fields": {"at": 2}}),
        ])
        .await?;
        let started = std::time::Instant::now();

        assert!(
            wait_until(WAIT, || async {
                !h.exists("parent", &control).await.unwrap_or(true)
            })
            .await,
            "the sweep never ran"
        );
        // A poll queued on the pool can succeed long after the deadline, so
        // `wait_until` alone does not see a sweep that stalled on it.
        assert!(started.elapsed() < WAIT, "the sweep stalled on the pool");
        assert!(h.exists("parent", &held).await?, "the parent is restricted");
        assert!(
            h.exists("aItems", &item).await?,
            "the cascade before the restrict must roll back"
        );
        Ok(())
    }

    /// RT-624: a failed batch delete must not ask the pool for a connection
    /// while its transaction holds one.
    #[tokio::test]
    async fn rt624_a_failed_ttl_batch_does_not_stall_the_sweep() -> anyhow::Result<()> {
        let state = test_state_with_ttl_sweep(1).await;
        let _guard = background_guard(&state);
        let expiring = || {
            json!({"fields": {"at": {"type": "number"}},
                   "indexes": [{"name": "by_at", "fields": ["at"]}],
                   "ttl": {"field": "at"}})
        };
        let h = Harness::new(state, json!({"aHeld": expiring(), "bControl": expiring()})).await?;
        let later = db::now_ms() + 3_600_000;
        let held = h.insert("aHeld", json!({"at": later})).await?;
        let control = h.insert("bControl", json!({"at": later})).await?;
        let schema = rtdb_server::ddl::pg_schema(&h.db.0);
        for statement in [
            format!(
                "CREATE FUNCTION \"{schema}\".refuse() RETURNS trigger LANGUAGE plpgsql
                 AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$"
            ),
            format!(
                "CREATE TRIGGER refuse BEFORE DELETE ON \"{schema}\".\"t_aheld\"
                 FOR EACH ROW EXECUTE FUNCTION \"{schema}\".refuse()"
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&h.state.pool)
                .await?;
        }
        h.run(vec![
            json!({"op": "patch", "table": "aHeld", "id": held, "fields": {"at": 1}}),
            json!({"op": "patch", "table": "bControl", "id": control, "fields": {"at": 2}}),
        ])
        .await?;
        let started = std::time::Instant::now();

        assert!(
            wait_until(WAIT, || async {
                !h.exists("bControl", &control).await.unwrap_or(true)
            })
            .await,
            "the sweep never ran"
        );
        assert!(started.elapsed() < WAIT, "the sweep stalled on the pool");
        assert!(h.exists("aHeld", &held).await?, "the refused row stays");
        Ok(())
    }
}

mod rt627 {
    use super::rt624::WAIT;
    use super::*;
    use crate::common::test_state_with_ttl_sweep;

    impl Harness {
        pub(super) fn pg(&self) -> String {
            rtdb_server::ddl::pg_schema(&self.db.0)
        }
    }

    /// RT-627: a sweep cut short by a quiesce still publishes the deletes it
    /// committed.
    #[tokio::test]
    async fn rt627_an_interrupted_sweep_publishes_what_it_committed() -> anyhow::Result<()> {
        let state = test_state_with_ttl_sweep(1).await;
        let _guard = background_guard(&state);
        let table = json!({"fields": {"at": {"type": "number"}},
                           "indexes": [{"name": "by_at", "fields": ["at"]}],
                           "ttl": {"field": "at"}});
        let h = Harness::new(state, json!({"aExp": table, "bExp": table})).await?;
        let later = db::now_ms() + 3_600_000;
        let first = h.insert("aExp", json!({"at": later})).await?;
        let second = h.insert("bExp", json!({"at": later})).await?;
        // Deleting from aExp moves the quiesce generation, so the sweep stops
        // before bExp.
        let pg = h.pg();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION \"{pg}\".rt627() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               UPDATE rtdb_auth.databases SET quiesce_generation = quiesce_generation + 1
               WHERE name = '{name}';
               RETURN OLD;
             END $$;
             CREATE TRIGGER rt627 AFTER DELETE ON \"{pg}\".\"t_aexp\"
             FOR EACH ROW EXECUTE FUNCTION \"{pg}\".rt627();",
            name = h.db.0
        )))
        .execute(&h.state.pool)
        .await?;
        let mut feed = h.state.realtime.op_feed.subscribe();
        h.run(vec![
            json!({"op": "patch", "table": "aExp", "id": first, "fields": {"at": 1}}),
            json!({"op": "patch", "table": "bExp", "id": second, "fields": {"at": 1}}),
        ])
        .await?;

        let published = tokio::time::timeout(WAIT, async {
            loop {
                let event = feed.recv().await.expect("op feed");
                if event.db == h.db.0
                    && event.doc_id == first
                    && event.kind == rtdb_server::txn::OpKind::Delete
                {
                    return;
                }
            }
        })
        .await;
        assert!(
            published.is_ok(),
            "the committed delete was never published"
        );
        Ok(())
    }
}

mod rt621 {
    use super::*;
    use rtdb_server::change_log;

    /// RT-621: a write touching more than one jsonb array can hold (256 MB) is
    /// logged and commits.
    #[tokio::test]
    #[ignore = "writes 280 MB of documents; run alone"]
    async fn rt621_a_write_over_256_mb_is_logged() -> anyhow::Result<()> {
        const DOCS: usize = 280;
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(
            state,
            json!({"big": {"fields": {"flag": {"type": "number"},
                                      "pad": {"type": "optional", "inner": {"type": "string"}}}}}),
        )
        .await?;
        h.run(vec![
            json!({"op": "insert", "table": "big", "doc": {"flag": 0}});
            DOCS
        ])
        .await?;
        let pg = h.pg();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"{pg}\".\"t_big\" SET doc = doc || jsonb_build_object('pad', repeat('x', 1000000))"
        )))
        .execute(&h.state.pool)
        .await?;
        let since = change_log::head(&h.state.pool, &h.db.0).await?.seq;

        h.run(vec![json!({"op": "patchByQuery", "table": "big",
            "filter": {"op": "eq", "field": "flag", "value": 0}, "patch": {"flag": 1}})])
            .await?;

        let (rows, first, last, with_doc): (i64, i64, i64, i64) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT count(*), min(seq), max(seq), count(doc->'pad') FROM \"{pg}\".changes
                 WHERE seq > $1"
            )))
            .bind(since)
            .fetch_one(&h.state.pool)
            .await?;
        let docs = DOCS as i64;
        assert_eq!(
            (rows, first, last, with_doc),
            (docs, since + 1, since + docs, docs)
        );
        Ok(())
    }
}

mod rt625 {
    use super::rt624::WAIT;
    use super::*;
    use crate::common::{connect_and_bootstrap_pooled, test_config, test_hot, wait_until};

    /// A state whose pool can hold a lock while the server reads.
    pub(super) async fn pooled_state() -> Arc<AppState> {
        let pool = connect_and_bootstrap_pooled(&test_config().database_url, 8)
            .await
            .expect("connect to test postgres");
        AppState::new(pool, test_config(), test_hot())
    }

    pub(super) fn things() -> Value {
        json!({"things": {"fields": {"pad": {"type": "string"}}}})
    }

    pub(super) async fn get(h: &Harness, query: &str) -> anyhow::Result<(u16, Value)> {
        let resp = reqwest::Client::new()
            .get(format!(
                "http://{}/api/db/{}/changes{query}",
                h.addr,
                h.db.as_str()
            ))
            .bearer_auth(&h.token)
            .send()
            .await?;
        Ok((resp.status().as_u16(), resp.json().await?))
    }

    /// Waits until `count` sessions queue for a lock on this database's `changes`.
    pub(super) async fn lock_waiters(h: &Harness, count: i64) {
        let relation = format!("\"{}\".changes", h.pg());
        let reached = wait_until(WAIT, || async {
            sqlx::query_as::<_, (i64,)>(
                "SELECT count(*) FROM pg_locks WHERE relation = $1::text::regclass AND NOT granted",
            )
            .bind(&relation)
            .fetch_one(&h.state.pool)
            .await
            .is_ok_and(|(n,)| n >= count)
        })
        .await;
        assert!(reached, "nothing queued on {relation}");
    }

    pub(super) fn seqs(body: &Value) -> Vec<i64> {
        body["ops"]
            .as_array()
            .expect("ops")
            .iter()
            .map(|op| op["seq"].as_i64().expect("seq"))
            .collect()
    }

    /// RT-625: a trim landing while a page is being read never drops ops in
    /// silence.
    #[tokio::test]
    async fn rt625_a_trim_during_a_read_never_skips_ops() -> anyhow::Result<()> {
        let state = pooled_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        for _ in 0..6 {
            h.insert("things", json!({"pad": "x"})).await?;
        }
        // Every pooled connection must hold the prepared statements, so the
        // reader waits while executing and not while preparing.
        for _ in 0..32 {
            let (status, _) = get(&h, "?since=1").await?;
            assert_eq!(status, 200);
        }
        let pg = h.pg();

        let mut gate = h.state.pool.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE \"{pg}\".changes IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *gate)
        .await?;
        let trim = async {
            lock_waiters(&h, 1).await;
            // Queued behind the reader's first statement, ahead of its second.
            let mut conn = h.state.pool.acquire().await?;
            let trimming = tokio::spawn(async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "BEGIN; LOCK TABLE \"{pg}\".changes IN ACCESS EXCLUSIVE MODE;
                     DELETE FROM \"{pg}\".changes WHERE seq <= 4; COMMIT;"
                )))
                .execute(&mut *conn)
                .await
            });
            lock_waiters(&h, 2).await;
            gate.commit().await?;
            trimming.await??;
            anyhow::Ok(())
        };
        let (read, trimmed) = tokio::join!(get(&h, "?since=1"), trim);
        trimmed?;
        let (status, body) = read?;
        if status != 410 {
            assert_eq!(seqs(&body).first(), Some(&2), "ops skipped: {body}");
        }
        Ok(())
    }
}

mod rt626 {
    use super::rt624::WAIT;
    use super::rt625::{get, lock_waiters, pooled_state, seqs, things};
    use super::*;
    use crate::common::admin_get;
    use crate::common::cluster::WsClient;
    use rtdb_server::protocol::{ClientMessage, ServerMessage};

    /// Holds `changes` locked with two uncommitted ops appended, so a reader takes
    /// the old head and then reads a page that holds the new ops.
    async fn append_two_under_lock(
        h: &Harness,
    ) -> anyhow::Result<sqlx::Transaction<'static, sqlx::Postgres>> {
        let pg = h.pg();
        let mut gate = h.state.pool.begin().await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE \"{pg}\".changes IN ACCESS EXCLUSIVE MODE;
             INSERT INTO \"{pg}\".changes (seq, table_name, doc_id, kind, ts)
             SELECT h.seq + n, 'things', 'late' || n, 'delete', 0
             FROM \"{pg}\".change_head h, generate_series(1, 2) n;
             UPDATE \"{pg}\".change_head SET seq = seq + 2;"
        )))
        .execute(&mut *gate)
        .await?;
        Ok(gate)
    }

    /// RT-626: `nextSeq` and `head` are never below the last op returned.
    #[tokio::test]
    async fn rt626_next_seq_covers_every_returned_op() -> anyhow::Result<()> {
        let state = pooled_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        h.insert("things", json!({"pad": "x"})).await?;
        get(&h, "?since=0").await?;
        let admin = format!("/admin/db/{}/changes?since=0", h.db.as_str());

        for route in ["data", "admin"] {
            let gate = append_two_under_lock(&h).await?;
            let commit = async {
                lock_waiters(&h, 1).await;
                gate.commit().await
            };
            let read = async {
                if route == "data" {
                    get(&h, "?since=0").await.map(|(_, body)| body)
                } else {
                    Ok(admin_get(h.addr, &admin).await.json::<Value>().await?)
                }
            };
            let (body, committed) = tokio::join!(read, commit);
            committed?;
            let body = body?;
            let last = *seqs(&body).last().expect("ops");
            assert!(body["nextSeq"].as_i64() >= Some(last), "{route}: {body}");
            assert!(body["head"].as_i64() >= Some(last), "{route}: {body}");
        }

        let mut ws = WsClient::connect(h.addr, h.db.as_str(), &h.token).await;
        let gate = append_two_under_lock(&h).await?;
        ws.send(&subscribe(Some(0))).await;
        lock_waiters(&h, 1).await;
        gate.commit().await?;
        match ws.recv_timeout(WAIT).await {
            Some(ServerMessage::FeedEvents { ops, head, .. }) => {
                assert!(head >= ops.last().expect("ops").seq, "ws head {head}");
            }
            other => panic!("expected feedEvents, got {other:?}"),
        }
        Ok(())
    }

    pub(super) fn subscribe(since: Option<i64>) -> ClientMessage {
        ClientMessage::FeedSubscribe {
            feed_id: "f1".to_string(),
            since,
            feed_epoch: None,
            tables: Vec::new(),
        }
    }
}

mod rt623 {
    use super::rt625::{get, seqs, things};
    use super::*;
    use crate::common::admin_get;
    use rtdb_server::change_log;

    /// RT-623: after a trim, omitting `since` starts at the oldest retained row
    /// and hands the consumer the head to resume from.
    #[tokio::test]
    async fn rt623_a_trimmed_log_can_be_resynced() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        for _ in 0..3 {
            h.insert("things", json!({"pad": "x"})).await?;
        }
        change_log::trim_expired(&h.state.pool, &h.db.0, 1).await?;

        // A position stays a position: 0 is still expired.
        let (status, body) = get(&h, "?since=0").await?;
        assert_eq!((status, &body["code"]), (410, &json!("CURSOR_EXPIRED")));
        assert!(
            body["message"].as_str().expect("message").contains("omit"),
            "the error must say how to resync: {body}"
        );

        let (status, start) = get(&h, "").await?;
        assert_eq!(status, 200, "{start}");
        assert_eq!(seqs(&start), [3]);
        let head = start["head"].as_i64().expect("head");
        let admin = format!("/admin/db/{}/changes", h.db.as_str());
        assert_eq!(admin_get(h.addr, &admin).await.status(), 200);

        h.insert("things", json!({"pad": "y"})).await?;
        let (status, next) = get(&h, &format!("?since={head}")).await?;
        assert_eq!(status, 200, "{next}");
        assert_eq!(seqs(&next), [4]);
        Ok(())
    }
}

mod rt622 {
    use super::rt625::things;
    use super::rt626::subscribe;
    use super::*;
    use crate::common::cluster::WsClient;
    use rtdb_server::protocol::{ClientMessage, ServerMessage};
    use std::collections::BTreeSet;

    /// Reads feed frames until `want` ops arrived, acking each frame when `ack`.
    async fn drain(ws: &mut WsClient, want: usize, ack: bool) -> (BTreeSet<i64>, Vec<Value>) {
        let mut seen = BTreeSet::new();
        let mut all = Vec::new();
        while seen.len() < want {
            match ws.recv_timeout(Duration::from_secs(5)).await {
                Some(ServerMessage::FeedEvents { ops, .. }) => {
                    if let (true, Some(last)) = (ack, ops.last()) {
                        ws.send(&ClientMessage::FeedAck {
                            feed_id: "f1".to_string(),
                            seq: last.seq,
                        })
                        .await;
                    }
                    for op in ops {
                        seen.insert(op.seq);
                        all.push(serde_json::to_value(op).expect("op"));
                    }
                }
                None if !ack => break,
                other => panic!(
                    "expected feedEvents after {} ops, got {other:?}",
                    seen.len()
                ),
            }
        }
        (seen, all)
    }

    /// RT-622: a backlog larger than the outbound ceiling arrives in frames, and
    /// the unacked bytes are bounded.
    #[tokio::test]
    async fn rt622_a_large_backlog_arrives_in_bounded_frames() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        let pad = "x".repeat(40_000);
        h.run(vec![
            json!({"op": "insert", "table": "things", "doc": {"pad": pad}});
            500
        ])
        .await?;

        let mut ws = WsClient::connect(h.addr, h.db.as_str(), &h.token).await;
        ws.send(&subscribe(Some(0))).await;
        let (seen, _) = drain(&mut ws, 500, true).await;
        assert_eq!(seen.len(), 500);

        let mut silent = WsClient::connect(h.addr, h.db.as_str(), &h.token).await;
        silent.send(&subscribe(Some(0))).await;
        let (unacked, _) = drain(&mut silent, 500, false).await;
        assert!(
            unacked.len() * 40_000 < 8 * 1024 * 1024,
            "{} ops sent without an ack",
            unacked.len()
        );
        Ok(())
    }

    /// RT-622: a document too large for any frame is announced without its body
    /// and the feed carries on.
    #[tokio::test]
    async fn rt622_an_oversize_document_does_not_wedge_the_feed() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        let big = h.insert("things", json!({"pad": "x"})).await?;
        let small = h.insert("things", json!({"pad": "small"})).await?;
        let pg = h.pg();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"{pg}\".changes SET doc = jsonb_build_object('pad', repeat('x', 17000000))
             WHERE doc_id = $1"
        )))
        .bind(&big)
        .execute(&h.state.pool)
        .await?;

        let mut ws = WsClient::connect(h.addr, h.db.as_str(), &h.token).await;
        ws.send(&subscribe(Some(0))).await;
        let (_, ops) = drain(&mut ws, 2, true).await;
        assert_eq!(ops[0]["docId"], json!(big));
        assert_eq!(
            (&ops[0]["kind"], &ops[0]["doc"]),
            (&json!("insert"), &Value::Null)
        );
        assert_eq!(ops[1]["docId"], json!(small));
        assert_eq!(ops[1]["doc"]["pad"], json!("small"));
        Ok(())
    }
}

mod rt628 {
    use super::rt625::things;
    use super::*;

    /// RT-628: a bad cursor or snapshot line is refused without parser text.
    #[tokio::test]
    async fn rt628_parse_errors_carry_no_parser_text() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;

        let mut messages = Vec::new();
        for cursor in ["e30=", "!!!", "/w=="] {
            let body: Value = reqwest::Client::new()
                .post(format!("http://{}/api/query", h.addr))
                .bearer_auth(&h.token)
                .json(&json!({"db": h.db.as_str(),
                    "query": {"table": "things", "paginate": {"numItems": 1, "cursor": cursor}}}))
                .send()
                .await?
                .json()
                .await?;
            messages.push((body, "invalid cursor"));
        }
        let schema = json!({"kind": "schema", "schema": {"tables": things()}});
        for (snapshot, expected) in [
            ("{".to_string(), "invalid snapshot line 1"),
            (format!("{schema}\n\n{{}}\n"), "invalid snapshot line 3"),
        ] {
            let target = format!("t{}", uuid::Uuid::now_v7().simple());
            db::create_database(&h.state.pool, &target).await?;
            let target = wrap_test_db(target);
            let body: Value = crate::common::admin_post_raw(
                h.addr,
                &format!("/admin/import-db?db={}", target.0),
                snapshot,
            )
            .await
            .json()
            .await?;
            messages.push((body, expected));
        }
        for (body, expected) in messages {
            assert_eq!(body["code"], json!("BAD_REQUEST"), "{body}");
            assert_eq!(body["message"], json!(expected), "{body}");
        }
        Ok(())
    }
}

mod rt664 {
    use super::rt624::WAIT;
    use super::*;

    /// RT-664: a handshake that times out is not a rejected credential.
    #[tokio::test]
    async fn rt664_a_handshake_timeout_is_not_a_credential_failure() -> anyhow::Result<()> {
        use futures_util::StreamExt;
        use tokio_tungstenite::tungstenite::Message;

        let state = test_state().await;
        let _guard = background_guard(&state);
        let addr = spawn_app(state.clone()).await;
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync")).await?;
        let frame = match tokio::time::timeout(WAIT, ws.next()).await? {
            Some(Ok(Message::Text(text))) => serde_json::from_str::<Value>(&text)?,
            other => panic!("expected an error frame, got {other:?}"),
        };
        assert_eq!(frame["type"], json!("authErr"));
        assert_eq!(frame["error"]["code"], json!("BAD_REQUEST"), "{frame}");
        match ws.next().await {
            Some(Ok(Message::Close(Some(close)))) => assert_eq!(u16::from(close.code), 4400),
            other => panic!("expected a close frame, got {other:?}"),
        }
        Ok(())
    }
}

mod rt622_pages {
    use super::rt625::{get, seqs, things};
    use super::rt626::subscribe;
    use super::*;
    use crate::common::admin_get;
    use crate::common::cluster::WsClient;
    use rtdb_server::protocol::ServerMessage;

    const MIB: usize = 1024 * 1024;

    /// Compresses to almost nothing on disk, so the page bound has to be on
    /// the decoded document.
    async fn insert_pads(h: &Harness, count: usize, bytes: usize) -> anyhow::Result<()> {
        let pad = "x".repeat(bytes);
        for _ in 0..count {
            h.insert("things", json!({"pad": pad})).await?;
        }
        Ok(())
    }

    /// Follows the cursor to the head, returning each page's seqs.
    async fn follow(h: &Harness, admin: bool) -> anyhow::Result<Vec<Vec<i64>>> {
        let mut pages = Vec::new();
        let mut since = 0;
        loop {
            let body = if admin {
                let route = format!("/admin/db/{}/changes?since={since}", h.db.as_str());
                admin_get(h.addr, &route).await.json::<Value>().await?
            } else {
                get(h, &format!("?since={since}")).await?.1
            };
            let page = seqs(&body);
            let next = body["nextSeq"].as_i64().expect("nextSeq");
            let head = body["head"].as_i64().expect("head");
            assert!(next > since, "the cursor must advance");
            assert!(page.last().is_none_or(|last| next >= *last), "RT-626");
            since = next;
            pages.push(page);
            if next >= head {
                return Ok(pages);
            }
        }
    }

    /// RT-622: a page is bounded by document bytes as well as rows, and a page
    /// cut short does not look like the end of the log.
    #[tokio::test]
    async fn rt622_a_page_is_bounded_by_bytes() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        insert_pads(&h, 12, MIB).await?;

        for admin in [false, true] {
            let pages = follow(&h, admin).await?;
            assert!(
                pages.iter().all(|page| (1..=8).contains(&page.len())),
                "admin={admin}: {pages:?}"
            );
            assert_eq!(pages.concat(), (1..=12).collect::<Vec<i64>>());
        }
        Ok(())
    }

    /// RT-622: a document larger than the whole page budget still moves the
    /// cursor, alone.
    #[tokio::test]
    async fn rt622_a_document_over_the_page_budget_travels_alone() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let h = Harness::new(state, things()).await?;
        insert_pads(&h, 2, 9 * MIB).await?;

        for admin in [false, true] {
            assert_eq!(follow(&h, admin).await?, [[1], [2]], "admin={admin}");
        }
        Ok(())
    }

    /// RT-622: rows the caller cannot see fill byte-cut pages; neither feed may
    /// take such a page for the end of the log.
    #[tokio::test]
    async fn rt622_a_cut_page_filtered_to_nothing_is_not_the_end() -> anyhow::Result<()> {
        let state = test_state().await;
        let _guard = background_guard(&state);
        let owned = json!({"things": {"fields": {
            "owner": {"type": "string"}, "pad": {"type": "string"}
        }, "ownerField": "owner"}});
        let mut h = Harness::new(state, owned).await?;
        let body: Value = admin_post(
            h.addr,
            "/admin/mint-token",
            json!({"db": h.db.as_str(), "name": "r8-pages", "owner": "alice"}),
        )
        .await
        .json()
        .await?;
        h.token = body["token"].as_str().expect("token").to_string();
        let pad = "x".repeat(MIB);
        for _ in 0..10 {
            h.insert("things", json!({"owner": "bob", "pad": pad}))
                .await?;
        }
        h.insert("things", json!({"owner": "alice", "pad": "mine"}))
            .await?;

        let (status, page) = get(&h, "?since=0").await?;
        assert_eq!(status, 200, "{page}");
        assert_eq!(seqs(&page), [11]);
        assert_eq!(page["nextSeq"], json!(11));

        let mut ws = WsClient::connect(h.addr, h.db.as_str(), &h.token).await;
        ws.send(&subscribe(Some(0))).await;
        match ws.recv_timeout(Duration::from_secs(10)).await {
            Some(ServerMessage::FeedEvents { ops, .. }) => {
                let got: Vec<i64> = ops.iter().map(|op| op.seq).collect();
                assert_eq!(got, [11], "an empty frame would skip to head");
            }
            other => panic!("expected feedEvents, got {other:?}"),
        }
        Ok(())
    }
}
