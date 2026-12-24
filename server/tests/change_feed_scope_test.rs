//! RT-421: an owner-scoped change feed delivers the removal of the token's own
//! rows, on every delete path, and nothing about anyone else's.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::WsClient;
use crate::common::{
    TestDb, admin_post, background_guard, spawn_app, test_state_with_ttl_sweep, wait_until,
    wrap_test_db,
};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::protocol::{ClientMessage, ServerMessage};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::Transaction;
use rtdb_server::{AppState, change_log, db};
use serde_json::{Value, json};

/// `plain` hard-deletes, `soft` stamps, `parent` cascades into `child`, and
/// `exp`/`expParent` expire through the reaper's bulk and cascade branches.
fn schema() -> SchemaDef {
    let owned = json!({"owner": {"type": "string"}});
    let ttl = json!({"owner": {"type": "string"}, "at": {"type": "number"}});
    serde_json::from_value(json!({"tables": {
        "plain": {"fields": owned, "ownerField": "owner"},
        "soft": {"fields": owned, "ownerField": "owner", "softDelete": true},
        "parent": {"fields": owned, "ownerField": "owner"},
        "child": {"fields": {
            "owner": {"type": "string"},
            "parent": {"type": "optional", "inner":
                {"type": "id", "table": "parent", "onDelete": "cascade"}}
        }, "ownerField": "owner",
           "indexes": [{"name": "by_parent", "fields": ["parent"]}]},
        "exp": {"fields": ttl, "ownerField": "owner",
                "indexes": [{"name": "by_at", "fields": ["at"]}],
                "ttl": {"field": "at"}},
        "expParent": {"fields": ttl, "ownerField": "owner",
                      "indexes": [{"name": "by_at", "fields": ["at"]}],
                      "ttl": {"field": "at"}},
        "expChild": {"fields": {
            "owner": {"type": "string"},
            "parent": {"type": "optional", "inner":
                {"type": "id", "table": "expParent", "onDelete": "cascade"}}
        }, "ownerField": "owner",
           "indexes": [{"name": "by_parent", "fields": ["parent"]}]}
    }}))
    .expect("schema")
}

struct Harness {
    state: Arc<AppState>,
    addr: SocketAddr,
    db: TestDb,
    /// Owner-scoped to `alice`.
    token: String,
}

impl Harness {
    async fn new() -> anyhow::Result<Harness> {
        let state = test_state_with_ttl_sweep(1).await;
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        db::create_database(&state.pool, &name).await?;
        let db = wrap_test_db(name);
        state.realtime.committers.push_schema(&db, schema()).await?;
        let addr = spawn_app(state.clone()).await;
        let resp = admin_post(
            addr,
            "/admin/mint-token",
            json!({"db": db.as_str(), "name": "scoped", "owner": "alice"}),
        )
        .await;
        let body: Value = resp.json().await?;
        let token = body["token"].as_str().expect("token").to_string();
        Ok(Harness {
            state,
            addr,
            db,
            token,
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

    async fn head(&self) -> anyhow::Result<i64> {
        Ok(change_log::head(&self.state.pool, self.db.as_str())
            .await?
            .seq)
    }

    /// The scoped HTTP feed after `since`, as raw JSON ops.
    async fn feed(&self, since: i64) -> anyhow::Result<Vec<Value>> {
        let resp = reqwest::Client::new()
            .get(format!(
                "http://{}/api/db/{}/changes?since={since}&limit=1000",
                self.addr,
                self.db.as_str()
            ))
            .bearer_auth(&self.token)
            .send()
            .await?;
        assert!(resp.status().is_success(), "{}", resp.status());
        let body: Value = resp.json().await?;
        Ok(body["ops"].as_array().expect("ops").clone())
    }
}

/// `(docId, kind, doc-is-null)`, sorted.
fn summary(ops: &[Value]) -> Vec<(String, String, bool)> {
    let mut out: Vec<_> = ops
        .iter()
        .map(|op| {
            (
                op["docId"].as_str().expect("docId").to_string(),
                op["kind"].as_str().expect("kind").to_string(),
                op["doc"].is_null(),
            )
        })
        .collect();
    out.sort();
    out
}

fn deletes(ids: &[&String]) -> Vec<(String, String, bool)> {
    let mut out: Vec<_> = ids
        .iter()
        .map(|id| ((*id).clone(), "delete".to_string(), true))
        .collect();
    out.sort();
    out
}

fn delete(table: &str, id: &str) -> Value {
    json!({"op": "delete", "table": table, "id": id})
}

#[tokio::test]
async fn rt421_own_deletes_reach_the_scoped_feed() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("plain", json!({"owner": "alice"})).await?;
    let theirs = h.insert("plain", json!({"owner": "bob"})).await?;
    let soft = h.insert("soft", json!({"owner": "alice"})).await?;
    let parent = h.insert("parent", json!({"owner": "alice"})).await?;
    let child = h
        .insert("child", json!({"owner": "alice", "parent": parent}))
        .await?;
    let foreign_child = h
        .insert("child", json!({"owner": "bob", "parent": parent}))
        .await?;
    let by_query = h.insert("soft", json!({"owner": "alice"})).await?;
    let since = h.head().await?;

    h.run(vec![delete("plain", &mine), delete("plain", &theirs)])
        .await?;
    h.run(vec![delete("soft", &soft)]).await?;
    h.run(vec![delete("parent", &parent)]).await?;
    h.run(vec![json!({"op": "deleteByQuery", "table": "soft",
        "filter": {"op": "eq", "field": "owner", "value": "alice"}})])
        .await?;
    // Created and deleted in one txn: the consumer never had it.
    h.run(vec![
        json!({"op": "insert", "table": "plain", "doc": {"owner": "alice"}}),
    ])
    .await?;
    let transient = h.insert("plain", json!({"owner": "bob"})).await?;
    h.run(vec![delete("plain", &transient)]).await?;

    let ops = h.feed(since).await?;
    let deleted: Vec<_> = summary(&ops).into_iter().filter(|o| o.2).collect();
    assert_eq!(
        deleted,
        deletes(&[&mine, &soft, &parent, &child, &by_query])
    );
    assert!(
        !ops.iter()
            .any(|op| op["docId"] == json!(theirs) || op["docId"] == json!(foreign_child)),
        "{ops:?}"
    );
    for op in &ops {
        let mut keys: Vec<_> = op.as_object().expect("op").keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["doc", "docId", "kind", "seq", "table", "ts"]);
    }
    Ok(())
}

/// A row that leaves the scope is a delete to the consumer, and carries none of
/// the new owner's data.
#[tokio::test]
async fn rt421_reassigned_row_leaves_a_tombstone() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let given = h.insert("plain", json!({"owner": "alice"})).await?;
    let gone = h.insert("plain", json!({"owner": "alice"})).await?;
    let theirs = h.insert("plain", json!({"owner": "bob"})).await?;
    let since = h.head().await?;

    h.run(vec![
        json!({"op": "patch", "table": "plain", "id": given, "fields": {"owner": "bob"}}),
    ])
    .await?;
    h.run(vec![
        json!({"op": "patch", "table": "plain", "id": gone, "fields": {"owner": "bob"}}),
        delete("plain", &gone),
    ])
    .await?;
    h.run(vec![
        json!({"op": "patch", "table": "plain", "id": theirs, "fields": {"owner": "bob"}}),
    ])
    .await?;

    let ops = h.feed(since).await?;
    assert_eq!(summary(&ops), deletes(&[&given, &gone]));
    assert!(!serde_json::to_string(&ops)?.contains("bob"), "{ops:?}");

    let mut ws = WsClient::connect(h.addr, h.db.as_str(), &h.token).await;
    ws.send(&ClientMessage::FeedSubscribe {
        feed_id: "f1".to_string(),
        since: Some(since),
        feed_epoch: None,
        tables: Vec::new(),
    })
    .await;
    match ws.recv_timeout(Duration::from_secs(10)).await {
        Some(ServerMessage::FeedEvents { ops, .. }) => {
            let got: Vec<Value> = ops
                .iter()
                .map(serde_json::to_value)
                .collect::<Result<_, _>>()?;
            assert_eq!(summary(&got), deletes(&[&given, &gone]));
        }
        other => panic!("expected feedEvents, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn rt421_ttl_expiry_reaches_the_scoped_feed() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("exp", json!({"owner": "alice", "at": 1})).await?;
    h.insert("exp", json!({"owner": "bob", "at": 1})).await?;
    let parent = h
        .insert("expParent", json!({"owner": "alice", "at": 4e12}))
        .await?;
    let child = h
        .insert("expChild", json!({"owner": "alice", "parent": parent}))
        .await?;
    let since = h.head().await?;
    h.run(vec![
        json!({"op": "patch", "table": "expParent", "id": parent, "fields": {"at": 1}}),
    ])
    .await?;

    let want = deletes(&[&mine, &parent, &child]);
    let reached = wait_until(Duration::from_secs(20), || async {
        h.feed(since).await.is_ok_and(|ops| {
            let got: Vec<_> = summary(&ops).into_iter().filter(|o| o.2).collect();
            got == want
        })
    })
    .await;
    assert!(reached, "{:?}", h.feed(since).await?);
    Ok(())
}

/// A log created before RT-421 gains the column in place. Its old delete rows
/// have no recorded owner and stay omitted.
#[tokio::test]
async fn rt421_existing_log_gains_the_owner_column() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let schema_name = rtdb_server::ddl::pg_schema(h.db.as_str());
    let old = h.insert("plain", json!({"owner": "alice"})).await?;
    h.run(vec![delete("plain", &old)]).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"{schema_name}\".changes DROP COLUMN pre_owner"
    )))
    .execute(&h.state.pool)
    .await?;

    change_log::ensure_table(&h.state.pool, h.db.as_str()).await?;
    change_log::ensure_table(&h.state.pool, h.db.as_str()).await?;

    let new = h.insert("plain", json!({"owner": "alice"})).await?;
    let since = h.head().await?;
    h.run(vec![delete("plain", &new)]).await?;
    assert_eq!(summary(&h.feed(since).await?), deletes(&[&new]));
    assert!(
        !h.feed(0)
            .await?
            .iter()
            .any(|op| op["docId"] == json!(old) && op["kind"] == json!("delete")),
    );
    Ok(())
}

/// A write that keeps the owner must not read as a removal once a migration
/// renames `ownerField` and the logged post-image no longer carries it.
#[tokio::test]
async fn rt421_owner_field_rename_makes_no_false_tombstone() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("plain", json!({"owner": "alice"})).await?;
    let since = h.head().await?;
    h.run(vec![
        json!({"op": "patch", "table": "plain", "id": mine, "fields": {"owner": "alice"}}),
    ])
    .await?;
    let resp = admin_post(
        h.addr,
        &format!("/admin/db/{}/migrate", h.db.as_str()),
        json!({"directives":
            [{"op": "renameField", "table": "plain", "from": "owner", "to": "uid"}]}),
    )
    .await;
    assert!(resp.status().is_success(), "{}", resp.text().await?);
    let ops = h.feed(since).await?;
    assert!(
        !ops.iter().any(|op| op["kind"] == json!("delete")),
        "{ops:?}"
    );
    Ok(())
}

impl Harness {
    async fn migrate(&self, directives: Value, dry_run: bool) -> anyhow::Result<()> {
        let resp = admin_post(
            self.addr,
            &format!("/admin/db/{}/migrate", self.db.as_str()),
            json!({"directives": directives, "dryRun": dry_run}),
        )
        .await;
        assert!(resp.status().is_success(), "{}", resp.text().await?);
        Ok(())
    }

    /// The scoped WebSocket feed's first frame after `since`.
    async fn ws_feed(&self, since: i64) -> anyhow::Result<Vec<Value>> {
        let mut ws = WsClient::connect(self.addr, self.db.as_str(), &self.token).await;
        ws.send(&ClientMessage::FeedSubscribe {
            feed_id: "f1".to_string(),
            since: Some(since),
            feed_epoch: None,
            tables: Vec::new(),
        })
        .await;
        match ws.recv_timeout(Duration::from_secs(10)).await {
            Some(ServerMessage::FeedEvents { ops, .. }) => Ok(ops
                .iter()
                .map(serde_json::to_value)
                .collect::<Result<_, _>>()?),
            other => panic!("expected feedEvents, got {other:?}"),
        }
    }

    /// Both transports deliver exactly `want` after `since`.
    async fn expect_feed(
        &self,
        since: i64,
        want: Vec<(String, String, bool)>,
    ) -> anyhow::Result<()> {
        let ops = self.feed(since).await?;
        assert_eq!(summary(&ops), want, "http: {ops:?}");
        let ops = self.ws_feed(since).await?;
        assert_eq!(summary(&ops), want, "ws: {ops:?}");
        Ok(())
    }
}

#[tokio::test]
async fn migrate_drop_table_deletes_own_rows_from_the_scoped_feed() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("plain", json!({"owner": "alice"})).await?;
    h.insert("plain", json!({"owner": "bob"})).await?;
    let since = h.head().await?;
    let drop = json!([{"op": "dropTable", "name": "plain"}]);
    h.migrate(drop.clone(), true).await?;
    assert_eq!(h.head().await?, since, "a dry run logs nothing");
    h.migrate(drop, false).await?;
    assert_eq!(h.head().await?, since + 2);
    h.expect_feed(since, deletes(&[&mine])).await?;
    assert_eq!(h.feed(since).await?[0]["table"], json!("plain"));
    Ok(())
}

/// The rows a consumer holds are filed under the name the table had before the
/// batch, whatever the batch renamed it to on the way.
#[tokio::test]
async fn migrate_rename_then_drop_names_the_original_table() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("plain", json!({"owner": "alice"})).await?;
    let since = h.head().await?;
    h.migrate(
        json!([
            {"op": "renameTable", "from": "plain", "to": "moved"},
            {"op": "dropTable", "name": "moved"}
        ]),
        false,
    )
    .await?;
    h.expect_feed(since, deletes(&[&mine])).await?;
    assert_eq!(h.feed(since).await?[0]["table"], json!("plain"));
    Ok(())
}

#[tokio::test]
async fn migrate_owner_changes_reach_the_scoped_feed() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let lost = h.insert("plain", json!({"owner": "alice"})).await?;
    let gained = h.insert("child", json!({"owner": "bob"})).await?;
    let since = h.head().await?;
    // The rename in between must not lose the owner captured before it.
    h.migrate(
        json!([
            {"op": "renameField", "table": "plain", "from": "owner", "to": "uid"},
            {"op": "renameTable", "from": "plain", "to": "moved"},
            {"op": "evalExpr", "table": "moved", "set": "uid",
             "expr": {"op": "literal", "value": "bob"}},
            {"op": "evalExpr", "table": "child", "set": "owner",
             "expr": {"op": "literal", "value": "alice"}}
        ]),
        false,
    )
    .await?;
    let mut want = deletes(&[&lost]);
    want.push((gained, "patch".to_string(), false));
    want.sort();
    h.expect_feed(since, want).await
}

#[tokio::test]
async fn migrate_dropping_the_owner_field_deletes_own_rows() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("plain", json!({"owner": "alice"})).await?;
    h.insert("plain", json!({"owner": "bob"})).await?;
    let since = h.head().await?;
    h.migrate(
        json!([{"op": "dropField", "table": "plain", "field": "owner"}]),
        false,
    )
    .await?;
    h.expect_feed(since, deletes(&[&mine])).await
}

/// A rewrite that keeps the owner arrives as the new document, and a
/// soft-deleted row stays gone.
#[tokio::test]
async fn migrate_kept_owner_delivers_the_post_image() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let live = h.insert("soft", json!({"owner": "alice"})).await?;
    let gone = h.insert("soft", json!({"owner": "alice"})).await?;
    h.run(vec![delete("soft", &gone)]).await?;
    let since = h.head().await?;
    h.migrate(
        json!([{"op": "renameField", "table": "soft", "from": "owner", "to": "uid"}]),
        false,
    )
    .await?;
    h.expect_feed(since, vec![(live, "patch".to_string(), false)])
        .await?;
    assert_eq!(h.feed(since).await?[0]["doc"], json!({"uid": "alice"}));
    Ok(())
}

/// More rows than one insert statement carries.
#[tokio::test]
async fn migrate_logs_every_row_of_a_large_table() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let docs: Vec<Value> = (0..2_500).map(|_| json!({"owner": "alice"})).collect();
    for chunk in docs.chunks(500) {
        h.run(vec![
            json!({"op": "insertMany", "table": "plain", "docs": chunk}),
        ])
        .await?;
    }
    let since = h.head().await?;
    h.migrate(json!([{"op": "dropTable", "name": "plain"}]), false)
        .await?;
    assert_eq!(h.head().await?, since + 2_500);
    let page = h.feed(since + 2_000).await?;
    assert_eq!(page.len(), 500);
    assert!(page.iter().all(|op| op["kind"] == json!("delete")));
    Ok(())
}

/// Post-images cross a statement boundary with contiguous seqs.
#[tokio::test]
async fn migrate_logs_every_rewritten_row_of_a_large_table() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let docs: Vec<Value> = (0..1_500).map(|_| json!({"owner": "alice"})).collect();
    for chunk in docs.chunks(500) {
        h.run(vec![
            json!({"op": "insertMany", "table": "plain", "docs": chunk}),
        ])
        .await?;
    }
    let since = h.head().await?;
    h.migrate(
        json!([{"op": "renameField", "table": "plain", "from": "owner", "to": "uid"}]),
        false,
    )
    .await?;
    let mut ops = h.feed(since).await?;
    ops.extend(h.feed(since + 1_000).await?);
    let seqs: Vec<i64> = ops
        .iter()
        .map(|op| op["seq"].as_i64().expect("seq"))
        .collect();
    assert_eq!(seqs, (since + 1..=since + 1_500).collect::<Vec<_>>());
    assert!(
        ops.iter()
            .all(|op| op["kind"] == json!("patch") && op["doc"] == json!({"uid": "alice"}))
    );
    Ok(())
}

/// The committer refreshes the schema cache after a migration commits, so a
/// poll can meet migrated rows while the cache still names the old
/// `ownerField`. Judging them by it would drop them behind the cursor.
#[tokio::test]
async fn scoped_feed_ignores_a_stale_cached_schema() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let _guard = background_guard(&h.state);
    let mine = h.insert("plain", json!({"owner": "alice"})).await?;
    let since = h.head().await?;
    h.migrate(
        json!([{"op": "renameField", "table": "plain", "from": "owner", "to": "uid"}]),
        false,
    )
    .await?;
    h.state.schemas.put(h.db.as_str(), schema()).await;
    h.expect_feed(since, vec![(mine, "patch".to_string(), false)])
        .await
}
