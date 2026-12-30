use crate::common::{admin_get, fresh_db, spawn_app, test_state};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::error::ErrorCode;
use rtdb_server::protocol::ServerMessage;
use rtdb_server::query::Query;
use rtdb_server::subs::next_conn_id;
use rtdb_server::txn::{Step, Transaction};
use rtdb_server::ws::FrameRecvExt;
use tokio::sync::mpsc::error::TryRecvError;

fn work_item_doc(status: &str, order: f64) -> serde_json::Map<String, serde_json::Value> {
    serde_json::json!({
        "projectId": "0".repeat(32),
        "title": "item",
        "status": status,
        "order": order,
        "completedAt": null
    })
    .as_object()
    .expect("json object")
    .clone()
}

fn insert_work_item(status: &str, order: f64) -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: "workItems".to_string(),
            doc: work_item_doc(status, order),
        }],
    }
}

fn insert_project() -> Transaction {
    Transaction {
        steps: vec![Step::Insert {
            table: "projects".to_string(),
            doc: serde_json::json!({
                "name": "Alpha",
                "description": null,
                "status": "active",
                "tags": [],
                "updatedAt": 1.0
            })
            .as_object()
            .expect("json object")
            .clone(),
        }],
    }
}

fn collect_work_items() -> Query {
    serde_json::from_value(serde_json::json!({"table": "workItems"})).expect("parse query")
}

fn work_items_by_status(status: &str) -> Query {
    serde_json::from_value(serde_json::json!({
        "table": "workItems",
        "index": "by_status",
        "eq": [status]
    }))
    .expect("parse query")
}

fn docs_len(value: &serde_json::Value) -> usize {
    value.as_array().expect("docs array").len()
}

// (a) subscribe -> immediate initial QueryUpdate with seeded rows.
#[tokio::test]
async fn subscribe_sends_initial_query_update_with_seeded_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;

    let msg = rx.try_recv_msg().expect("initial query update");
    match msg {
        ServerMessage::QueryUpdate { query_id, result } => {
            assert_eq!(query_id, "q1");
            assert_eq!(docs_len(&result), 2);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }

    Ok(())
}

// (b) mutate inserting a matching workItem -> exactly one more QueryUpdate containing 3 items.
#[tokio::test]
async fn mutate_pushes_update_to_matching_subscription() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 3.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let msg = rx.try_recv_msg().expect("update after mutate");
    match msg {
        ServerMessage::QueryUpdate { query_id, result } => {
            assert_eq!(query_id, "q1");
            assert_eq!(docs_len(&result), 3);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    Ok(())
}

// (c) mutate touching only projects -> no message for a workItems-only sub.
#[tokio::test]
async fn mutate_on_unrelated_table_sends_no_update() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state
        .realtime
        .committers
        .mutate(&db, None, insert_project(), PrincipalCtx::bypass())
        .await?;

    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    Ok(())
}

// (new) a repeated idempotency key dedupes and sends no second update.
#[tokio::test]
async fn mutate_with_same_idempotency_key_sends_no_second_update() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    let first = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("retry-key".to_string()),
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("update after first mutate");

    let second = state
        .realtime
        .committers
        .mutate(
            &db,
            Some("retry-key".to_string()),
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    assert_eq!(first.results, second.results);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    Ok(())
}

// (d) mutate inserting a workItem NOT matching the sub's eq -> no message (result unchanged).
#[tokio::test]
async fn mutate_not_matching_eq_filter_sends_no_update() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            work_items_by_status("backlog"),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("done", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    Ok(())
}

// (e) two subs on different queryIds both update from one txn.
#[tokio::test]
async fn two_subscriptions_both_receive_updates_from_one_mutate() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let (tx1, mut rx1) = rtdb_server::ws::Outbound::channel(64);
    let conn1 = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn1,
            "q1".to_string(),
            collect_work_items(),
            tx1,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx1.try_recv_msg().expect("initial q1");

    let (tx2, mut rx2) = rtdb_server::ws::Outbound::channel(64);
    let conn2 = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn2,
            "q2".to_string(),
            collect_work_items(),
            tx2,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx2.try_recv_msg().expect("initial q2");

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let msg1 = rx1.try_recv_msg().expect("q1 update");
    let msg2 = rx2.try_recv_msg().expect("q2 update");
    assert!(matches!(msg1, ServerMessage::QueryUpdate { ref query_id, .. } if query_id == "q1"));
    assert!(matches!(msg2, ServerMessage::QueryUpdate { ref query_id, .. } if query_id == "q2"));

    Ok(())
}

// ENH-034: many concurrent subscriptions on the same table all receive the
// pushed update from one mutate, exercising fan_out's bounded-concurrency
// rerun path (subscriber count exceeds the internal concurrency cap).
#[tokio::test]
async fn many_subscriptions_all_receive_updates_from_one_mutate() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    const SUB_COUNT: usize = 40;
    let mut receivers = Vec::with_capacity(SUB_COUNT);
    for i in 0..SUB_COUNT {
        let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
        let conn = next_conn_id();
        state
            .realtime
            .committers
            .subscribe(
                &db,
                conn,
                format!("q{i}"),
                collect_work_items(),
                tx,
                PrincipalCtx::bypass(),
            )
            .await?;
        rx.try_recv_msg().expect("initial query update");
        receivers.push((format!("q{i}"), rx));
    }

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    for (query_id, mut rx) in receivers {
        let msg = rx
            .try_recv_msg()
            .unwrap_or_else(|_| panic!("update for {query_id}"));
        match msg {
            ServerMessage::QueryUpdate {
                query_id: got_id,
                result,
            } => {
                assert_eq!(got_id, query_id);
                assert_eq!(docs_len(&result), 1);
            }
            other => panic!("expected QueryUpdate for {query_id}, got {other:?}"),
        }
    }

    Ok(())
}

// (f) remove_conn then mutate -> no message.
#[tokio::test]
async fn remove_conn_stops_further_updates() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state.realtime.subs.remove_conn(&db, conn).await;

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    // No QueryUpdate is delivered: either the channel is empty, or (as here,
    // since this test keeps no other clone of `tx` alive) removing the sole
    // subscription drops the last sender and the channel disconnects. Either
    // way, no message reaches the connection.
    assert!(rx.try_recv_msg().is_err());

    Ok(())
}

// (g) mutate on nonexistent db -> NotFound.
#[tokio::test]
async fn mutate_on_nonexistent_db_is_not_found() -> anyhow::Result<()> {
    let state = test_state().await;

    let err = state
        .realtime
        .committers
        .mutate(
            "does_not_exist",
            None,
            insert_project(),
            PrincipalCtx::bypass(),
        )
        .await
        .expect_err("expected not found");
    assert_eq!(err.code, ErrorCode::NotFound);

    Ok(())
}

// Fine-grained invalidation plumbing: a committed txn's write_set records the
// specific (table, id) of every written document — not just the table name —
// so point-read subscriptions can later skip re-runs that don't touch their doc.
#[tokio::test]
async fn write_set_records_written_document_ids() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let insert_a = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let id_a = insert_a.results[0]["id"]
        .as_str()
        .expect("insert returns id")
        .to_string();

    let patch_a = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            Transaction {
                steps: vec![Step::Patch {
                    table: "workItems".to_string(),
                    id: id_a.clone(),
                    fields: serde_json::json!({ "status": "in_progress" })
                        .as_object()
                        .expect("object")
                        .clone(),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await?;

    assert!(insert_a.write_set.tables.contains("workItems"));
    assert!(
        insert_a
            .write_set
            .docs
            .contains(&("workItems".to_string(), id_a.clone()))
    );
    assert!(
        patch_a
            .write_set
            .docs
            .contains(&("workItems".to_string(), id_a))
    );
    Ok(())
}

// A get(id) subscription still receives an update when its own document is
// written — the point-read skip must never drop a relevant update.
#[tokio::test]
async fn get_subscription_updates_when_its_doc_is_written() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let insert = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let id = insert.results[0]["id"]
        .as_str()
        .expect("insert id")
        .to_string();

    let get_query: Query = serde_json::from_value(serde_json::json!({
        "table": "workItems",
        "get": id,
    }))
    .expect("parse get query");

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            get_query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            Transaction {
                steps: vec![Step::Patch {
                    table: "workItems".to_string(),
                    id: id.clone(),
                    fields: serde_json::json!({ "status": "in_progress" })
                        .as_object()
                        .expect("object")
                        .clone(),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await?;

    let msg = rx
        .try_recv_msg()
        .expect("update after patching the subscribed doc");
    match msg {
        ServerMessage::QueryUpdate { query_id, result } => {
            assert_eq!(query_id, "q1");
            assert_eq!(result["status"], "in_progress");
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    Ok(())
}

// A get(id) subscription does NOT receive an update when an unrelated document
// on the same table is written. (Regression guard; today's canonical diff would
// also suppress this — the skip additionally avoids the re-run entirely.)
#[tokio::test]
async fn get_subscription_skips_update_for_unrelated_doc() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let insert_a = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let id_a = insert_a.results[0]["id"]
        .as_str()
        .expect("insert id")
        .to_string();

    let get_query: Query = serde_json::from_value(serde_json::json!({
        "table": "workItems",
        "get": id_a,
    }))
    .expect("parse get query");

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            get_query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    // Write a different document on the same table.
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    Ok(())
}

// A non-get subscription (collect) still re-runs on any write to its table —
// the fine-grained skip is scoped to point reads only.
#[tokio::test]
async fn collect_subscription_still_reruns_on_table_write() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let msg = rx
        .try_recv_msg()
        .expect("collect sub re-ran on table write");
    match msg {
        ServerMessage::QueryUpdate { result, .. } => {
            assert_eq!(docs_len(&result), 1);
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    Ok(())
}

// Deleting the document a get(id) subscription reads must still push the
// (now-absent) result — the point-read skip must never drop a delete of the
// subscribed document. Locks in the soundness property directly.
#[tokio::test]
async fn get_subscription_updates_when_its_doc_is_deleted() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    let insert = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let id = insert.results[0]["id"]
        .as_str()
        .expect("insert id")
        .to_string();

    let get_query: Query = serde_json::from_value(serde_json::json!({
        "table": "workItems",
        "get": id,
    }))
    .expect("parse get query");

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let conn = next_conn_id();
    state
        .realtime
        .committers
        .subscribe(
            &db,
            conn,
            "q1".to_string(),
            get_query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            Transaction {
                steps: vec![Step::Delete {
                    table: "workItems".to_string(),
                    id: id.clone(),
                }],
            },
            PrincipalCtx::bypass(),
        )
        .await?;

    let msg = rx
        .try_recv_msg()
        .expect("update after deleting the subscribed doc");
    match msg {
        ServerMessage::QueryUpdate { query_id, result } => {
            assert_eq!(query_id, "q1");
            assert!(result.is_null(), "get of a deleted doc is null");
        }
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    Ok(())
}

// ENH-010: the live subscription inspector. Register subscriptions across two
// dbs with different query shapes (and a user-identity principal on one), then
// assert the registry snapshot lists them with the right db/table/terminal/
// read-set class/principal, the db filter narrows correctly, and a mutate
// increments the per-db re-run counter for the written db only.
#[tokio::test]
async fn inspector_snapshots_subscriptions_and_per_db_counters() -> anyhow::Result<()> {
    let state = test_state().await;
    let db_a = fresh_db(&state).await;
    let db_b = fresh_db(&state).await;
    // &str views borrow the TestDb handles, which stay alive to function end so
    // their RAII cleanup (DROP SCHEMA) runs after the test, not now.
    let a = db_a.as_str();
    let b = db_b.as_str();

    // db_a: a plain collect (Table read-set, bypass principal) and an indexed
    // by_status read (Indexed read-set, an interactive-user principal).
    let (tx1, _rx_hold1) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            a,
            next_conn_id(),
            "collect-a".to_string(),
            collect_work_items(),
            tx1,
            PrincipalCtx::bypass(),
        )
        .await?;
    let (tx2, _rx_hold2) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            a,
            next_conn_id(),
            "by-status-a".to_string(),
            work_items_by_status("backlog"),
            tx2,
            PrincipalCtx {
                owner_scope: None,
                insert_values: None,
                user_id: Some("user-1".to_string()),
                email: Some("user-1@example.com".to_string()),
                token_id: None,
                tables: None,
                host_capability: None,
                enqueuer: None,
                admin: false,
                session_hash: None,
            },
        )
        .await?;
    // db_b: one plain collect (Table read-set, bypass principal).
    let (tx3, _rx_hold3) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            b,
            next_conn_id(),
            "collect-b".to_string(),
            collect_work_items(),
            tx3,
            PrincipalCtx::bypass(),
        )
        .await?;

    // Unfiltered snapshot lists all three, sorted by (db, table).
    let all = state.realtime.subs.snapshot(None).await;
    assert_eq!(all.len(), 3, "three subscriptions across two dbs");

    let collect_a = all
        .iter()
        .find(|s| s.db == a && s.terminal == "collect" && s.read_set_class == "table")
        .expect("db_a collect (Table) subscription present");
    assert!(collect_a.principal.is_none(), "bypass principal is null");

    let by_status_a = all
        .iter()
        .find(|s| s.db == a && s.read_set_class == "indexed")
        .expect("db_a indexed subscription present");
    assert_eq!(by_status_a.terminal, "collect");
    let principal = by_status_a
        .principal
        .as_ref()
        .expect("user principal is surfaced");
    assert_eq!(principal.user_id.as_deref(), Some("user-1"));
    assert_eq!(principal.email.as_deref(), Some("user-1@example.com"));

    assert!(
        all.iter().any(|s| s.db == b && s.read_set_class == "table"),
        "db_b subscription present"
    );

    // db filter narrows to one db's subscriptions.
    let only_a = state.realtime.subs.snapshot(Some(a)).await;
    assert_eq!(only_a.len(), 2);
    assert!(only_a.iter().all(|s| s.db == a));
    let only_b = state.realtime.subs.snapshot(Some(b)).await;
    assert_eq!(only_b.len(), 1);

    // No fan_out has run yet → no per-db counter rows.
    assert!(
        state.runtime.metrics.per_db_subs_snapshot().is_empty(),
        "no counters before any fan_out"
    );

    // Mutating db_a re-runs both of its subscriptions (Table always re-runs;
    // the indexed read's window matches the inserted status). db_b is untouched.
    state
        .realtime
        .committers
        .mutate(
            a,
            None,
            insert_work_item("backlog", 9.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let per_db = state.runtime.metrics.per_db_subs_snapshot();
    assert_eq!(per_db.len(), 1, "only the written db recorded counters");
    assert_eq!(per_db[0].db, a);
    assert_eq!(per_db[0].reruns, 2, "both db_a subscriptions re-ran");
    assert_eq!(per_db[0].missed, 0);

    // Globals move too: the metrics snapshot's rerun total reflects db_a.
    let snap = state
        .runtime
        .metrics
        .snapshot(
            &state.pool,
            &state.realtime.subs,
            state.runtime.started_at,
            0,
            0,
        )
        .await;
    assert_eq!(snap.subs_reruns_total, 2);
    Ok(())
}

// ENH-024: the per-db rows carry the skip total and rerun ratio alongside the
// class breakdown, and the same shape is served on the admin response itself
// (`/admin/subscriptions` perDb — the same rows `/admin/metrics` perDbSubs
// serves). A table-level (aggregate) subscription re-runs on every write to
// its table; a point get(id) skips when the write touches a different
// document — one commit moves both counters.
#[tokio::test]
async fn per_db_rows_expose_skips_total_and_rerun_ratio_on_admin_stats() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;

    // A doc for the point subscription to read (inserted before any
    // subscription exists, so no fan-out decision counts it).
    let insert = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let id = insert.results[0]["id"]
        .as_str()
        .expect("insert returns id")
        .to_string();

    // Table-level (aggregate) subscription — a plain collect has a Table read
    // set, so every write to workItems re-runs it.
    let (tx_agg, _rx_hold4) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "agg".to_string(),
            collect_work_items(),
            tx_agg,
            PrincipalCtx::bypass(),
        )
        .await?;
    // Point subscription on one document.
    let point_query: Query =
        serde_json::from_value(serde_json::json!({ "table": "workItems", "get": id }))
            .expect("parse get query");
    let (tx_point, _rx_hold5) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "point".to_string(),
            point_query,
            tx_point,
            PrincipalCtx::bypass(),
        )
        .await?;

    // One commit that touches the table but not the point-read doc: the
    // aggregate re-runs, the point read is skip-classified.
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    let per_db = state.runtime.metrics.per_db_subs_snapshot();
    assert_eq!(per_db.len(), 1);
    let row = &per_db[0];
    assert_eq!(row.db, db.as_str());
    assert!(row.reruns > 0, "aggregate subscription re-ran");
    assert!(row.skips > 0, "point read was skip-classified");
    assert_eq!(
        row.skips,
        row.skips_point + row.skips_indexed + row.skips_ordered
    );
    assert_eq!(
        row.rerun_ratio,
        row.reruns as f64 / (row.reruns + row.skips) as f64
    );
    assert!((0.0..=1.0).contains(&row.rerun_ratio));

    // The same shape on the admin response (camelCase keys): reruns > 0,
    // skips > 0, rerunRatio in [0,1] and equal to reruns/(reruns+skips).
    let addr = spawn_app(state.clone()).await;
    let resp = admin_get(addr, "/admin/subscriptions").await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await?;
    let rows = body["perDb"].as_array().expect("perDb array");
    let json_row = rows
        .iter()
        .find(|r| r["db"].as_str() == Some(db.as_str()))
        .expect("written db row present");
    let reruns = json_row["reruns"].as_u64().expect("reruns");
    let skips = json_row["skips"].as_u64().expect("skips total");
    let ratio = json_row["rerunRatio"].as_f64().expect("rerunRatio");
    assert!(reruns > 0, "admin response shows reruns > 0");
    assert!(skips > 0, "admin response shows the skip total");
    assert_eq!(ratio, reruns as f64 / (reruns + skips) as f64);
    assert!((0.0..=1.0).contains(&ratio));
    Ok(())
}

// --- fan-out session liveness (card 01a18a06fa3a) ---------------------------

use crate::common::mint_user_session;

// A user-session subscription stops receiving query updates once the session
// is dead — revoked by any path (logout delete, capability tombstone, expiry).
// The fan-out liveness pass drops the subscription BEFORE publication, closing
// the push hole the per-op revocation checks can't reach (a stale fan-out has
// no "next op" to re-check on).
#[tokio::test]
async fn fan_out_stops_pushing_to_dead_user_session() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let suffix = uuid::Uuid::now_v7().simple();

    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;

    // A real session row backs the subscription's identity; the ctx rides the
    // session hash so fan_out re-checks liveness once per batch.
    let user_id = format!("u-subs-{suffix}");
    let email = format!("subs-{suffix}@example.com");
    let token = mint_user_session(&state.pool, &user_id, &email).await;
    let ctx = PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some(user_id),
        email: Some(email),
        session_hash: Some(rtdb_server::db::sha256_hex(&token)),
        ..Default::default()
    };

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q1".to_string(),
            collect_work_items(),
            tx,
            ctx,
        )
        .await?;
    rx.try_recv_msg().expect("initial query update");

    // Control: while the session is alive, a matching write pushes.
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 2.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    rx.try_recv_msg().expect("push while session is alive");

    // Path 1 — logout (plain session: hard delete). No push after.
    rtdb_server::auth::session::delete_session(&state.pool, &token).await?;
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 3.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    assert!(
        matches!(
            rx.try_recv(),
            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected)
        ),
        "deleted session must receive no push"
    );

    // Path 2 — the durable capability tombstone (what POST /auth/session/revoke
    // writes: revoked_at set, row retained).
    let token_b = mint_user_session(
        &state.pool,
        &format!("u-subs-b-{suffix}"),
        &format!("subs-b-{suffix}@example.com"),
    )
    .await;
    let hash_b = rtdb_server::db::sha256_hex(&token_b);
    let ctx_b = PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some(format!("u-subs-b-{suffix}")),
        email: Some(format!("subs-b-{suffix}@example.com")),
        session_hash: Some(hash_b.clone()),
        ..Default::default()
    };
    let (tx_b, mut rx_b) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q2".to_string(),
            collect_work_items(),
            tx_b,
            ctx_b,
        )
        .await?;
    rx_b.try_recv_msg().expect("initial update for session B");
    sqlx::query("UPDATE rtdb_auth.sessions SET revoked_at = $1 WHERE token_hash = $2")
        .bind(rtdb_server::db::now_ms())
        .bind(&hash_b)
        .execute(&state.pool)
        .await
        .expect("tombstone session B");
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 4.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    assert!(
        matches!(
            rx_b.try_recv(),
            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected)
        ),
        "tombstoned session must receive no push"
    );

    // Path 3 — plain expiry: the same terminal Dead.
    let token_c = mint_user_session(
        &state.pool,
        &format!("u-subs-c-{suffix}"),
        &format!("subs-c-{suffix}@example.com"),
    )
    .await;
    let hash_c = rtdb_server::db::sha256_hex(&token_c);
    let ctx_c = PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some(format!("u-subs-c-{suffix}")),
        email: Some(format!("subs-c-{suffix}@example.com")),
        session_hash: Some(hash_c.clone()),
        ..Default::default()
    };
    let (tx_c, mut rx_c) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q3".to_string(),
            collect_work_items(),
            tx_c,
            ctx_c,
        )
        .await?;
    rx_c.try_recv_msg().expect("initial update for session C");
    sqlx::query("UPDATE rtdb_auth.sessions SET expires_at = 1 WHERE token_hash = $1")
        .bind(&hash_c)
        .execute(&state.pool)
        .await
        .expect("backdate session C");
    state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 5.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    assert!(
        matches!(
            rx_c.try_recv(),
            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected)
        ),
        "expired session must receive no push"
    );
    Ok(())
}

// RT-022 (adversarial round 1): a subscriber that has fallen behind owes ONE
// push, not one per change. Pre-fix every change queued its own full result,
// so 150 subscribers trailing a write stream grew the server's memory ~3 MB/s
// toward the container limit; a newer result now replaces the one still
// waiting for the same subscription.
#[tokio::test]
async fn pushes_to_a_lagging_subscriber_coalesce_to_the_latest_result() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q1".to_string(),
            collect_work_items(),
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    let initial = rx.try_recv_msg().expect("initial query update");
    assert!(matches!(initial, ServerMessage::QueryUpdate { .. }));

    const WRITES: usize = 40;
    for i in 0..WRITES {
        state
            .realtime
            .committers
            .mutate(
                &db,
                None,
                insert_work_item("backlog", i as f64),
                PrincipalCtx::bypass(),
            )
            .await?;
    }

    // `mutate` returns only after the committer's fan-out has queued every
    // push, so the queue's whole contents is observable here.
    let frame = rx.try_recv().expect("the one coalesced push");
    let message = frame.into_msg().expect("queued frame decodes");
    let ServerMessage::QueryUpdate { result, .. } = message else {
        panic!("expected a queryUpdate, got {message:?}");
    };
    assert_eq!(
        docs_len(&result),
        WRITES,
        "the waiting push must carry the latest result"
    );
    assert!(
        rx.try_recv().is_err(),
        "a lagging subscriber must not owe one frame per change"
    );
    Ok(())
}

// r2-txn-subs-01: a patch can move a row out of a live count's `filter` while
// it stays inside the index window. Skip verification is off here, so only the
// read set can trigger the re-run.
#[tokio::test]
async fn filtered_count_updates_when_only_the_filter_result_changes() -> anyhow::Result<()> {
    let state = test_state().await;
    assert_eq!(state.config.subs_verify_skip_every, 0);
    let db = fresh_db(&state).await;
    let inserted = state
        .realtime
        .committers
        .mutate(
            &db,
            None,
            insert_work_item("backlog", 1.0),
            PrincipalCtx::bypass(),
        )
        .await?;
    let id = serde_json::to_value(&inserted.results)?[0]["id"].clone();

    let (tx, mut rx) = rtdb_server::ws::Outbound::channel(64);
    let query: Query = serde_json::from_value(serde_json::json!({
        "table": "workItems",
        "index": "by_status",
        "eq": ["backlog"],
        "filter": {"op": "lt", "field": "order", "value": 5},
        "count": true
    }))?;
    state
        .realtime
        .committers
        .subscribe(
            &db,
            next_conn_id(),
            "q1".to_string(),
            query,
            tx,
            PrincipalCtx::bypass(),
        )
        .await?;
    match rx.try_recv_msg().expect("initial query update") {
        ServerMessage::QueryUpdate { result, .. } => assert_eq!(result, serde_json::json!(1)),
        other => panic!("expected QueryUpdate, got {other:?}"),
    }

    let patch: Transaction = serde_json::from_value(serde_json::json!({"steps": [
        {"op": "patch", "table": "workItems", "id": id, "fields": {"order": 10}}
    ]}))?;
    state
        .realtime
        .committers
        .mutate(&db, None, patch, PrincipalCtx::bypass())
        .await?;

    match rx.try_recv_msg().expect("update after the filter change") {
        ServerMessage::QueryUpdate { result, .. } => assert_eq!(result, serde_json::json!(0)),
        other => panic!("expected QueryUpdate, got {other:?}"),
    }
    Ok(())
}
