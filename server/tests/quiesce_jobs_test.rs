//! A quiesced database takes no new scheduled or workflow work and no state
//! changes to it, while work claimed before the quiesce can still complete.

use crate::common::{
    TestDb, admin_delete, admin_post, connect_and_bootstrap, spawn_app, test_config, test_state,
};
use crate::quiesce_schema_test::{
    assert_ok, assert_read_only, empty_db, mint, pushed_db, quiesce_while_queued,
};
use rtdb_server::db;
use rtdb_server::ddl::pg_schema;
use rtdb_server::error::ErrorCode;
use rtdb_server::{scheduler, workflows};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::Duration;

fn insert_txn() -> Value {
    json!({"steps": [{"op": "insert", "table": "items", "doc": {"name": "job"}}]})
}

struct Fixture {
    addr: SocketAddr,
    db: TestDb,
    token: String,
    /// A pending job, a paused job and an externally claimed one.
    pending: String,
    paused: String,
    claimed: (String, i64),
    /// A run waiting for the signal `go`.
    run: String,
}

impl Fixture {
    /// A user-plane call with the machine token.
    async fn api(&self, path: &str, body: Value) -> anyhow::Result<(u16, Value)> {
        let request = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .bearer_auth(&self.token)
            .json(&body)
            .send();
        let resp = tokio::time::timeout(Duration::from_secs(30), request).await??;
        Ok((resp.status().as_u16(), resp.json().await?))
    }

    async fn admin(&self, path: &str, body: Value) -> anyhow::Result<(u16, Value)> {
        let path = format!("/admin/db/{}/{path}", self.db);
        let resp = admin_post(self.addr, &path, body).await;
        Ok((resp.status().as_u16(), resp.json().await?))
    }

    fn schedule(&self, external: bool) -> Value {
        json!({"db": self.db, "external": external,
               "when": {"type": "afterMs", "ms": if external { 0 } else { 600_000 }},
               "txn": insert_txn()})
    }

    fn workflow(&self) -> Value {
        json!({"db": self.db, "spec": {"name": "w", "steps": [
            {"awaitSignal": {"name": "go"}}]}})
    }

    async fn rows(&self, pool: &sqlx::PgPool) -> anyhow::Result<Value> {
        let schema = pg_schema(&self.db);
        let mut out = Vec::new();
        for table in ["scheduled_txns", "workflows"] {
            out.push(
                sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(format!(
                    "SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY t.id), '[]') \
                     FROM \"{schema}\".{table} t"
                )))
                .fetch_one(pool)
                .await?,
            );
        }
        Ok(Value::Array(out))
    }
}

fn id_of((status, body): (u16, Value)) -> anyhow::Result<String> {
    assert_eq!(status, 200, "{body}");
    body["id"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("no id in {body}"))
}

async fn fixture(state: &std::sync::Arc<rtdb_server::AppState>) -> anyhow::Result<Fixture> {
    let addr = spawn_app(state.clone()).await;
    let db = pushed_db(state, addr).await?;
    let token = mint(addr, json!({"db": db, "name": "all"})).await?;
    let mut f = Fixture {
        addr,
        db,
        token,
        pending: String::new(),
        paused: String::new(),
        claimed: (String::new(), 0),
        run: String::new(),
    };
    f.pending = id_of(f.api("/api/schedule", f.schedule(false)).await?)?;
    f.paused = id_of(f.api("/api/schedule", f.schedule(false)).await?)?;
    assert_ok(
        &f.api(
            &format!("/api/schedule/{}/pause", f.paused),
            json!({"db": f.db}),
        )
        .await?,
    );
    id_of(f.api("/api/schedule", f.schedule(true)).await?)?;
    let claim = f.api("/api/schedule/claim", json!({"db": f.db})).await?;
    assert_ok(&claim);
    let job = &claim.1["jobs"][0];
    f.claimed = match (job["id"].as_str(), job["leaseGeneration"].as_i64()) {
        (Some(id), Some(lease)) => (id.to_string(), lease),
        _ => anyhow::bail!("no claimed job in {}", claim.1),
    };
    // One more external job, due and unclaimed.
    id_of(f.api("/api/schedule", f.schedule(true)).await?)?;
    f.run = id_of(f.api("/api/workflows", f.workflow()).await?)?;
    let mut waiting = false;
    for _ in 0..200 {
        let status = workflows::status_of(&state.pool, &f.db, &f.run).await?;
        waiting = format!("{status:?}").contains("Waiting");
        if waiting {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(waiting, "the run never parked on its signal");
    Ok(f)
}

/// Quiesces, runs one operation and asserts it was refused and changed no row.
macro_rules! refused {
    ($name:ident, |$f:ident| $call:expr) => {
        #[tokio::test]
        async fn $name() -> anyhow::Result<()> {
            let state = test_state().await;
            let $f = fixture(&state).await?;
            let generation = state.realtime.committers.quiesce(&$f.db).await?;
            let before = $f.rows(&state.pool).await?;
            assert_read_only(&$call);
            assert_eq!($f.rows(&state.pool).await?, before);
            state
                .realtime
                .committers
                .unquiesce(&$f.db, generation)
                .await?;
            assert_ok(&$call);
            Ok(())
        }
    };
}

refused!(quiesced_refuses_schedule_create, |f| f
    .api("/api/schedule", f.schedule(false))
    .await?);
refused!(quiesced_refuses_admin_schedule_create, |f| f
    .admin("schedules", f.schedule(false))
    .await?);
refused!(quiesced_refuses_schedule_cancel, |f| f
    .api(
        &format!("/api/schedule/{}/cancel", f.pending),
        json!({"db": f.db})
    )
    .await?);
refused!(quiesced_refuses_schedule_pause, |f| f
    .api(
        &format!("/api/schedule/{}/pause", f.pending),
        json!({"db": f.db})
    )
    .await?);
refused!(quiesced_refuses_schedule_resume, |f| f
    .api(
        &format!("/api/schedule/{}/resume", f.paused),
        json!({"db": f.db})
    )
    .await?);
refused!(quiesced_refuses_admin_schedule_cancel, |f| f
    .admin(&format!("schedules/{}/cancel", f.pending), json!({}))
    .await?);
refused!(quiesced_refuses_external_claim, |f| f
    .api("/api/schedule/claim", json!({"db": f.db}))
    .await?);
refused!(quiesced_refuses_workflow_start, |f| f
    .api("/api/workflows", f.workflow())
    .await?);
refused!(quiesced_refuses_workflow_cancel, |f| f
    .api(
        &format!("/api/workflows/{}/cancel", f.run),
        json!({"db": f.db})
    )
    .await?);
refused!(quiesced_refuses_workflow_signal, |f| f
    .api(
        &format!("/api/workflows/{}/signal", f.run),
        json!({"db": f.db, "name": "go"}),
    )
    .await?);
refused!(quiesced_refuses_admin_workflow_signal, |f| f
    .admin(
        &format!("workflows/{}/signal?name=go", f.run),
        json!({"name": "go"})
    )
    .await?);
refused!(quiesced_refuses_workflow_delete, |f| {
    let path = format!("/admin/db/{}/workflows/{}", f.db, f.run);
    let resp = admin_delete(f.addr, &path).await;
    (resp.status().as_u16(), resp.json::<Value>().await?)
});

#[tokio::test]
async fn quiesced_accepts_completion_of_claimed_work() -> anyhow::Result<()> {
    let state = test_state().await;
    let f = fixture(&state).await?;
    let generation = state.realtime.committers.quiesce(&f.db).await?;
    let (id, lease) = &f.claimed;
    assert_ok(
        &f.api(
            &format!("/api/schedule/{id}/complete"),
            json!({"db": f.db, "lease": lease}),
        )
        .await?,
    );
    let left: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{}\".scheduled_txns WHERE id = $1",
        pg_schema(&f.db)
    )))
    .bind(id)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(left, 0);
    state
        .realtime
        .committers
        .unquiesce(&f.db, generation)
        .await?;
    Ok(())
}

#[tokio::test]
async fn quiesced_accepts_a_retry_but_leases_it_to_nobody() -> anyhow::Result<()> {
    let state = test_state().await;
    let f = fixture(&state).await?;
    let generation = state.realtime.committers.quiesce(&f.db).await?;
    let (id, lease) = &f.claimed;
    assert_ok(
        &f.api(
            &format!("/api/schedule/{id}/retry"),
            json!({"db": f.db, "lease": lease, "delayMs": 0}),
        )
        .await?,
    );
    assert_read_only(&f.api("/api/schedule/claim", json!({"db": f.db})).await?);
    state
        .realtime
        .committers
        .unquiesce(&f.db, generation)
        .await?;
    Ok(())
}

/// No app is spawned, so the only waiter on the quiesce key is the call.
#[tokio::test]
async fn quiesce_between_admission_and_commit_refuses_job_changes() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = empty_db(&state).await?;
    let app = state.pool.clone();
    scheduler::ensure_table(&app, &db).await?;
    workflows::ensure_table(&app, &db).await?;
    let txn: rtdb_server::dsl::Transaction = serde_json::from_value(json!({"steps": []}))?;
    let spec: rtdb_server::protocol::WorkflowSpec =
        serde_json::from_value(json!({"name": "w", "steps": [{"awaitSignal": {"name": "go"}}]}))?;
    let pending = scheduler::insert(
        &app,
        &db,
        "oneshot",
        i64::MAX,
        &txn,
        None,
        None,
        None,
        false,
        None,
        None,
    )
    .await?;
    let paused = scheduler::insert(
        &app,
        &db,
        "oneshot",
        i64::MAX,
        &txn,
        None,
        None,
        None,
        false,
        None,
        None,
    )
    .await?;
    scheduler::set_paused(&app, &db, &paused, true).await?;
    scheduler::insert(
        &app, &db, "oneshot", 1, &txn, None, None, None, true, None, None,
    )
    .await?;
    let run = workflows::insert(&app, &db, &spec, None).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".workflows SET status = 'waiting', wait_name = 'go'",
        pg_schema(&db)
    )))
    .execute(&app)
    .await?;
    let pool = connect_and_bootstrap(&test_config().database_url).await?;
    let schema = pg_schema(&db);
    let rows = || async {
        sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(format!(
            "SELECT jsonb_build_array(\
             (SELECT jsonb_agg(to_jsonb(t) ORDER BY t.id) FROM \"{schema}\".scheduled_txns t), \
             (SELECT jsonb_agg(to_jsonb(t) ORDER BY t.id) FROM \"{schema}\".workflows t))"
        )))
        .fetch_one(&pool)
        .await
    };

    let mut failed = Vec::new();
    for operation in [
        "create", "cancel", "pause", "resume", "claim", "start", "stop", "signal", "delete",
    ] {
        let before = rows().await?;
        let (app, name) = (app.clone(), db.to_string());
        let (pending, paused, run) = (pending.clone(), paused.clone(), run.clone());
        let (txn, spec) = (txn.clone(), spec.clone());
        let call = async move {
            match operation {
                "create" => scheduler::insert(
                    &app, &name, "oneshot", 1, &txn, None, None, None, false, None, None,
                )
                .await
                .map(|_| ()),
                "cancel" => scheduler::cancel(&app, &name, &pending).await.map(|_| ()),
                "pause" => scheduler::set_paused(&app, &name, &pending, true)
                    .await
                    .map(|_| ()),
                "resume" => scheduler::set_paused(&app, &name, &paused, false)
                    .await
                    .map(|_| ()),
                "claim" => scheduler::claim_external(&app, &name, i64::MAX, 1, 1000, None)
                    .await
                    .map(|_| ()),
                "start" => workflows::insert(&app, &name, &spec, None)
                    .await
                    .map(|_| ()),
                "stop" => workflows::cancel(&app, &name, &run).await.map(|_| ()),
                "signal" => workflows::deliver_signal(&app, &name, &run, "go", None)
                    .await
                    .map(|_| ()),
                _ => workflows::delete(&app, &name, &run).await.map(|_| ()),
            }
        };
        match quiesce_while_queued(&pool, &db, call).await {
            Ok((result, generation)) => {
                let code = result.err().map(|err| err.code);
                if code != Some(ErrorCode::ReadOnly) {
                    failed.push(format!("{operation}: {code:?}"));
                }
                if rows().await? != before {
                    failed.push(format!("{operation}: rows changed"));
                }
                assert!(db::clear_quiesce(&pool, &db, generation).await?);
            }
            Err(err) => failed.push(format!("{operation}: {err}")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    Ok(())
}
