//! A quiesce that lands after work is claimed releases the claim, so the work
//! runs once after release instead of failing.

use crate::common::{TestDb, spawn_app, test_state};
use crate::quiesce_schema_test::{mint, pushed_db};
use rtdb_server::ddl::pg_schema;
use rtdb_server::{db, scheduler};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

const HOUR_MS: i64 = 3_600_000;

fn insert_txn(name: &str) -> Value {
    json!({"steps": [{"op": "insert", "table": "items", "doc": {"name": name}}]})
}

struct Fixture {
    state: Arc<rtdb_server::AppState>,
    addr: SocketAddr,
    db: TestDb,
    token: String,
}

impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let state = test_state().await;
        let addr = spawn_app(state.clone()).await;
        let db = pushed_db(&state, addr).await?;
        let token = mint(addr, json!({"db": db, "name": "all"})).await?;
        let f = Fixture {
            state,
            addr,
            db,
            token,
        };
        // A job far in the future starts the database's scheduler.
        f.api(
            "/api/schedule",
            json!({"db": f.db, "when": {"type": "afterMs", "ms": HOUR_MS},
                   "txn": insert_txn("never")}),
        )
        .await?;
        Ok(f)
    }

    async fn api(&self, path: &str, body: Value) -> anyhow::Result<Value> {
        let request = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .bearer_auth(&self.token)
            .json(&body)
            .send();
        let resp = tokio::time::timeout(Duration::from_secs(30), request).await??;
        let status = resp.status();
        let body: Value = resp.json().await?;
        anyhow::ensure!(status == 200, "{path}: {status} {body}");
        Ok(body)
    }

    async fn execute(&self, sql: String) -> anyhow::Result<()> {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&self.state.pool)
            .await?;
        Ok(())
    }

    /// The first update of `table` matching `when` moves the admission fence as
    /// a quiesce does, inside the updating transaction. `quiesced = false`
    /// stands for a quiesce already released by the time the write runs.
    async fn quiesce_on(&self, table: &str, when: &str, quiesced: bool) -> anyhow::Result<()> {
        let (schema, db) = (pg_schema(&self.db), &self.db);
        self.execute(format!(
            "CREATE TABLE \"{schema}\".fenced (at int);
             CREATE FUNCTION \"{schema}\".fence() RETURNS trigger LANGUAGE plpgsql AS $$
             DECLARE epoch bigint;
             BEGIN
               IF NOT EXISTS (SELECT 1 FROM \"{schema}\".fenced) THEN
                 INSERT INTO \"{schema}\".fenced VALUES (1);
                 UPDATE rtdb_auth.bootstrap_meta SET value = (value::bigint + 1)::text
                   WHERE key = 'rtdb_admission_epoch' RETURNING value::bigint INTO epoch;
                 UPDATE rtdb_auth.databases SET quiesced = {quiesced},
                   quiesce_generation = quiesce_generation + 1, admission_fence_epoch = epoch
                   WHERE name = '{db}';
               END IF;
               RETURN NEW;
             END $$;
             CREATE TRIGGER fence AFTER UPDATE ON \"{schema}\".{table}
               FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION \"{schema}\".fence()"
        ))
        .await
    }

    async fn release(&self) -> anyhow::Result<()> {
        let (quiesced, generation) = db::quiesce_admission(&self.state.pool, &self.db).await?;
        assert!(quiesced);
        assert!(db::clear_quiesce(&self.state.pool, &self.db, generation).await?);
        Ok(())
    }

    /// The row `id` of `table`, or null once it is gone.
    async fn row(&self, table: &str, id: &str) -> anyhow::Result<Value> {
        let row: Option<Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT to_jsonb(t) FROM \"{}\".{table} t WHERE id = $1",
            pg_schema(&self.db)
        )))
        .bind(id)
        .fetch_optional(&self.state.pool)
        .await?;
        Ok(row.unwrap_or(Value::Null))
    }

    async fn wait(
        &self,
        table: &str,
        id: &str,
        done: impl Fn(&Value) -> bool,
    ) -> anyhow::Result<Value> {
        let mut row = Value::Null;
        for _ in 0..300 {
            row = self.row(table, id).await?;
            if done(&row) {
                return Ok(row);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("timed out on {table} {id}: {row}")
    }

    /// Waits for the claim to have been taken and given back.
    async fn wait_released(&self, table: &str, id: &str) -> anyhow::Result<Value> {
        for _ in 0..300 {
            let fired: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT count(*) FROM \"{}\".fenced",
                pg_schema(&self.db)
            )))
            .fetch_one(&self.state.pool)
            .await?;
            if fired > 0 {
                return self.wait(table, id, |row| row["status"] != "running").await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("{table} {id} was never claimed")
    }

    async fn items(&self, name: &str) -> anyhow::Result<i64> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM \"{}\".\"t_items\" WHERE doc->>'name' = $1",
            pg_schema(&self.db)
        )))
        .bind(name)
        .fetch_one(&self.state.pool)
        .await?)
    }

    async fn schedule_once(&self) -> anyhow::Result<String> {
        let body = self
            .api(
                "/api/schedule",
                json!({"db": self.db, "when": {"type": "afterMs", "ms": 0},
                       "txn": insert_txn("job")}),
            )
            .await?;
        Ok(body["id"].as_str().unwrap_or_default().to_string())
    }
}

#[tokio::test]
async fn claimed_one_shot_runs_once_after_release() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    f.quiesce_on("scheduled_txns", "NEW.status = 'running'", true)
        .await?;
    let id = f.schedule_once().await?;
    let row = f.wait_released("scheduled_txns", &id).await?;
    assert_eq!(row["status"], "pending", "{row}");
    assert_eq!(row["last_error"], Value::Null, "{row}");
    assert_eq!(f.items("job").await?, 0);
    // The row stays due, so a refused claim must not spin.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let refused = scheduler::test_scheduler_trace(&f.db)
        .iter()
        .filter(|event| event.starts_with("claim_error"))
        .count();
    assert!(refused <= 2, "{refused} refused claims in 500 ms");
    f.release().await?;
    f.wait("scheduled_txns", &id, Value::is_null).await?;
    assert_eq!(f.items("job").await?, 1);
    Ok(())
}

#[tokio::test]
async fn claimed_one_shot_with_a_stale_epoch_runs_once() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    f.quiesce_on("scheduled_txns", "NEW.status = 'running'", false)
        .await?;
    let id = f.schedule_once().await?;
    let row = f
        .wait("scheduled_txns", &id, |row| {
            row.is_null() || row["status"] == "error"
        })
        .await?;
    assert_eq!(row, Value::Null);
    assert_eq!(f.items("job").await?, 1);
    Ok(())
}

#[tokio::test]
async fn claimed_recurring_job_keeps_its_fire() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    f.quiesce_on("scheduled_txns", "NEW.status = 'running'", true)
        .await?;
    let due = db::now_ms() - 5 * HOUR_MS / 2;
    let txn = serde_json::from_value(insert_txn("job"))?;
    let id = scheduler::insert(
        &f.state.pool,
        &f.db,
        "interval",
        due,
        &txn,
        None,
        Some(HOUR_MS),
        None,
        false,
        None,
        None,
    )
    .await?;
    let row = f.wait_released("scheduled_txns", &id).await?;
    assert_eq!(row["status"], "pending", "{row}");
    assert_eq!(row["due_at"], due, "{row}");
    assert_eq!(row["last_error"], Value::Null, "{row}");
    assert_eq!(row["fired_count"], 0, "{row}");
    assert_eq!(row["missed_count"], 0, "{row}");
    f.release().await?;
    let row = f
        .wait("scheduled_txns", &id, |row| row["fired_count"] == 1)
        .await?;
    assert_eq!(row["missed_count"], 2, "{row}");
    assert_eq!(f.items("job").await?, 1);
    Ok(())
}

#[tokio::test]
async fn workflow_quiesced_at_a_later_step_resumes_there() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    f.quiesce_on(
        "workflows",
        "NEW.current_step = 1 AND OLD.current_step = 0",
        true,
    )
    .await?;
    let step = |name: &str| json!({"txn": insert_txn(name), "retry": {"maxAttempts": 1}});
    let body = f
        .api(
            "/api/workflows",
            json!({"db": f.db, "spec": {"name": "w", "steps": [step("first"), step("second")]}}),
        )
        .await?;
    let id = body["id"].as_str().unwrap_or_default();
    let row = f.wait_released("workflows", id).await?;
    assert_eq!(row["status"], "pending", "{row}");
    assert_eq!(row["current_step"], 1, "{row}");
    assert_eq!(row["attempts"], 0, "{row}");
    assert_eq!(row["last_error"], Value::Null, "{row}");
    assert_eq!(f.items("second").await?, 0);
    f.release().await?;
    f.wait("workflows", id, |row| row["status"] == "success")
        .await?;
    assert_eq!(f.items("first").await?, 1);
    assert_eq!(f.items("second").await?, 1);
    Ok(())
}
