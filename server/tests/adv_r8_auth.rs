//! Adversarial round 8, token authorization and scheduling (RT-600..RT-609).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::common::{
    TestDb, admin_post, mint_user_session, spawn_app, test_state, wait_until, wrap_test_db,
};
use reqwest::StatusCode;
use rtdb_server::protocol::ScheduleStatus;
use rtdb_server::{scheduler, workflows};
use serde_json::{Value, json};

struct H {
    addr: SocketAddr,
    state: Arc<rtdb_server::AppState>,
    db: String,
    _db: TestDb,
}

async fn split(resp: reqwest::Response) -> (StatusCode, Value) {
    let status = resp.status();
    (status, resp.json().await.unwrap_or(Value::Null))
}

fn string() -> Value {
    json!({ "type": "string" })
}

/// `events` carries the ruled field, `other` does not.
fn plain_schema() -> Value {
    json!({ "tables": {
        "events": { "fields": { "kind": string() } },
        "other": { "fields": { "title": string() } }
    } })
}

fn rules() -> Value {
    json!({ "events": { "field": "kind", "values": ["ok"] } })
}

fn insert_step(table: &str, doc: Value) -> Value {
    json!({ "op": "insert", "table": table, "doc": doc })
}

async fn harness(schema: Value) -> H {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = format!("t{}", uuid::Uuid::now_v7().simple());
    let guard = wrap_test_db(db.clone());
    let resp = admin_post(addr, "/admin/create-db", json!({ "name": db })).await;
    assert_eq!(resp.status(), StatusCode::OK, "create-db");
    let h = H {
        addr,
        state,
        db,
        _db: guard,
    };
    h.push(schema).await;
    h
}

impl H {
    async fn push(&self, schema: Value) {
        let (status, body) = split(
            admin_post(
                self.addr,
                "/admin/push-schema",
                json!({ "db": self.db, "schema": schema }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "push-schema: {body}");
    }

    /// Returns `(tokenId, token)`.
    async fn mint(&self, extra: Value) -> (String, String) {
        let mut body = extra;
        body["db"] = json!(self.db);
        body["name"] = json!("t");
        let (status, body) = split(admin_post(self.addr, "/admin/mint-token", body).await).await;
        assert_eq!(status, StatusCode::OK, "mint: {body}");
        let text = |key: &str| body[key].as_str().expect(key).to_string();
        (text("tokenId"), text("token"))
    }

    async fn patch_token(&self, id: &str, body: Value) {
        let resp = reqwest::Client::new()
            .patch(format!("http://{}/admin/token/{id}", self.addr))
            .bearer_auth("test-admin-key")
            .json(&body)
            .send()
            .await
            .expect("patch");
        assert_eq!(resp.status(), StatusCode::OK, "patch token");
    }

    async fn revoke(&self, id: &str) {
        let resp = admin_post(self.addr, "/admin/revoke-token", json!({ "tokenId": id })).await;
        assert_eq!(resp.status(), StatusCode::OK, "revoke");
    }

    async fn api(&self, path: &str, token: &str, mut body: Value) -> (StatusCode, Value) {
        body["db"] = json!(self.db);
        let resp = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .expect("send");
        split(resp).await
    }

    async fn mutate(&self, token: &str, steps: Value) -> (StatusCode, Value) {
        self.api("/api/mutate", token, json!({ "txn": { "steps": steps } }))
            .await
    }

    /// Admin-bypass write; returns the first step's result.
    async fn seed(&self, step: Value) -> Value {
        let (status, body) = split(
            admin_post(
                self.addr,
                &format!("/admin/db/{}/mutate", self.db),
                json!({ "txn": { "steps": [step] } }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "seed: {body}");
        body["results"][0].clone()
    }

    async fn docs(&self, table: &str) -> Vec<Value> {
        let (status, body) = split(
            admin_post(
                self.addr,
                &format!("/admin/db/{}/query", self.db),
                json!({ "query": { "table": table } }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "query: {body}");
        body["result"].as_array().expect("docs").clone()
    }
}

/// RT-600: a rule left behind by an earlier table rename closes the token's
/// writes on the tables that carry the ruled field, and nothing else.
#[tokio::test]
async fn an_orphaned_insert_rule_fails_closed() {
    let h = harness(json!({ "tables": {
        "events": { "fields": { "kind": string() } },
        "events2": { "fields": { "kind": string() } },
        "other": { "fields": { "title": string() } }
    } }))
    .await;
    let (id, token) = h
        .mint(json!({ "tables": ["events", "events2", "other"], "insertValues": rules() }))
        .await;
    // The row an earlier renameTable produced: the allowlist moved, the rule did not.
    sqlx::query("UPDATE rtdb_auth.machine_tokens SET tables = $2 WHERE id = $1")
        .bind(&id)
        .bind(vec!["events2".to_string(), "other".to_string()])
        .execute(&h.state.pool)
        .await
        .expect("orphan the rule");

    for kind in ["forbidden", "ok"] {
        let (status, body) = h
            .mutate(
                &token,
                json!([insert_step("events2", json!({ "kind": kind }))]),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    }
    let (status, body) = h
        .mutate(
            &token,
            json!([insert_step("other", json!({ "title": "t" }))]),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h
        .api(
            "/api/query",
            &token,
            json!({ "query": { "table": "events2" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

fn owned(extra: Value) -> Value {
    let mut fields = json!({ "title": string(), "owner": string() });
    for (name, ty) in extra.as_object().expect("fields") {
        fields[name] = ty.clone();
    }
    json!({ "fields": fields, "ownerField": "owner" })
}

/// RT-601: bulk delete refuses an owner-scoped token on a table without an
/// `ownerField`, like every other route.
#[tokio::test]
async fn scoped_bulk_delete_is_refused_on_an_ownerless_table() {
    let h = harness(json!({ "tables": {
        "open": { "fields": { "a": string() } },
        "notes": owned(json!({}))
    } }))
    .await;
    h.seed(insert_step("open", json!({ "a": "x" }))).await;
    let (_, scoped) = h
        .mint(json!({ "tables": ["open", "notes"], "owner": "alice" }))
        .await;
    let (status, body) = h
        .api(
            "/api/bulk/delete",
            &scoped,
            json!({ "table": "open", "filter": { "op": "exists", "field": "a" } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(h.docs("open").await.len(), 1);
}

/// RT-601: a scoped token's bulk delete cascades only into its own rows.
#[tokio::test]
async fn scoped_bulk_delete_cascade_skips_other_owners_rows() {
    let parent = json!({ "type": "optional",
        "inner": { "type": "id", "table": "parents", "onDelete": "cascade" } });
    let mut children = owned(json!({ "parent": parent }));
    children["indexes"] = json!([{ "name": "by_parent", "fields": ["parent"] }]);
    let h = harness(json!({ "tables": {
        "parents": owned(json!({})),
        "children": children
    } }))
    .await;
    let parent = h
        .seed(insert_step(
            "parents",
            json!({ "title": "p", "owner": "alice" }),
        ))
        .await["id"]
        .clone();
    for owner in ["alice", "bob"] {
        h.seed(insert_step(
            "children",
            json!({ "title": owner, "owner": owner, "parent": parent }),
        ))
        .await;
    }
    let (_, scoped) = h
        .mint(json!({ "tables": ["parents", "children"], "owner": "alice" }))
        .await;
    let (status, body) = h
        .api(
            "/api/bulk/delete",
            &scoped,
            json!({ "table": "parents", "filter": { "op": "eq", "field": "title", "value": "p" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        wait_until(Duration::from_secs(10), || async {
            h.docs("parents").await.is_empty()
        })
        .await
    );
    let left: Vec<Value> = h.docs("children").await;
    let owners: Vec<&str> = left.iter().filter_map(|d| d["owner"].as_str()).collect();
    assert_eq!(owners, ["bob"]);
}

impl H {
    /// `(status, last_error, enqueuer_token)` of one scheduled job.
    async fn job(&self, id: &str) -> Option<(ScheduleStatus, Option<String>, Option<String>)> {
        scheduler::list_admin_rows(&self.state.pool, &self.db, None)
            .await
            .expect("list jobs")
            .into_iter()
            .find(|row| row.info.id == id)
            .map(|row| (row.info.status, row.info.last_error, row.enqueuer_token))
    }

    async fn job_ids(&self) -> Vec<String> {
        scheduler::list_admin_rows(&self.state.pool, &self.db, None)
            .await
            .expect("list jobs")
            .into_iter()
            .map(|row| row.info.id)
            .collect()
    }

    async fn run(&self, id: &str) -> Value {
        let runs = workflows::list(&self.state.pool, &self.db, None, 100)
            .await
            .expect("list runs");
        let run = runs.into_iter().find(|run| run.id == id).expect("run");
        serde_json::to_value(run).expect("run json")
    }

    async fn run_reaches(&self, id: &str, status: &str) -> bool {
        wait_until(Duration::from_secs(15), || async {
            self.run(id).await["status"] == json!(status)
        })
        .await
    }

    async fn job_errors(&self, id: &str) -> bool {
        wait_until(Duration::from_secs(15), || async {
            matches!(self.job(id).await, Some((ScheduleStatus::Error, ..)))
        })
        .await
    }

    /// Schedules `steps` with `token`; returns the job id.
    async fn schedule(&self, token: &str, when: Value, steps: Value) -> String {
        let (status, body) = self
            .api(
                "/api/schedule",
                token,
                json!({ "when": when, "txn": { "steps": steps } }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "schedule: {body}");
        body["id"].as_str().expect("id").to_string()
    }

    async fn start(&self, token: &str, steps: Value) -> String {
        let (status, body) = self
            .api(
                "/api/workflows",
                token,
                json!({ "spec": { "name": "w", "steps": steps } }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "start: {body}");
        body["id"].as_str().expect("id").to_string()
    }
}

fn after(ms: u64) -> Value {
    json!({ "type": "afterMs", "ms": ms })
}

fn txn_of(steps: Value) -> Value {
    json!({ "txn": { "steps": steps } })
}

/// A far-future job and a sleeping run on `other`, enqueued by an unrestricted
/// token.
async fn targets(h: &H) -> (String, String) {
    let (_, owner) = h.mint(json!({})).await;
    let step = json!([insert_step("other", json!({ "title": "t" }))]);
    let job = h.schedule(&owner, after(3_600_000), step.clone()).await;
    let mut sleeping = txn_of(step);
    sleeping["sleepBeforeMs"] = json!(3_600_000);
    let run = h.start(&owner, json!([sleeping])).await;
    (job, run)
}

fn cancels(job: &str, run: &str) -> [Value; 2] {
    [
        json!({ "op": "cancelSchedule", "id": job }),
        json!({ "op": "cancelWorkflow", "id": run }),
    ]
}

async fn assert_untouched(h: &H, job: &str, run: &str) {
    assert!(h.job(job).await.is_some(), "job was cancelled");
    assert_eq!(
        h.run(run).await["status"],
        json!("pending"),
        "run was cancelled"
    );
}

/// Nests `cancel` in a job and in a workflow, waits for both, and returns.
async fn fire_nested(h: &H, token: &str, cancel: &Value) {
    let nested = h.schedule(token, after(0), json!([cancel])).await;
    let run = h.start(token, json!([txn_of(json!([cancel]))])).await;
    assert!(
        wait_until(Duration::from_secs(15), || async {
            let job_settled = !matches!(
                h.job(&nested).await,
                Some((ScheduleStatus::Pending | ScheduleStatus::Running, ..))
            );
            let status = h.run(&run).await["status"].clone();
            job_settled && (status == json!("success") || status == json!("failed"))
        })
        .await,
        "nested work did not settle"
    );
}

/// RT-602: the cancel steps apply the same creator check as the cancel routes.
#[tokio::test]
async fn a_user_cannot_cancel_others_work_with_a_step() {
    let h = harness(plain_schema()).await;
    let (job, run) = targets(&h).await;
    let email = format!("{}@example.com", h.db);
    let resp = admin_post(
        h.addr,
        "/admin/allowlist",
        json!({ "db": h.db, "email": email, "action": "add" }),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let user = mint_user_session(&h.state.pool, &format!("u-{}", h.db), &email).await;
    for cancel in cancels(&job, &run) {
        let (status, body) = h.mutate(&user, json!([cancel])).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        fire_nested(&h, &user, &cancel).await;
    }
    assert_untouched(&h, &job, &run).await;

    // The creator still cancels their own work, and an unknown id is a no-op.
    let step = json!([insert_step("other", json!({ "title": "mine" }))]);
    let mine = h.schedule(&user, after(3_600_000), step).await;
    let (status, body) = h
        .mutate(&user, json!([{ "op": "cancelSchedule", "id": mine }]))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["results"][0]["cancelled"], json!(true), "{body}");
    let (status, body) = h
        .mutate(&user, json!([{ "op": "cancelSchedule", "id": mine }]))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["results"][0]["cancelled"], json!(false), "{body}");
}

/// RT-602: a table-scoped token cannot cancel out-of-scope work with a step,
/// directly or from a job or workflow it starts.
#[tokio::test]
async fn a_scoped_token_cannot_cancel_out_of_scope_work_with_a_step() {
    let h = harness(plain_schema()).await;
    let (job, run) = targets(&h).await;
    let (_, scoped) = h.mint(json!({ "tables": ["events"] })).await;
    for cancel in cancels(&job, &run) {
        let (status, body) = h.mutate(&scoped, json!([cancel])).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        fire_nested(&h, &scoped, &cancel).await;
    }
    assert_untouched(&h, &job, &run).await;
}

/// RT-603: a job scheduled by a fired job keeps the enqueuing token, so
/// revoking the token stops it too.
#[tokio::test]
async fn a_job_scheduled_by_a_fired_job_keeps_its_token() {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    let outer = h
        .schedule(
            &token,
            after(0),
            json!([{ "op": "schedule", "when": after(3_600_000),
                "txn": { "steps": [insert_step("events", json!({ "kind": "x" }))] } }]),
        )
        .await;
    assert!(
        wait_until(Duration::from_secs(15), || async {
            let ids = h.job_ids().await;
            ids.iter().any(|job| *job != outer)
        })
        .await,
        "outer job did not fire"
    );
    let inner = h.job_ids().await.into_iter().find(|job| *job != outer);
    let (.., enqueuer) = h.job(&inner.expect("inner")).await.expect("inner row");
    assert_eq!(enqueuer.as_deref(), Some(id.as_str()));
}

/// RT-604: an owner scope added after the enqueue stops the job.
#[tokio::test]
async fn an_owner_scope_added_later_stops_the_job() {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    let job = h
        .schedule(
            &token,
            after(1500),
            json!([insert_step("events", json!({ "kind": "x" }))]),
        )
        .await;
    h.patch_token(&id, json!({ "owner": "alice" })).await;
    assert!(h.job_errors(&job).await, "job: {:?}", h.job(&job).await);
    assert!(h.docs("events").await.is_empty());
}

fn two_step_run() -> Value {
    let first = txn_of(json!([insert_step("events", json!({ "kind": "one" }))]));
    let mut second = txn_of(json!([insert_step("events", json!({ "kind": "two" }))]));
    second["sleepBeforeMs"] = json!(2000);
    json!([first, second])
}

async fn kinds(h: &H) -> Vec<String> {
    h.docs("events")
        .await
        .iter()
        .filter_map(|d| d["kind"].as_str().map(str::to_string))
        .collect()
}

async fn assert_run_stops(change: &str) {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events", "other"] })).await;
    let run = h.start(&token, two_step_run()).await;
    assert!(
        wait_until(Duration::from_secs(10), || async {
            !kinds(&h).await.is_empty()
        })
        .await,
        "step 1 did not run"
    );
    match change {
        "revoke" => h.revoke(&id).await,
        "narrow" => h.patch_token(&id, json!({ "tables": ["other"] })).await,
        _ => h.patch_token(&id, json!({ "owner": "alice" })).await,
    }
    assert!(h.run_reaches(&run, "failed").await, "{}", h.run(&run).await);
    assert_eq!(kinds(&h).await, ["one"]);
}

/// RT-605: each workflow step re-checks the enqueuing token.
#[tokio::test]
async fn revoking_the_token_stops_its_workflow() {
    assert_run_stops("revoke").await;
}

#[tokio::test]
async fn narrowing_the_token_stops_its_workflow() {
    assert_run_stops("narrow").await;
}

#[tokio::test]
async fn owner_scoping_the_token_stops_its_workflow() {
    assert_run_stops("owner").await;
}

/// RT-605: the in-transaction start stores the token too.
#[tokio::test]
async fn a_workflow_started_by_a_step_is_rechecked() {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    let (status, body) = h
        .mutate(
            &token,
            json!([{ "op": "startWorkflow", "spec": { "name": "w", "steps": two_step_run() } }]),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let run = body["results"][0]["workflowId"]
        .as_str()
        .expect("id")
        .to_string();
    assert!(
        wait_until(Duration::from_secs(10), || async {
            !kinds(&h).await.is_empty()
        })
        .await,
        "step 1 did not run"
    );
    h.revoke(&id).await;
    assert!(h.run_reaches(&run, "failed").await, "{}", h.run(&run).await);
    assert_eq!(kinds(&h).await, ["one"]);
}

/// `events` (ruled) cascades from `reports`, which expires by `expiresAt`.
async fn assert_expiry_is_refused(soft_delete: bool) {
    let report = json!({ "type": "optional",
        "inner": { "type": "id", "table": "reports", "onDelete": "cascade" } });
    let h = harness(json!({ "tables": {
        "reports": {
            "fields": { "title": string(), "expiresAt": { "type": "number" } },
            "indexes": [{ "name": "by_expiry", "fields": ["expiresAt"] }],
            "ttl": { "field": "expiresAt", "defaultDurationMs": 3_600_000 },
            "softDelete": soft_delete
        },
        "events": {
            "fields": { "kind": string(), "report": report },
            "indexes": [{ "name": "by_report", "fields": ["report"] }]
        }
    } }))
    .await;
    let (_, token) = h
        .mint(json!({ "tables": ["reports", "events"], "insertValues": rules() }))
        .await;
    // The default expiry stamped on an ordinary insert stays allowed.
    let (status, body) = h
        .mutate(
            &token,
            json!([insert_step("reports", json!({ "title": "r" }))]),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let id = body["results"][0]["id"].clone();
    for step in [
        json!({ "op": "patch", "table": "reports", "id": id, "fields": { "expiresAt": 1 } }),
        json!({ "op": "replace", "table": "reports", "id": id,
            "doc": { "title": "r", "expiresAt": 1 } }),
        json!({ "op": "patchByQuery", "table": "reports",
            "filter": { "op": "eq", "field": "title", "value": "r" },
            "patch": { "expiresAt": 1 } }),
        json!({ "op": "adjustCounter", "table": "reports", "id": id,
            "field": "expiresAt", "delta": -1 }),
        insert_step("reports", json!({ "title": "s", "expiresAt": 1 })),
    ] {
        let (status, body) = h.mutate(&token, json!([step])).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{step}: {body}");
    }
    let (status, body) = h
        .mutate(
            &token,
            json!([{ "op": "patch", "table": "reports", "id": id, "fields": { "title": "t" } }]),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// RT-606: a ruled token cannot set an expiry that would delete ruled rows.
#[tokio::test]
async fn a_ruled_token_cannot_expire_rows_that_cascade_into_ruled_tables() {
    assert_expiry_is_refused(false).await;
}

/// RT-606: the reaper hard-deletes softDelete parents too.
#[tokio::test]
async fn a_soft_delete_parent_does_not_hide_the_ttl_cascade() {
    assert_expiry_is_refused(true).await;
}

/// RT-607: a ruled field that a later schema push makes server-written refuses
/// inserts.
#[tokio::test]
async fn a_rule_on_a_field_that_became_computed_refuses_inserts() {
    let fields = json!({ "kind": string(), "actor": string() });
    let h = harness(json!({ "tables": { "events": { "fields": fields } } })).await;
    let (_, token) = h
        .mint(json!({ "tables": ["events"], "insertValues": rules() }))
        .await;
    h.push(json!({ "tables": { "events": { "fields": fields,
        "computed": { "kind": { "op": "field", "field": "actor" } } } } }))
        .await;
    let (status, body) = h
        .mutate(
            &token,
            json!([insert_step(
                "events",
                json!({ "kind": "ok", "actor": "forbidden" })
            )]),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(h.docs("events").await.is_empty());
}

/// RT-607: server-stamped fields cannot carry a rule.
#[tokio::test]
async fn a_rule_on_a_stamped_field_is_refused_at_mint() {
    let h = harness(json!({ "tables": { "events": {
        "fields": { "seq": { "type": "int64" }, "at": { "type": "number" } },
        "autoIncrementField": "seq",
        "updatedAtField": "at"
    } } }))
    .await;
    for field in ["seq", "at"] {
        let (status, body) = split(
            admin_post(
                h.addr,
                "/admin/mint-token",
                json!({ "db": h.db, "name": "t", "tables": ["events"],
                    "insertValues": { "events": { "field": field, "values": ["1"] } } }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {body}");
    }
    // PATCH applies the same check.
    let (token_id, _) = h.mint(json!({ "tables": ["events"] })).await;
    let resp = reqwest::Client::new()
        .patch(format!("http://{}/admin/token/{token_id}", h.addr))
        .bearer_auth("test-admin-key")
        .json(&json!({ "insertValues": { "events": { "field": "seq", "values": ["1"] } } }))
        .send()
        .await
        .expect("patch");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// RT-608: a ruled token is not handed an external job it could not finalize.
#[tokio::test]
async fn a_ruled_token_does_not_claim_a_job_it_cannot_finalize() {
    let h = harness(plain_schema()).await;
    let resp = admin_post(
        h.addr,
        &format!("/admin/db/{}/schedules", h.db),
        json!({ "when": after(0), "external": true,
            "txn": { "steps": [insert_step("events", json!({ "kind": "forbidden" }))] } }),
    )
    .await;
    let (status, body) = split(resp).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, ruled) = h
        .mint(json!({ "tables": ["events"], "insertValues": rules() }))
        .await;
    let (status, body) = h.api("/api/schedule/claim", &ruled, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["jobs"], json!([]), "{body}");
    let (_, plain) = h.mint(json!({ "tables": ["events"] })).await;
    let (status, body) = h.api("/api/schedule/claim", &plain, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["jobs"].as_array().map(Vec::len), Some(1), "{body}");
}

async fn set_stored_rules(h: &H, token_id: &str, rules: Option<Value>) {
    sqlx::query("UPDATE rtdb_auth.machine_tokens SET insert_values = $2 WHERE id = $1")
        .bind(token_id)
        .bind(rules)
        .execute(&h.state.pool)
        .await
        .expect("set stored rules");
}

/// RT-609: a failed token re-check leaves the job pending with a `last_error`,
/// and it fires once the fault clears.
#[tokio::test]
async fn a_failed_recheck_does_not_strand_the_job() {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    let job = h
        .schedule(
            &token,
            after(1000),
            json!([insert_step("events", json!({ "kind": "x" }))]),
        )
        .await;
    set_stored_rules(&h, &id, Some(json!({ "events": "bad" }))).await;
    assert!(
        wait_until(Duration::from_secs(15), || async {
            matches!(
                h.job(&job).await,
                Some((ScheduleStatus::Pending, Some(_), _))
            )
        })
        .await,
        "job: {:?}",
        h.job(&job).await
    );
    set_stored_rules(&h, &id, None).await;
    assert!(
        wait_until(Duration::from_secs(20), || async {
            h.docs("events").await.len() == 1
        })
        .await,
        "job: {:?}",
        h.job(&job).await
    );
}

/// Blocks or unblocks the release of a claimed row back to `pending`, standing
/// in for a database that cannot take the write.
async fn block_release(h: &H, table: &str, blocked: bool) {
    let schema = rtdb_server::ddl::pg_schema(&h.db);
    let statements = if blocked {
        vec![
            format!(
                "CREATE FUNCTION \"{schema}\".block_release() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN RAISE EXCEPTION 'release blocked'; END $$"
            ),
            format!(
                "CREATE TRIGGER block_release BEFORE UPDATE ON \"{schema}\".{table} FOR EACH ROW \
                 WHEN (OLD.status = 'running' AND NEW.status = 'pending') \
                 EXECUTE FUNCTION \"{schema}\".block_release()"
            ),
        ]
    } else {
        vec![format!(
            "DROP TRIGGER block_release ON \"{schema}\".{table}"
        )]
    };
    for statement in statements {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&h.state.pool)
            .await
            .expect("trigger");
    }
}

/// RT-609: the release itself is retried, so a job is not left `running` when
/// the fault also hits that write.
#[tokio::test]
async fn a_failed_release_of_a_job_is_retried() {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    let step = insert_step("events", json!({ "kind": "x" }));
    let job = h.schedule(&token, after(1000), json!([step])).await;
    block_release(&h, "scheduled_txns", true).await;
    set_stored_rules(&h, &id, Some(json!({ "events": "bad" }))).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    block_release(&h, "scheduled_txns", false).await;
    assert!(
        wait_until(Duration::from_secs(25), || async {
            matches!(h.job(&job).await, Some((ScheduleStatus::Pending, ..)))
        })
        .await,
        "job: {:?}",
        h.job(&job).await
    );
}

/// RT-609: the same for a workflow run.
#[tokio::test]
async fn a_failed_release_of_a_run_is_retried() {
    let h = harness(plain_schema()).await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    let mut step = txn_of(json!([insert_step("events", json!({ "kind": "x" }))]));
    step["sleepBeforeMs"] = json!(1000);
    let run = h.start(&token, json!([step])).await;
    block_release(&h, "workflows", true).await;
    set_stored_rules(&h, &id, Some(json!({ "events": "bad" }))).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    block_release(&h, "workflows", false).await;
    assert!(
        wait_until(Duration::from_secs(25), || async {
            h.run(&run).await["status"] == json!("pending")
        })
        .await,
        "{}",
        h.run(&run).await
    );
}

/// IMP-118: rules with no table list get a message about the missing list, not
/// one that asks for a single table to be added.
#[tokio::test]
async fn rules_without_a_table_list_are_refused_with_their_own_message() {
    let h = harness(plain_schema()).await;
    let want = json!(
        "insertValues needs an explicit tables list that names every ruled table: \
         null or [] (no restriction) cannot carry rules"
    );
    for tables in [None, Some(Value::Null), Some(json!([]))] {
        let mut body = json!({ "db": h.db, "name": "t", "insertValues": rules() });
        if let Some(tables) = &tables {
            body["tables"] = tables.clone();
        }
        let (status, body) = split(admin_post(h.addr, "/admin/mint-token", body).await).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{tables:?}: {body}");
        assert_eq!(body["message"], want, "{tables:?}");
    }
    let (ruled, _) = h
        .mint(json!({ "tables": ["events"], "insertValues": rules() }))
        .await;
    let (open, _) = h.mint(json!({})).await;
    for (id, patch) in [
        (&ruled, json!({ "tables": null })),
        (&ruled, json!({ "tables": [] })),
        (&open, json!({ "insertValues": rules() })),
    ] {
        let resp = reqwest::Client::new()
            .patch(format!("http://{}/admin/token/{id}", h.addr))
            .bearer_auth("test-admin-key")
            .json(&patch)
            .send()
            .await
            .expect("patch");
        let (status, body) = split(resp).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{patch}: {body}");
        assert_eq!(body["message"], want, "{patch}");
    }
}

/// IMP-098: a rule compares strings, so a field or value the schema can never
/// accept a string for is refused at mint and PATCH.
#[tokio::test]
async fn a_rule_no_string_value_can_satisfy_is_refused_at_mint_and_patch() {
    let number = || json!({ "type": "number" });
    let opt = |inner: Value| json!({ "type": "optional", "inner": inner });
    let union = |variants: Value| json!({ "type": "union", "variants": variants });
    let lit = |value: Value| json!({ "type": "literal", "value": value });
    let id = "0123456789abcdef0123456789abcdef";
    // (field, type, rule values)
    let refused = [
        ("num", number(), "5"),
        ("flag", json!({ "type": "boolean" }), "true"),
        ("nil", json!({ "type": "null" }), "null"),
        ("list", json!({ "type": "array", "element": string() }), "a"),
        ("obj", json!({ "type": "object", "fields": {} }), "a"),
        ("map", json!({ "type": "record", "value": string() }), "a"),
        ("vec", json!({ "type": "vector", "dimensions": 2 }), "a"),
        ("opt_num", opt(number()), "5"),
        (
            "num_or_null",
            union(json!([number(), { "type": "null" }])),
            "5",
        ),
        ("lit_num", lit(json!(5)), "5"),
        ("lit_str", lit(json!("a")), "b"),
        ("big_bad", json!({ "type": "int64" }), "007"),
        ("ref_bad", json!({ "type": "id", "table": "events" }), "a"),
        ("blob_bad", json!({ "type": "bytes" }), "!"),
    ];
    let accepted = [
        ("text", string(), "a"),
        ("big", json!({ "type": "int64" }), "7"),
        ("ref", json!({ "type": "id", "table": "events" }), id),
        ("blob", json!({ "type": "bytes" }), "YQ=="),
        ("free", json!({ "type": "any" }), "a"),
        ("opt_text", opt(string()), "a"),
        ("num_or_text", union(json!([number(), string()])), "a"),
        (
            "kind",
            union(json!([lit(json!("a")), lit(json!("b"))])),
            "b",
        ),
    ];
    let fields: serde_json::Map<String, Value> = refused
        .iter()
        .chain(&accepted)
        .map(|(field, ty, _)| (field.to_string(), ty.clone()))
        .collect();
    let h = harness(json!({ "tables": { "events": { "fields": fields } } })).await;
    let (token_id, _) = h.mint(json!({ "tables": ["events"] })).await;

    let try_rule = async |field: &str, value: &str| {
        let rules = json!({ "events": { "field": field, "values": [value] } });
        let minted = split(
            admin_post(
                h.addr,
                "/admin/mint-token",
                json!({ "db": h.db, "name": "t", "tables": ["events"], "insertValues": rules }),
            )
            .await,
        )
        .await;
        let patched = split(
            reqwest::Client::new()
                .patch(format!("http://{}/admin/token/{token_id}", h.addr))
                .bearer_auth("test-admin-key")
                .json(&json!({ "insertValues": rules }))
                .send()
                .await
                .expect("patch"),
        )
        .await;
        [minted, patched]
    };
    for (field, ty, value) in &refused {
        for (status, body) in try_rule(field, value).await {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {body}");
            let message = body["message"].as_str().unwrap_or_default();
            assert!(message.contains(&format!("{field:?}")), "{field}: {body}");
            assert!(
                message.contains(ty["type"].as_str().expect("tag")),
                "{field}: {body}"
            );
        }
    }
    for (field, _, value) in &accepted {
        for (status, body) in try_rule(field, value).await {
            assert_eq!(status, StatusCode::OK, "{field}: {body}");
        }
    }
}

/// IMP-098: a token stored with such a rule by an earlier version still
/// authenticates and still cannot insert.
#[tokio::test]
async fn a_stored_unsatisfiable_rule_still_fails_closed() {
    let h = harness(json!({ "tables": { "events": {
        "fields": { "kind": { "type": "number" } }
    } } }))
    .await;
    let (id, token) = h.mint(json!({ "tables": ["events"] })).await;
    set_stored_rules(
        &h,
        &id,
        Some(json!({ "events": { "field": "kind", "values": ["5"] } })),
    )
    .await;
    let (status, body) = h
        .api(
            "/api/mutate",
            &token,
            json!({ "txn": { "steps": [insert_step("events", json!({ "kind": 5 }))] } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}
