//! Owner-scoped machine tokens (PA-008 regression tests).
//!
//! A token minted with an `owner` boundary sees and touches only rows whose
//! ownerField value equals the scope, on every table it covers: reads filter,
//! direct-address writes on foreign rows answer NotFound (existence hiding,
//! IMP-008), by-query writes match only visible rows, inserts stamp or refuse,
//! ownerField-less tables refuse outright (fail-closed), and legacy tokens
//! (no `owner`) keep full access unchanged.

use std::net::SocketAddr;

use crate::common::{admin_get, admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use serde_json::{Value, json};

struct Harness {
    addr: SocketAddr,
    name: String,
    _db: crate::common::TestDb,
}

async fn split(resp: reqwest::Response) -> (StatusCode, Value) {
    let status = resp.status();
    (status, resp.json().await.unwrap_or(Value::Null))
}

/// The ownerField table shape shared by every test: an `owner` string field
/// declared as the table's `ownerField`, indexed so scoped reads can bind.
fn owner_table() -> Value {
    json!({
        "fields": { "title": { "type": "string" }, "owner": { "type": "string" } },
        "ownerField": "owner",
        "indexes": [{ "name": "by_owner", "fields": ["owner"], "unique": false }]
    })
}

async fn harness(schema: Value) -> Harness {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    let db = wrap_test_db(name.clone());
    let resp = admin_post(addr, "/admin/create-db", json!({ "name": name })).await;
    assert_eq!(resp.status(), StatusCode::OK, "create-db");
    let h = Harness {
        addr,
        name,
        _db: db,
    };
    let (status, body) = h.push(schema).await;
    assert_eq!(status, StatusCode::OK, "push-schema: {body}");
    h
}

impl Harness {
    async fn push(&self, schema: Value) -> (StatusCode, Value) {
        split(
            admin_post(
                self.addr,
                "/admin/push-schema",
                json!({ "db": self.name, "schema": schema }),
            )
            .await,
        )
        .await
    }

    async fn admin_db_post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        split(
            admin_post(
                self.addr,
                &format!("/admin/db/{}/{}", self.name, path),
                body,
            )
            .await,
        )
        .await
    }

    /// Mints a machine token; `owner` is the optional owner scope.
    async fn mint(&self, tables: Value, owner: Option<&str>) -> String {
        let mut body = json!({ "db": self.name, "name": "t", "tables": tables });
        if let Some(owner) = owner {
            body["owner"] = json!(owner);
        }
        let (status, body) = split(admin_post(self.addr, "/admin/mint-token", body).await).await;
        assert_eq!(status, StatusCode::OK, "mint: {body}");
        body["token"].as_str().expect("token").to_string()
    }

    /// Bearer-authenticated data-API post.
    async fn api(&self, path: &str, token: &str, body: Value) -> (StatusCode, Value) {
        let resp = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .expect("send api request");
        split(resp).await
    }

    async fn query(&self, token: &str, table: &str) -> (StatusCode, Value) {
        self.api(
            "/api/query",
            token,
            json!({ "db": self.name, "query": { "table": table } }),
        )
        .await
    }

    async fn mutate_step(&self, token: &str, step: Value) -> (StatusCode, Value) {
        self.api(
            "/api/mutate",
            token,
            json!({ "db": self.name, "txn": { "steps": [step] } }),
        )
        .await
    }

    /// The admin-bypass mutate used for seeding.
    async fn seed_step(&self, step: Value) {
        let (status, body) = self
            .admin_db_post("mutate", json!({ "txn": { "steps": [step] } }))
            .await;
        assert_eq!(status, StatusCode::OK, "seed mutate: {body}");
    }

    /// Two ownerField tables (`notes`, `docs`), each seeded with one
    /// alice-owned and one bob-owned row. Returns the harness, an
    /// owner-scoped token for alice covering both tables, and a legacy
    /// (unscoped) token also covering both.
    async fn seeded_two_tables() -> (Harness, String, String) {
        let schema = json!({
            "tables": { "notes": owner_table(), "docs": owner_table() }
        });
        let h = harness(schema).await;
        for table in ["notes", "docs"] {
            h.seed_step(json!({ "op": "insert", "table": table, "doc": { "title": format!("{table}-alice"), "owner": "alice" } }))
                .await;
            h.seed_step(json!({ "op": "insert", "table": table, "doc": { "title": format!("{table}-bob"), "owner": "bob" } }))
                .await;
        }
        let alice = h.mint(json!(["notes", "docs"]), Some("alice")).await;
        let legacy = h.mint(json!(["notes", "docs"]), None).await;
        (h, alice, legacy)
    }

    /// The id of the seeded bob-owned row on `table`, read through the
    /// unscoped token.
    async fn bob_row_id(&self, legacy: &str, table: &str) -> String {
        let (status, body) = self.query(legacy, table).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["result"]
            .as_array()
            .expect("docs")
            .iter()
            .find(|d| d["owner"] == json!("bob"))
            .expect("bob's row")["_id"]
            .as_str()
            .expect("_id")
            .to_string()
    }
}

#[tokio::test]
async fn mint_records_owner_and_admin_api_exposes_the_kind() {
    let h = harness(json!({ "tables": { "notes": owner_table() } })).await;
    let (status, body) = split(
        admin_post(
            h.addr,
            "/admin/mint-token",
            json!({ "db": h.name, "name": "scoped", "tables": ["notes"], "owner": "alice" }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let token_id = body["tokenId"].as_str().expect("tokenId").to_string();

    let resp = admin_get(h.addr, &format!("/admin/tokens?db={}", h.name)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let list: Value = resp.json().await.expect("tokens json");
    let scoped = list["tokens"]
        .as_array()
        .expect("tokens")
        .iter()
        .find(|t| t["id"] == json!(token_id))
        .expect("scoped token listed");
    assert_eq!(scoped["owner"], json!("alice"), "{scoped}");

    // A legacy mint lists as null — the admin API distinguishes the kinds.
    let (status, body) = split(
        admin_post(
            h.addr,
            "/admin/mint-token",
            json!({ "db": h.name, "name": "legacy", "tables": ["notes"] }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let legacy_id = body["tokenId"].as_str().expect("tokenId").to_string();
    let resp = admin_get(h.addr, &format!("/admin/tokens?db={}", h.name)).await;
    let list: Value = resp.json().await.expect("tokens json");
    let legacy = list["tokens"]
        .as_array()
        .expect("tokens")
        .iter()
        .find(|t| t["id"] == json!(legacy_id))
        .expect("legacy token listed");
    // The kind signal: absent = legacy (the hostCapability convention —
    // omitted, not null, so strict published decoders survive the upgrade).
    assert_eq!(legacy.get("owner"), None, "{legacy}");
}

#[tokio::test]
async fn scoped_token_reads_only_its_own_rows_on_every_covered_table() {
    let (h, alice, _legacy) = Harness::seeded_two_tables().await;
    for table in ["notes", "docs"] {
        let (status, body) = h.query(&alice, table).await;
        assert_eq!(status, StatusCode::OK, "{table}: {body}");
        let docs = body["result"].as_array().expect("docs array");
        assert_eq!(docs.len(), 1, "{table}: {body}");
        assert_eq!(docs[0]["owner"], json!("alice"), "{table}: {body}");
    }
}

#[tokio::test]
async fn scoped_token_direct_writes_on_foreign_rows_answer_not_found() {
    let (h, alice, legacy) = Harness::seeded_two_tables().await;
    for table in ["notes", "docs"] {
        let id = h.bob_row_id(&legacy, table).await;
        let (status, _) = h
            .mutate_step(
                &alice,
                json!({ "op": "patch", "table": table, "id": id, "fields": { "title": "hijacked" } }),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{table} patch of bob's row");
        let (status, _) = h
            .mutate_step(&alice, json!({ "op": "delete", "table": table, "id": id }))
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{table} delete of bob's row");
    }
}

#[tokio::test]
async fn scoped_token_patches_its_own_rows_and_cannot_transfer_ownership() {
    let (h, alice, legacy) = Harness::seeded_two_tables().await;
    let (status, body) = h.query(&alice, "notes").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let alice_id = body["result"].as_array().expect("docs")[0]["_id"]
        .as_str()
        .expect("_id")
        .to_string();

    // Own row: patch succeeds; a payload naming another owner is stripped, so
    // ownership stays with the scope.
    let (status, _) = h
        .mutate_step(
            &alice,
            json!({ "op": "patch", "table": "notes", "id": alice_id, "fields": { "title": "edited", "owner": "bob" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "own patch");
    let (_, body) = h.query(&legacy, "notes").await;
    let doc = body["result"]
        .as_array()
        .expect("docs")
        .iter()
        .find(|d| d["title"] == json!("edited"))
        .expect("edited doc");
    assert_eq!(
        doc["owner"],
        json!("alice"),
        "owner transfer blocked: {doc}"
    );
}

#[tokio::test]
async fn scoped_token_inserts_stamp_absent_owner_and_refuse_foreign_owner() {
    let (h, alice, legacy) = Harness::seeded_two_tables().await;
    // Absent owner: stamped with the scope.
    let (status, _) = h
        .mutate_step(
            &alice,
            json!({ "op": "insert", "table": "notes", "doc": { "title": "new" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "stamp insert");
    let (_, body) = h.query(&legacy, "notes").await;
    assert!(
        body["result"]
            .as_array()
            .expect("docs")
            .iter()
            .any(|d| d["title"] == json!("new") && d["owner"] == json!("alice")),
        "{body}"
    );
    // Foreign owner: refused.
    let (status, body) = h
        .mutate_step(
            &alice,
            json!({ "op": "insert", "table": "notes", "doc": { "title": "evil", "owner": "bob" } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test]
async fn scoped_token_by_query_writes_touch_only_its_own_rows() {
    let (h, alice, legacy) = Harness::seeded_two_tables().await;
    // patchByQuery whose filter matches BOTH seeded rows: only the visible
    // (own) row may match — the scope filter joins the scan.
    let both = json!({ "op": "exists", "field": "title" });
    let (status, _) = h
        .mutate_step(
            &alice,
            json!({ "op": "patchByQuery", "table": "notes", "filter": both, "patch": { "title": "scoped-edit" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "patchByQuery");
    let (_, body) = h.query(&legacy, "notes").await;
    let docs = body["result"].as_array().expect("docs");
    let edited = docs
        .iter()
        .filter(|d| d["title"] == json!("scoped-edit"))
        .count();
    assert_eq!(edited, 1, "only alice's row edited: {:?}", docs);
    let bob_doc = docs
        .iter()
        .find(|d| d["owner"] == json!("bob"))
        .expect("bob's row");
    assert_eq!(bob_doc["title"], json!("notes-bob"), "{:?}", docs);

    // deleteByQuery likewise removes only the own row.
    let (status, _) = h
        .mutate_step(
            &alice,
            json!({ "op": "deleteByQuery", "table": "notes", "filter": { "op": "exists", "field": "title" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "deleteByQuery");
    let (_, body) = h.query(&legacy, "notes").await;
    let docs = body["result"].as_array().expect("docs");
    assert_eq!(docs.len(), 1, "bob's row survives: {:?}", docs);
    assert_eq!(docs[0]["owner"], json!("bob"), "{:?}", docs);
}

#[tokio::test]
async fn scoped_token_is_refused_on_ownerless_tables() {
    let schema = json!({
        "tables": {
            "open": { "fields": { "a": { "type": "string" } } },
            "notes": owner_table()
        }
    });
    let h = harness(schema).await;
    let scoped = h.mint(json!(["open", "notes"]), Some("alice")).await;
    let (status, body) = h.query(&scoped, "open").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "query on ownerless: {body}");
    let (status, body) = h
        .mutate_step(
            &scoped,
            json!({ "op": "insert", "table": "open", "doc": { "a": "x" } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "write on ownerless: {body}");
    // The covered ownerField table still works.
    let (status, _) = h
        .mutate_step(
            &scoped,
            json!({ "op": "insert", "table": "notes", "doc": { "title": "x" } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "write on owner table");
}

#[tokio::test]
async fn legacy_token_without_owner_keeps_full_access() {
    let (h, _alice, legacy) = Harness::seeded_two_tables().await;
    for table in ["notes", "docs"] {
        let (status, body) = h.query(&legacy, table).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["result"].as_array().expect("docs").len(), 2, "{body}");
        let (status, _) = h
            .mutate_step(
                &legacy,
                json!({ "op": "insert", "table": table, "doc": { "title": "any", "owner": "whoever" } }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{table} legacy insert");
    }
}

#[tokio::test]
async fn scoped_token_cannot_schedule_or_start_workflows() {
    let h = harness(json!({ "tables": { "notes": owner_table() } })).await;
    let alice = h.mint(json!(["notes"]), Some("alice")).await;
    let insert = json!({ "op": "insert", "table": "notes", "doc": { "title": "x" } });
    let when = json!({ "type": "afterMs", "ms": 3_600_000 });

    // The step form.
    let (status, body) = h
        .mutate_step(
            &alice,
            json!({ "op": "schedule", "when": when, "txn": { "steps": [insert] } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "schedule step: {body}");
    let (status, body) = h
        .mutate_step(
            &alice,
            json!({ "op": "startWorkflow", "spec": { "name": "wf", "steps": [{ "txn": { "steps": [insert] } }] } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "startWorkflow step: {body}");

    // The standalone surfaces (they enqueue the job directly).
    let (status, body) = h
        .api(
            "/api/schedule",
            &alice,
            json!({ "db": h.name, "when": when, "txn": { "steps": [insert] } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "standalone schedule: {body}");
    let (status, body) = h
        .api(
            "/api/workflows",
            &alice,
            json!({ "db": h.name, "spec": { "name": "wf", "steps": [{ "txn": { "steps": [insert] } }] } }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "standalone workflow: {body}");
}

#[tokio::test]
async fn patch_owner_sets_clears_and_leaves_absent_untouched() {
    let h = harness(json!({ "tables": { "notes": owner_table() } })).await;
    let token_id = {
        let (status, body) = split(
            admin_post(
                h.addr,
                "/admin/mint-token",
                json!({ "db": h.name, "name": "t", "tables": ["notes"] }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["tokenId"].as_str().expect("tokenId").to_string()
    };

    // reqwest's .json() builder cannot express "field present as null" —
    // send the raw body string instead.
    async fn patch_raw(addr: SocketAddr, path: String, body: Value) -> (StatusCode, Value) {
        let resp = reqwest::Client::new()
            .patch(format!("http://{addr}{path}"))
            .header("Authorization", "Bearer test-admin-key")
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .expect("send patch");
        split(resp).await
    }
    let path = format!("/admin/token/{token_id}");

    // Set.
    let (status, body) = patch_raw(
        h.addr,
        path.clone(),
        json!({ "tables": ["notes"], "owner": "alice" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set: {body}");
    assert_eq!(body["owner"], json!("alice"), "{body}");

    // Absent: unchanged.
    let (status, body) = patch_raw(h.addr, path.clone(), json!({ "tables": ["notes"] })).await;
    assert_eq!(status, StatusCode::OK, "absent: {body}");
    assert_eq!(body["owner"], json!("alice"), "{body}");

    // Clear (the null-vs-absent deserialization trap).
    let (status, body) =
        patch_raw(h.addr, path, json!({ "tables": ["notes"], "owner": null })).await;
    assert_eq!(status, StatusCode::OK, "clear: {body}");
    assert_eq!(body.get("owner"), None, "cleared scope is absent: {body}");
}

impl Harness {
    async fn upload(&self, token: &str, body: &str) -> String {
        let resp = reqwest::Client::new()
            .post(format!("http://{}/api/storage/{}", self.addr, self.name))
            .bearer_auth(token)
            .body(body.to_string())
            .send()
            .await
            .expect("upload");
        let (status, body) = split(resp).await;
        assert_eq!(status, StatusCode::OK, "upload: {body}");
        body["id"].as_str().expect("id").to_string()
    }

    async fn blob_status(&self, method: reqwest::Method, token: &str, path: &str) -> StatusCode {
        reqwest::Client::new()
            .request(
                method,
                format!("http://{}/api/storage/{}/{path}", self.addr, self.name),
            )
            .bearer_auth(token)
            .send()
            .await
            .expect("blob request")
            .status()
    }

    async fn blob_ids(&self, token: &str, query: &str) -> Vec<String> {
        let resp = reqwest::Client::new()
            .get(format!(
                "http://{}/api/storage/{}{query}",
                self.addr, self.name
            ))
            .bearer_auth(token)
            .send()
            .await
            .expect("list");
        let (status, body) = split(resp).await;
        assert_eq!(status, StatusCode::OK, "list: {body}");
        body["files"]
            .as_array()
            .expect("files")
            .iter()
            .map(|f| f["id"].as_str().expect("id").to_string())
            .collect()
    }
}

/// Blobs follow the owner scope on every route: list, serve, metadata,
/// signed-URL mint and delete.
#[tokio::test]
async fn scoped_token_reaches_only_its_scopes_blobs() {
    use reqwest::Method;
    let h = harness(json!({ "tables": { "docs": owner_table() } })).await;
    let alice = h.mint(json!([]), Some("alice")).await;
    let alice_reminted = h.mint(json!([]), Some("alice")).await;
    let bob = h.mint(json!([]), Some("bob")).await;
    let legacy = h.mint(json!([]), None).await;

    let mine = h.upload(&alice, "alice blob").await;
    let bobs = h.upload(&bob, "bob blob").await;
    let machine = h.upload(&legacy, "machine blob").await;
    let resp = reqwest::Client::new()
        .post(format!("http://{}/admin/db/{}/storage", h.addr, h.name))
        .bearer_auth("test-admin-key")
        .body("unowned blob")
        .send()
        .await
        .expect("admin upload");
    let (status, body) = split(resp).await;
    assert_eq!(status, StatusCode::OK, "admin upload: {body}");
    let unowned = body["id"].as_str().expect("id").to_string();

    for token in [&alice, &alice_reminted] {
        assert_eq!(h.blob_ids(token, "").await, std::slice::from_ref(&mine));
        for path in [
            mine.clone(),
            format!("{mine}/metadata"),
            format!("{mine}/signed-url"),
        ] {
            assert_eq!(
                h.blob_status(Method::GET, token, &path).await,
                StatusCode::OK,
                "{path}"
            );
        }
        for foreign in [&bobs, &machine, &unowned] {
            for path in [
                foreign.to_string(),
                format!("{foreign}/metadata"),
                format!("{foreign}/signed-url"),
            ] {
                assert_eq!(
                    h.blob_status(Method::GET, token, &path).await,
                    StatusCode::FORBIDDEN,
                    "{path}"
                );
            }
            assert_eq!(
                h.blob_status(Method::DELETE, token, foreign).await,
                StatusCode::FORBIDDEN
            );
        }
    }

    // An unscoped token keeps its db-wide reads and its old delete rule.
    let mut all = h.blob_ids(&legacy, "").await;
    all.sort();
    let mut want = vec![mine.clone(), bobs.clone(), machine.clone(), unowned.clone()];
    want.sort();
    assert_eq!(all, want);
    assert_eq!(
        h.blob_status(Method::DELETE, &legacy, &unowned).await,
        StatusCode::OK
    );
    assert_eq!(
        h.blob_status(Method::DELETE, &alice_reminted, &mine).await,
        StatusCode::OK
    );
    assert!(h.blob_ids(&alice, "").await.is_empty());
}

/// Hidden blobs neither shorten a page nor shift the offset.
#[tokio::test]
async fn scoped_blob_pages_skip_hidden_rows() {
    let h = harness(json!({ "tables": { "docs": owner_table() } })).await;
    let alice = h.mint(json!([]), Some("alice")).await;
    let bob = h.mint(json!([]), Some("bob")).await;
    let mut mine = Vec::new();
    for i in 0..3 {
        mine.push(h.upload(&alice, &format!("alice {i}")).await);
        h.upload(&bob, &format!("bob {i}")).await;
    }
    let mut paged = Vec::new();
    for offset in 0..3 {
        let page = h
            .blob_ids(&alice, &format!("?limit=1&offset={offset}"))
            .await;
        assert_eq!(page.len(), 1, "offset {offset}");
        paged.extend(page);
    }
    paged.sort();
    mine.sort();
    assert_eq!(paged, mine);
}

/// A token given a scope after it uploaded keeps those uploads.
#[tokio::test]
async fn token_scoped_later_keeps_its_own_uploads() {
    let h = harness(json!({ "tables": { "docs": owner_table() } })).await;
    let resp = admin_post(
        h.addr,
        "/admin/mint-token",
        json!({ "db": h.name, "name": "t" }),
    )
    .await;
    let (_, minted) = split(resp).await;
    let token = minted["token"].as_str().expect("token");
    let early = h.upload(token, "before the scope").await;
    let (_, listed) = split(admin_get(h.addr, &format!("/admin/tokens?db={}", h.name)).await).await;
    let id = listed["tokens"][0]["id"].as_str().expect("token id");
    let resp = reqwest::Client::new()
        .patch(format!("http://{}/admin/token/{id}", h.addr))
        .bearer_auth("test-admin-key")
        .json(&json!({ "owner": "alice" }))
        .send()
        .await
        .expect("patch");
    assert_eq!(resp.status(), StatusCode::OK);
    let late = h.upload(token, "after the scope").await;
    let mut ids = h.blob_ids(token, "").await;
    ids.sort();
    let mut want = vec![early, late];
    want.sort();
    assert_eq!(ids, want);
}
