//! Adversarial round 8, migrations and schema restore: RT-600 (migration
//! half), RT-610, RT-611, RT-612, RT-613. Everything goes through the admin
//! HTTP routes, so planning, validation, the token and webhook rewrites and
//! the change log run as they do in production.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::common::{TestDb, admin_get, admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use rtdb_server::AppState;
use serde_json::{Value, json};

struct H {
    state: Arc<AppState>,
    addr: SocketAddr,
    db: TestDb,
    /// Unrestricted machine token.
    token: String,
}

async fn split(resp: reqwest::Response) -> (StatusCode, Value) {
    let status = resp.status();
    (status, resp.json().await.unwrap_or(Value::Null))
}

impl H {
    async fn new(tables: Value) -> H {
        let state = test_state().await;
        let name = format!("t{}", uuid::Uuid::now_v7().simple());
        rtdb_server::db::create_database(&state.pool, &name)
            .await
            .expect("create database");
        let db = wrap_test_db(name);
        let addr = spawn_app(state.clone()).await;
        let mut h = H {
            state,
            addr,
            db,
            token: String::new(),
        };
        h.push(tables).await;
        h.token = h.mint(json!({})).await;
        h
    }

    fn name(&self) -> &str {
        self.db.as_str()
    }

    async fn push(&self, tables: Value) {
        let (status, body) = split(
            admin_post(
                self.addr,
                "/admin/push-schema",
                json!({ "db": self.name(), "schema": { "tables": tables } }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "push: {body}");
    }

    async fn migrate(&self, directives: Value) {
        let (status, body) = self.try_migrate(directives.clone()).await;
        assert_eq!(status, StatusCode::OK, "migrate {directives}: {body}");
    }

    async fn try_migrate(&self, directives: Value) -> (StatusCode, Value) {
        split(
            admin_post(
                self.addr,
                &format!("/admin/db/{}/migrate", self.name()),
                json!({ "directives": directives }),
            )
            .await,
        )
        .await
    }

    async fn mint(&self, extra: Value) -> String {
        let mut body = json!({ "db": self.name(), "name": "t" });
        for (k, v) in extra.as_object().expect("object") {
            body[k] = v.clone();
        }
        let (status, body) = split(admin_post(self.addr, "/admin/mint-token", body).await).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["token"].as_str().expect("token").to_string()
    }

    async fn api(&self, path: &str, token: &str, mut body: Value) -> (StatusCode, Value) {
        body["db"] = json!(self.name());
        let resp = reqwest::Client::new()
            .post(format!("http://{}{path}", self.addr))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .expect("send");
        split(resp).await
    }

    async fn try_insert(&self, token: &str, table: &str, doc: Value) -> (StatusCode, Value) {
        self.api(
            "/api/mutate",
            token,
            json!({ "txn": { "steps": [{ "op": "insert", "table": table, "doc": doc }] } }),
        )
        .await
    }

    async fn insert(&self, table: &str, doc: Value) -> String {
        let (status, body) = self.try_insert(&self.token, table, doc).await;
        assert_eq!(status, StatusCode::OK, "insert into {table}: {body}");
        body["results"][0]["id"].as_str().expect("id").to_string()
    }

    async fn query(&self, query: Value) -> Vec<Value> {
        let (status, body) = self
            .api("/api/query", &self.token, json!({ "query": query }))
            .await;
        assert_eq!(status, StatusCode::OK, "query: {body}");
        body["result"].as_array().expect("docs").clone()
    }

    async fn sql(&self, statement: String) {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&self.state.pool)
            .await
            .expect("sql");
    }

    /// Gives an index the physical name an earlier version left behind. A
    /// no-op when the current name is absent.
    async fn stale_index(&self, current: &str, stale: &str) {
        let db = self.name();
        self.sql(format!(
            "ALTER INDEX IF EXISTS \"db_{db}\".\"{current}\" RENAME TO \"{stale}\""
        ))
        .await;
    }

    async fn index_names(&self, table: &str) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT indexname::text FROM pg_indexes \
             WHERE schemaname = $1 AND tablename = $2 AND indexname NOT LIKE '%pkey%' \
             ORDER BY 1",
        )
        .bind(format!("db_{}", self.name()))
        .bind(table)
        .fetch_all(&self.state.pool)
        .await
        .expect("indexes")
    }
}

// ---- RT-610 / RT-612: each directive sees the schema as of its step ---------

fn users() -> Value {
    json!({
        "fields": {
            "a": { "type": "string" },
            "b": { "type": "string" },
            "n": { "type": "optional", "inner": { "type": "number" } }
        },
        "indexes": [
            { "name": "by_a", "fields": ["a"] },
            { "name": "by_ab", "fields": ["a", "b"] },
            { "name": "by_n", "fields": ["n"] }
        ]
    })
}

/// RT-610: a column a surviving index needs is kept when the table is renamed
/// later in the same batch.
#[tokio::test]
async fn drop_index_before_rename_table_keeps_shared_columns() {
    let h = H::new(json!({ "users": users() })).await;
    h.migrate(json!([
        { "op": "dropIndex", "table": "users", "name": "by_a" },
        { "op": "renameTable", "from": "users", "to": "accounts" }
    ]))
    .await;
    h.insert("accounts", json!({ "a": "x", "b": "y" })).await;
    let docs = h
        .query(json!({ "table": "accounts", "index": "by_ab", "eq": ["x", "y"] }))
        .await;
    assert_eq!(docs.len(), 1);
}

/// RT-612: a directive followed by a rename or drop of what it names applies.
#[tokio::test]
async fn directives_before_a_rename_or_drop_apply() {
    let rename = json!({ "op": "renameTable", "from": "users", "to": "accounts" });
    let drop = json!({ "op": "dropTable", "name": "users" });
    let firsts = [
        json!({ "op": "setDefault", "table": "users", "field": "n", "value": 1 }),
        json!({ "op": "evalExpr", "table": "users", "set": "n",
                "expr": { "op": "literal", "value": 2 } }),
        json!({ "op": "changeType", "table": "users", "field": "n",
                "to": { "type": "optional", "inner": { "type": "string" } },
                "cast": "toString" }),
        json!({ "op": "renameField", "table": "users", "from": "b", "to": "c" }),
        json!({ "op": "dropIndex", "table": "users", "name": "by_ab" }),
    ];
    let mut failed = Vec::new();
    for first in &firsts {
        for second in [&rename, &drop] {
            let h = H::new(json!({ "users": users() })).await;
            h.insert("users", json!({ "a": "x", "b": "y" })).await;
            let batch = json!([first, second]);
            let (status, body) = h.try_migrate(batch.clone()).await;
            if status != StatusCode::OK {
                failed.push(format!("{batch} -> {status} {body}"));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// RT-612: an indexed field takes its default under the type it has at that
/// step, and the same holds for directives after a rename.
#[tokio::test]
async fn set_default_then_change_type_on_an_indexed_field() {
    let h = H::new(json!({ "users": users() })).await;
    h.insert("users", json!({ "a": "x", "b": "y" })).await;
    h.migrate(json!([
        { "op": "setDefault", "table": "users", "field": "n", "value": 1 },
        { "op": "changeType", "table": "users", "field": "n",
          "to": { "type": "optional", "inner": { "type": "string" } }, "cast": "toString" },
        { "op": "renameTable", "from": "users", "to": "accounts" },
        { "op": "setDefault", "table": "accounts", "field": "n", "value": "z" },
        { "op": "renameField", "table": "accounts", "from": "n", "to": "m" }
    ]))
    .await;
    let docs = h
        .query(json!({ "table": "accounts", "index": "by_n", "eq": ["1"] }))
        .await;
    assert_eq!(docs.len(), 1, "{docs:?}");
}

/// RT-612: a computed entry that a later directive removes does not have to
/// type-check against an intermediate schema.
#[tokio::test]
async fn retyping_the_input_of_a_computed_field_dropped_later_applies() {
    let h = H::new(json!({ "calc": {
        "fields": {
            "x": { "type": "number" },
            "c": { "type": "optional", "inner": { "type": "number" } }
        },
        "computed": { "c": { "op": "add",
            "left": { "op": "field", "field": "x" },
            "right": { "op": "literal", "value": 1 }
        } },
        "indexes": []
    } }))
    .await;
    h.insert("calc", json!({ "x": 1 })).await;
    h.migrate(json!([
        { "op": "changeType", "table": "calc", "field": "x",
          "to": { "type": "string" }, "cast": "toString" },
        { "op": "dropField", "table": "calc", "field": "c" }
    ]))
    .await;
}

/// RT-612: the same batch where the cast value cannot feed the expression.
#[tokio::test]
async fn retyping_to_boolean_before_dropping_the_computed_field_applies() {
    let h = H::new(json!({ "calc": {
        "fields": {
            "x": { "type": "number" },
            "c": { "type": "optional", "inner": { "type": "number" } }
        },
        "computed": { "c": { "op": "add",
            "left": { "op": "field", "field": "x" },
            "right": { "op": "literal", "value": 1 }
        } },
        "indexes": []
    } }))
    .await;
    h.insert("calc", json!({ "x": 1 })).await;
    h.migrate(json!([
        { "op": "changeType", "table": "calc", "field": "x",
          "to": { "type": "boolean" }, "cast": "toBoolean" },
        { "op": "dropField", "table": "calc", "field": "c" }
    ]))
    .await;
}

/// RT-612: a computed field dropped later is still current for a directive
/// that reads it first.
#[tokio::test]
async fn a_computed_field_read_before_its_drop_is_current() {
    let number = json!({ "type": "optional", "inner": { "type": "number" } });
    let h = H::new(json!({ "calc": {
        "fields": { "x": { "type": "number" }, "c": number, "y": number },
        "computed": { "c": { "op": "add",
            "left": { "op": "field", "field": "x" },
            "right": { "op": "literal", "value": 1 }
        } },
        "indexes": []
    } }))
    .await;
    h.insert("calc", json!({ "x": 1 })).await;
    h.migrate(json!([
        { "op": "evalExpr", "table": "calc", "set": "x",
          "expr": { "op": "literal", "value": 10 } },
        { "op": "evalExpr", "table": "calc", "set": "y",
          "expr": { "op": "add",
            "left": { "op": "field", "field": "c" },
            "right": { "op": "literal", "value": 0 }
          } },
        { "op": "dropField", "table": "calc", "field": "c" }
    ]))
    .await;
    let docs = h.query(json!({ "table": "calc" })).await;
    assert_eq!(docs[0]["y"].as_f64(), Some(11.0), "{docs:?}");
}

// ---- RT-600: insert rules follow the directives -----------------------------

fn events() -> Value {
    json!({
        "fields": { "kind": { "type": "string" }, "other": { "type": "optional",
                    "inner": { "type": "string" } } },
        "indexes": []
    })
}

async fn ruled(h: &H) -> String {
    h.mint(json!({
        "tables": ["events", "reports"],
        "insertValues": { "events": { "field": "kind", "values": ["ok"] } }
    }))
    .await
}

async fn assert_rule(h: &H, token: &str, table: &str, field: &str) {
    let (status, body) = h.try_insert(token, table, json!({ field: "bad" })).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{table}.{field}: {body}");
    let (status, body) = h.try_insert(token, table, json!({ field: "ok" })).await;
    assert_eq!(status, StatusCode::OK, "{table}.{field}: {body}");
}

async fn rules_of(h: &H) -> Vec<Value> {
    let body: Value = admin_get(h.addr, &format!("/admin/tokens?db={}", h.name()))
        .await
        .json()
        .await
        .expect("tokens");
    body["tokens"]
        .as_array()
        .expect("tokens")
        .iter()
        .filter_map(|t| t.get("insertValues").filter(|v| !v.is_null()).cloned())
        .collect()
}

/// RT-600: `renameTable` moves the rule with the allowlist entry.
#[tokio::test]
async fn rename_table_carries_the_insert_rule() {
    let h = H::new(json!({ "events": events(), "reports": events() })).await;
    let token = ruled(&h).await;
    h.migrate(json!([{ "op": "renameTable", "from": "events", "to": "activity" }]))
        .await;
    assert_rule(&h, &token, "activity", "kind").await;
}

/// RT-600: a chain of renames, a field rename and a swap through a temporary
/// name all leave each rule on its own table and field.
#[tokio::test]
async fn several_renames_in_one_batch_keep_each_rule_in_place() {
    let h = H::new(json!({ "events": events(), "reports": events() })).await;
    let token = h
        .mint(json!({
            "tables": ["events", "reports"],
            "insertValues": {
                "events": { "field": "kind", "values": ["ok"] },
                "reports": { "field": "other", "values": ["ok"] }
            }
        }))
        .await;
    h.migrate(json!([
        { "op": "renameTable", "from": "events", "to": "tmp" },
        { "op": "renameTable", "from": "reports", "to": "events" },
        { "op": "renameTable", "from": "tmp", "to": "reports" },
        { "op": "renameField", "table": "reports", "from": "kind", "to": "type" }
    ]))
    .await;
    assert_eq!(
        rules_of(&h).await,
        [json!({
            "reports": { "field": "type", "values": ["ok"] },
            "events": { "field": "other", "values": ["ok"] }
        })]
    );
    let (status, body) = h
        .try_insert(&token, "reports", json!({ "type": "bad" }))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

/// RT-600: `dropTable` removes the dropped table's rule.
#[tokio::test]
async fn drop_table_removes_the_insert_rule() {
    let h = H::new(json!({ "events": events(), "reports": events() })).await;
    ruled(&h).await;
    h.migrate(json!([{ "op": "dropTable", "name": "events" }]))
        .await;
    assert_eq!(rules_of(&h).await, Vec::<Value>::new());
}

async fn first_version(h: &H) -> i64 {
    let body: Value = admin_get(h.addr, &format!("/admin/db/{}/schema/history", h.name()))
        .await
        .json()
        .await
        .expect("history");
    body["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| e["version"].as_i64().expect("version"))
        .min()
        .expect("a version")
}

async fn restore(h: &H, version: i64) {
    let (status, body) = split(
        admin_post(
            h.addr,
            &format!("/admin/db/{}/schema/restore", h.name()),
            json!({ "version": version, "confirm": h.name() }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "restore: {body}");
}

/// RT-600: a restore that drops a table removes its rule too.
#[tokio::test]
async fn restore_dropping_a_table_removes_the_insert_rule() {
    let h = H::new(json!({ "reports": events() })).await;
    let version = first_version(&h).await;
    h.push(json!({ "events": events(), "reports": events() }))
        .await;
    ruled(&h).await;
    restore(&h, version).await;
    assert_eq!(rules_of(&h).await, Vec::<Value>::new());
}

// ---- RT-611: physical index names follow the table --------------------------

fn mail() -> Value {
    json!({
        "fields": { "email": { "type": "string" } },
        "indexes": [{ "name": "by_email", "fields": ["email"], "unique": true }]
    })
}

/// `mail` plus a second index over the same column, which keeps the column
/// alive when `by_email` is dropped.
fn mail_twice() -> Value {
    json!({
        "fields": { "email": { "type": "string" } },
        "indexes": [
            { "name": "by_email", "fields": ["email"], "unique": true },
            { "name": "lookup", "fields": ["email"] }
        ]
    })
}

async fn rename_users(h: &H) {
    h.migrate(json!([{ "op": "renameTable", "from": "users", "to": "accounts" }]))
        .await;
}

async fn assert_duplicates_allowed(h: &H, table: &str) {
    h.insert(table, json!({ "email": "a@b" })).await;
    h.insert(table, json!({ "email": "a@b" })).await;
}

/// RT-611: the old table name can be declared again after a rename.
#[tokio::test]
async fn renamed_table_frees_its_index_names() {
    let h = H::new(json!({ "users": mail() })).await;
    rename_users(&h).await;
    h.push(json!({ "accounts": mail(), "users": mail() })).await;
    assert_eq!(h.index_names("t_accounts").await, ["i_accounts_by_email"]);
    assert_eq!(h.index_names("t_users").await, ["i_users_by_email"]);
}

/// RT-611: `dropIndex` on a renamed table drops the constraint.
#[tokio::test]
async fn drop_index_after_rename_drops_the_constraint() {
    let h = H::new(json!({ "users": mail_twice() })).await;
    rename_users(&h).await;
    h.migrate(json!([{ "op": "dropIndex", "table": "accounts", "name": "by_email" }]))
        .await;
    assert_duplicates_allowed(&h, "accounts").await;
}

/// The state an earlier version's `renameTable` left: the table renamed, its
/// indexes not.
async fn renamed_by_an_earlier_version(tables: Value) -> H {
    let h = H::new(json!({ "users": tables })).await;
    rename_users(&h).await;
    h.stale_index("i_accounts_by_email", "i_users_by_email")
        .await;
    h.stale_index("i_accounts_lookup", "i_users_lookup").await;
    h
}

/// RT-611: a push recreating the old name works from a stale database.
#[tokio::test]
async fn push_works_over_stale_index_names() {
    let h = renamed_by_an_earlier_version(mail()).await;
    h.push(json!({ "accounts": mail(), "users": mail() })).await;
    assert_eq!(h.index_names("t_accounts").await, ["i_accounts_by_email"]);
}

/// RT-611: `dropIndex` works from a stale database.
#[tokio::test]
async fn drop_index_works_over_stale_index_names() {
    let h = renamed_by_an_earlier_version(mail_twice()).await;
    h.migrate(json!([{ "op": "dropIndex", "table": "accounts", "name": "by_email" }]))
        .await;
    assert_duplicates_allowed(&h, "accounts").await;
}

/// RT-611: a `dropIndex` that an earlier version silently skipped left an
/// undeclared unique index; the next schema change removes it.
#[tokio::test]
async fn orphaned_index_from_an_earlier_version_is_removed() {
    let lookup = json!({
        "fields": { "email": { "type": "string" } },
        "indexes": [{ "name": "lookup", "fields": ["email"] }]
    });
    let h = H::new(json!({ "accounts": lookup })).await;
    let db = h.name().to_string();
    h.sql(format!(
        "CREATE UNIQUE INDEX \"i_users_by_email\" ON \"db_{db}\".\"t_accounts\" (\"f_email\")"
    ))
    .await;
    h.push(json!({ "accounts": lookup, "users": mail() })).await;
    assert_duplicates_allowed(&h, "accounts").await;
}

/// RT-611: a unique index over indexed fields still constrains, so it goes even
/// when no declaration wants its name. One that also covers a server column
/// was never a declared index's and stays.
#[tokio::test]
async fn only_a_unique_index_over_field_columns_is_dropped_as_surplus() {
    let lookup = json!({
        "fields": { "email": { "type": "string" } },
        "indexes": [{ "name": "lookup", "fields": ["email"] }]
    });
    let h = H::new(json!({ "accounts": lookup })).await;
    let db = h.name().to_string();
    for (name, columns) in [
        ("i_users_by_email", "\"f_email\""),
        ("i_custom", "\"f_email\", \"created_at\""),
    ] {
        h.sql(format!(
            "CREATE UNIQUE INDEX \"{name}\" ON \"db_{db}\".\"t_accounts\" ({columns})"
        ))
        .await;
    }
    let other = json!({ "fields": { "email": { "type": "string" } }, "indexes": [] });
    h.push(json!({ "accounts": lookup, "other": other })).await;
    assert_eq!(
        h.index_names("t_accounts").await,
        ["i_accounts_lookup", "i_custom"]
    );
    assert_duplicates_allowed(&h, "accounts").await;
}

/// RT-611: names an earlier version's table swap left crossed are sorted out.
#[tokio::test]
async fn crossed_index_names_are_untangled() {
    let h = H::new(json!({ "users": mail_twice(), "accounts": mail_twice() })).await;
    for (from, to) in [
        ("i_users_by_email", "swap_tmp"),
        ("i_accounts_by_email", "i_users_by_email"),
        ("swap_tmp", "i_accounts_by_email"),
    ] {
        h.stale_index(from, to).await;
    }
    h.migrate(json!([{ "op": "dropIndex", "table": "accounts", "name": "by_email" }]))
        .await;
    assert_duplicates_allowed(&h, "accounts").await;
    h.insert("users", json!({ "email": "a@b" })).await;
    let (status, _) = h
        .try_insert(&h.token, "users", json!({ "email": "a@b" }))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "users keeps its constraint");
}

/// RT-611: the trigram twin of a search index follows the rename, including
/// where the name passes Postgres's 63-byte limit.
#[tokio::test]
async fn longest_search_index_names_follow_a_rename() {
    let table = "u".repeat(30);
    let renamed = "v".repeat(30);
    let index = "s".repeat(30);
    let def = json!({
        "fields": { "body": { "type": "string" } },
        "indexes": [{ "name": index, "fields": ["body"], "search": true, "trgm": true }]
    });
    let h = H::new(json!({ &table: def })).await;
    h.migrate(json!([{ "op": "renameTable", "from": table, "to": renamed }]))
        .await;
    h.push(json!({ &renamed: def, &table: def })).await;
    for t in [&table, &renamed] {
        let mut want = vec![format!("i_{t}_{index}"), format!("tg_{t}_{index}")];
        want.iter_mut().for_each(|name| name.truncate(63));
        assert_eq!(h.index_names(&format!("t_{t}")).await, want);
    }
}

/// RT-611: a restore works from a database with stale names.
#[tokio::test]
async fn restore_works_over_stale_index_names() {
    let h = H::new(json!({ "users": mail() })).await;
    rename_users(&h).await;
    let both = json!({ "accounts": mail(), "users": mail() });
    h.stale_index("i_accounts_by_email", "i_users_by_email")
        .await;
    h.push(json!({ "accounts": mail() })).await;
    let without_users = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT max(version) FROM \"db_{}\".schema_history",
        h.name()
    )))
    .fetch_one(&h.state.pool)
    .await
    .expect("version");
    h.push(both).await;
    h.stale_index("i_accounts_by_email", "i_former_by_email")
        .await;
    restore(&h, without_users).await;
    assert_eq!(h.index_names("t_accounts").await, ["i_accounts_by_email"]);
}

/// RT-611: a rename that only changes case applies, for tables and fields.
#[tokio::test]
async fn case_only_renames_apply() {
    let h = H::new(json!({ "users": mail() })).await;
    h.insert("users", json!({ "email": "a@b" })).await;
    h.migrate(json!([
        { "op": "renameTable", "from": "users", "to": "Users" },
        { "op": "renameField", "table": "Users", "from": "email", "to": "Email" }
    ]))
    .await;
    let docs = h
        .query(json!({ "table": "Users", "index": "by_email", "eq": ["a@b"] }))
        .await;
    assert_eq!(docs.len(), 1);
}

/// RT-611: a rename onto a name that differs only in case from another
/// table's is the caller's error.
#[tokio::test]
async fn rename_onto_another_tables_physical_name_is_a_bad_request() {
    let h = H::new(json!({ "users": mail(), "accounts": mail() })).await;
    let (status, body) = h
        .try_migrate(json!([
            { "op": "renameTable", "from": "users", "to": "Accounts" },
            { "op": "dropTable", "name": "accounts" }
        ]))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

/// RT-611: mid-batch, two tables can want one physical index name. Neither
/// constraint may be lost to it.
#[tokio::test]
async fn an_index_name_two_tables_want_mid_batch_loses_no_constraint() {
    let plain = json!({ "fields": { "email": { "type": "string" } },
                        "indexes": [{ "name": "b_c", "fields": ["email"] }] });
    let unique = json!({ "fields": { "email": { "type": "string" } },
                         "indexes": [{ "name": "c", "fields": ["email"], "unique": true }] });
    let rename = json!({ "op": "renameTable", "from": "x", "to": "a_b" });
    let drop = json!({ "op": "dropTable", "name": "a" });
    for (batch, want, table) in [
        (json!([rename, drop]), StatusCode::BAD_REQUEST, "x"),
        (json!([drop, rename]), StatusCode::OK, "a_b"),
    ] {
        let h = H::new(json!({ "a": plain, "x": unique })).await;
        let (status, body) = h.try_migrate(batch.clone()).await;
        assert_eq!(status, want, "{batch}: {body}");
        h.insert(table, json!({ "email": "a@b" })).await;
        let (status, body) = h
            .try_insert(&h.token, table, json!({ "email": "a@b" }))
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{batch}: {body}");
    }
}

/// RT-611: a hand-made non-unique index enforces nothing and stays, through a
/// push, a migrate and a restore.
#[tokio::test]
async fn a_hand_made_index_survives_push_migrate_and_restore() {
    let h = H::new(json!({ "users": mail() })).await;
    let version = first_version(&h).await;
    let db = h.name().to_string();
    h.sql(format!(
        "CREATE INDEX \"i_custom\" ON \"db_{db}\".\"t_users\" (\"created_at\")"
    ))
    .await;
    let want = ["i_custom", "i_users_by_email"];
    h.push(json!({ "users": mail(), "other": mail() })).await;
    assert_eq!(h.index_names("t_users").await, want, "push");
    h.migrate(json!([{ "op": "dropTable", "name": "other" }]))
        .await;
    assert_eq!(h.index_names("t_users").await, want, "migrate");
    restore(&h, version).await;
    assert_eq!(h.index_names("t_users").await, want, "restore");
}

/// RT-611: a surplus index holding a name the pushed schema newly declares is
/// replaced by the declared one.
#[tokio::test]
async fn a_surplus_index_with_a_newly_declared_name_is_replaced() {
    let none = json!({ "fields": { "email": { "type": "string" } }, "indexes": [] });
    let h = H::new(json!({ "users": none })).await;
    let db = h.name().to_string();
    h.sql(format!(
        "CREATE INDEX \"i_users_by_email\" ON \"db_{db}\".\"t_users\" (\"created_at\")"
    ))
    .await;
    h.push(json!({ "users": mail() })).await;
    h.insert("users", json!({ "email": "a@b" })).await;
    let (status, body) = h
        .try_insert(&h.token, "users", json!({ "email": "a@b" }))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}

// ---- RT-665: restore rebuilds an index whose definition differs -------------

/// RT-665: restoring to before a `renameField` on an indexed field keeps the
/// index, over the restored field.
#[tokio::test]
async fn restore_across_a_field_rename_rebuilds_the_index() {
    for index in [
        json!({ "name": "by_email", "fields": ["email"], "unique": true }),
        json!({ "name": "by_email", "fields": ["email"], "search": true, "trgm": true }),
    ] {
        let def = json!({ "fields": { "email": { "type": "string" } }, "indexes": [index] });
        let h = H::new(json!({ "users": def })).await;
        let version = first_version(&h).await;
        let before = h.index_names("t_users").await;
        h.migrate(json!([
            { "op": "renameField", "table": "users", "from": "email", "to": "mail" }
        ]))
        .await;
        restore(&h, version).await;
        assert_eq!(h.index_names("t_users").await, before, "{index}");
        h.insert("users", json!({ "email": "a@b" })).await;
    }
}

/// RT-668: a restore that makes a field required again refuses while a row
/// lacks it. `changeType` cannot go the other way.
#[tokio::test]
async fn restore_refuses_a_row_lacking_a_field_made_required_again() {
    let def = |ty: Value| {
        json!({ "fields": { "n": ty, "m": { "type": "optional", "inner": { "type": "string" } } },
                "indexes": [{ "name": "by_n", "fields": ["n"] }] })
    };
    let h = H::new(json!({ "t": def(json!({ "type": "string" })) })).await;
    let version = first_version(&h).await;
    h.migrate(
        json!([{ "op": "changeType", "table": "t", "field": "n", "cast": "toString",
                       "to": { "type": "optional", "inner": { "type": "string" } } }]),
    )
    .await;
    h.insert("t", json!({ "m": "x" })).await;
    let (status, body) = try_restore(&h, version).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    h.insert("t", json!({})).await;
}

/// RT-668: a field that `changeType` makes optional can then be omitted.
#[tokio::test]
async fn change_type_to_optional_drops_the_column_not_null() {
    let h = H::new(json!({ "t": {
        "fields": { "n": { "type": "string" },
                    "m": { "type": "optional", "inner": { "type": "string" } } },
        "indexes": [{ "name": "by_n", "fields": ["n"] }]
    } }))
    .await;
    h.migrate(
        json!([{ "op": "changeType", "table": "t", "field": "n", "cast": "toString",
                       "to": { "type": "optional", "inner": { "type": "string" } } }]),
    )
    .await;
    h.insert("t", json!({ "m": "x" })).await;
}

// ---- RT-669: columns left NOT NULL under an optional field ------------------

/// A table as an earlier `changeType` to optional left it: the column still
/// NOT NULL.
async fn stuck_not_null() -> (H, Value) {
    let def = json!({
        "fields": { "n": { "type": "optional", "inner": { "type": "string" } },
                    "r": { "type": "string" } },
        "indexes": [{ "name": "by_n", "fields": ["n"] }, { "name": "by_r", "fields": ["r"] }]
    });
    let h = H::new(json!({ "t": def })).await;
    let db = h.name().to_string();
    h.sql(format!(
        "ALTER TABLE \"db_{db}\".\"t_t\" ALTER COLUMN \"f_n\" SET NOT NULL"
    ))
    .await;
    (h, json!({ "t": def }))
}

async fn is_nullable(h: &H, column: &str) -> bool {
    sqlx::query_scalar(
        "SELECT is_nullable = 'YES' FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = 't_t' AND column_name = $2",
    )
    .bind(format!("db_{}", h.name()))
    .bind(column)
    .fetch_one(&h.state.pool)
    .await
    .expect("column")
}

/// RT-669: re-pushing the deployed schema repairs the column.
#[tokio::test]
async fn an_unchanged_push_drops_a_stale_not_null() {
    let (h, tables) = stuck_not_null().await;
    h.push(tables).await;
    h.insert("t", json!({ "r": "x" })).await;
    assert!(is_nullable(&h, "f_n").await);
    assert!(
        !is_nullable(&h, "f_r").await,
        "a required column stays NOT NULL"
    );
}

/// RT-669: so does a migrate, including one that needs the column nullable.
#[tokio::test]
async fn a_migrate_drops_a_stale_not_null() {
    let (h, _) = stuck_not_null().await;
    h.migrate(json!([{ "op": "renameTable", "from": "t", "to": "u" }]))
        .await;
    h.insert("u", json!({ "r": "x" })).await;
}

// ---- RT-666: a retype a kept computed field cannot evaluate -----------------

/// RT-666: the caller's batch is at fault, so it is a 400 and applies nothing.
#[tokio::test]
async fn retyping_the_input_of_a_kept_computed_field_is_a_bad_request() {
    let h = H::new(json!({ "calc": {
        "fields": {
            "x": { "type": "number" },
            "c": { "type": "optional", "inner": { "type": "number" } }
        },
        "computed": { "c": { "op": "add",
            "left": { "op": "field", "field": "x" },
            "right": { "op": "literal", "value": 1 }
        } },
        "indexes": []
    } }))
    .await;
    h.insert("calc", json!({ "x": 1 })).await;
    let (status, body) = h
        .try_migrate(json!([
            { "op": "changeType", "table": "calc", "field": "x",
              "to": { "type": "boolean" }, "cast": "toBoolean" }
        ]))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let docs = h.query(json!({ "table": "calc" })).await;
    assert_eq!(docs[0]["x"].as_f64(), Some(1.0), "{docs:?}");
}

/// RT-666: the same for a computed field a push adds over values it cannot
/// read.
#[tokio::test]
async fn pushing_a_computed_field_stored_values_cannot_feed_is_a_bad_request() {
    let field = json!({ "type": "optional", "inner": { "type": "number" } });
    let sum = json!({ "op": "add",
        "left": { "op": "field", "field": "x" },
        "right": { "op": "literal", "value": 1 }
    });
    // The copy evaluates, and only its typed column refuses the value.
    let copy = json!({ "op": "coalesce", "parts": [{ "op": "field", "field": "x" }] });
    let by_c = json!([{ "name": "by_c", "fields": ["c"] }]);
    for (expr, indexes) in [(sum, json!([])), (copy, by_c)] {
        let before = json!({ "fields": { "x": { "type": "string" }, "c": field }, "indexes": [] });
        let h = H::new(json!({ "calc": before })).await;
        h.insert("calc", json!({ "x": "abc" })).await;
        let mut after = before.clone();
        after["computed"] = json!({ "c": expr });
        after["indexes"] = indexes;
        let (status, body) = split(
            admin_post(
                h.addr,
                "/admin/push-schema",
                json!({ "db": h.name(), "schema": { "tables": { "calc": after } } }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
}

// ---- RT-668: statements cached before a type change -------------------------

/// Every write and read shape that binds a value against the typed column of
/// `n`. Repeated so it lands on connections that already hold the statements.
async fn exercise_n(h: &H, low: Value, high: Value) {
    for _ in 0..4 {
        let id = h.insert("t", json!({ "n": low })).await;
        let (status, body) = h
            .api(
                "/api/mutate",
                &h.token,
                json!({ "txn": { "steps": [
                    { "op": "patch", "table": "t", "id": id, "fields": { "n": high } },
                    { "op": "deleteByQuery", "table": "t",
                      "filter": { "op": "eq", "field": "n", "value": high } },
                    { "op": "upsert", "table": "t", "index": "by_n", "eq": [high],
                      "insert": { "n": high }, "patch": { "n": high } },
                    { "op": "deleteByQuery", "table": "t",
                      "filter": { "op": "eq", "field": "n", "value": low } }
                ] } }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "mutate {high}: {body}");
        for query in [
            json!({ "table": "t", "index": "by_n", "eq": [high] }),
            json!({ "table": "t", "index": "by_n", "gte": low }),
            json!({ "table": "t", "filter": { "op": "eq", "field": "n", "value": high } }),
            json!({ "table": "t", "filter": { "op": "in", "field": "n", "values": [high] } }),
            json!({ "table": "t", "index": "by_n", "distinct": true }),
            json!({ "table": "t", "index": "by_n", "aggregate": { "op": "min" } }),
        ] {
            let (status, body) = h
                .api("/api/query", &h.token, json!({ "query": query }))
                .await;
            assert_eq!(status, StatusCode::OK, "{query}: {body}");
        }
        h.insert("t", json!({ "n": high })).await;
        let page = |cursor: Value| {
            let mut paginate = json!({ "numItems": 1 });
            if !cursor.is_null() {
                paginate["cursor"] = cursor;
            }
            json!({ "query": { "table": "t", "index": "by_n", "paginate": paginate } })
        };
        let (status, first) = h.api("/api/query", &h.token, page(Value::Null)).await;
        assert_eq!(status, StatusCode::OK, "first page: {first}");
        let cursor = first["result"]["nextCursor"].clone();
        assert!(cursor.is_string(), "cursor: {first}");
        let (status, body) = h.api("/api/query", &h.token, page(cursor)).await;
        assert_eq!(status, StatusCode::OK, "second page: {body}");
    }
}

/// RT-668: a connection that prepared a statement for the old column type must
/// not decode the new type's binds with it.
#[tokio::test]
async fn warm_connections_survive_a_change_type() {
    for (ty, cast, low, high) in [
        ("number", "toNumber", json!(3), json!(7)),
        ("int64", "toInt64", json!("3"), json!("7")),
    ] {
        let h = H::new(json!({ "t": {
            "fields": { "n": { "type": "string" } },
            "indexes": [{ "name": "by_n", "fields": ["n"] }]
        } }))
        .await;
        exercise_n(&h, json!("3"), json!("7")).await;
        h.migrate(json!([{ "op": "changeType", "table": "t", "field": "n",
                           "to": { "type": ty }, "cast": cast }]))
            .await;
        exercise_n(&h, low, high).await;
        h.migrate(json!([{ "op": "changeType", "table": "t", "field": "n",
                           "to": { "type": "string" }, "cast": "toString" }]))
            .await;
        exercise_n(&h, json!("3"), json!("7")).await;
    }
}

// ---- RT-668: restore rebuilds columns of the wrong type ---------------------

async fn column_type(h: &H, table: &str, column: &str) -> String {
    sqlx::query_scalar(
        "SELECT data_type::text FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = $2 AND column_name = $3",
    )
    .bind(format!("db_{}", h.name()))
    .bind(format!("t_{table}"))
    .bind(column)
    .fetch_one(&h.state.pool)
    .await
    .expect("column")
}

async fn try_restore(h: &H, version: i64) -> (StatusCode, Value) {
    split(
        admin_post(
            h.addr,
            &format!("/admin/db/{}/schema/restore", h.name()),
            json!({ "version": version, "confirm": h.name() }),
        )
        .await,
    )
    .await
}

fn typed(ty: &Value) -> Value {
    json!({
        "fields": {
            "n": ty,
            "title": { "type": "string" },
            "emb": { "type": "vector", "dimensions": 3 }
        },
        "indexes": [
            { "name": "by_n", "fields": ["n"] },
            { "name": "find", "fields": ["title"], "search": true },
            { "name": "near", "fields": ["emb"],
              "vector": { "dimensions": 3, "filterFields": ["n"] } }
        ]
    })
}

/// RT-668: rows that fit the restored type are backfilled into a column of that
/// type, and the indexes over it come back.
#[tokio::test]
async fn restore_rebuilds_a_retyped_indexed_column() {
    let string = json!({ "type": "string" });
    let int64 = json!({ "type": "int64" });
    let optional = |inner: &Value| json!({ "type": "optional", "inner": inner });
    for (before, after, cast, column) in [
        (string.clone(), int64.clone(), "toInt64", "text"),
        (int64.clone(), string.clone(), "toString", "bigint"),
        (optional(&string), optional(&int64), "toInt64", "text"),
    ] {
        let h = H::new(json!({ "t": typed(&before) })).await;
        let version = first_version(&h).await;
        let doc = json!({ "n": "5", "title": "hello", "emb": [1.0, 0.0, 0.0] });
        h.insert("t", doc.clone()).await;
        h.migrate(json!([{ "op": "changeType", "table": "t", "field": "n",
                           "to": after, "cast": cast }]))
            .await;
        restore(&h, version).await;
        assert_eq!(column_type(&h, "t", "f_n").await, column, "{before}");
        h.insert("t", doc).await;
        for query in [
            json!({ "table": "t", "index": "by_n", "eq": ["5"] }),
            json!({ "table": "t", "search": { "index": "find", "query": "hello" } }),
            json!({ "table": "t", "vectorSearch":
                    { "index": "near", "vector": [1.0, 0.0, 0.0], "limit": 5,
                      "filter": { "op": "eq", "field": "n", "value": "5" } } }),
        ] {
            let found = h.query(query.clone()).await;
            assert_eq!(found.len(), 2, "{before} {query}: {found:?}");
        }
    }
}

/// RT-668: with the unfit rows gone the column takes the old type back, on
/// connections that have run statements for both types.
#[tokio::test]
async fn restore_across_a_change_type_takes_the_old_type_back() {
    let h = H::new(json!({ "t": {
        "fields": { "n": { "type": "string" } },
        "indexes": [{ "name": "by_n", "fields": ["n"] }]
    } }))
    .await;
    let version = first_version(&h).await;
    exercise_n(&h, json!("3"), json!("7")).await;
    h.migrate(json!([{ "op": "changeType", "table": "t", "field": "n",
                       "to": { "type": "number" }, "cast": "toNumber" }]))
        .await;
    exercise_n(&h, json!(3), json!(7)).await;
    let (status, body) = h
        .api(
            "/api/mutate",
            &h.token,
            json!({ "txn": { "steps": [{ "op": "deleteByQuery", "table": "t",
                    "filter": { "op": "gte", "field": "n", "value": 0 } }] } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "clear: {body}");
    restore(&h, version).await;
    assert_eq!(column_type(&h, "t", "f_n").await, "text");
    exercise_n(&h, json!("abc"), json!("xyz")).await;
}

/// RT-668: a row that does not fit the restored type, indexed or not, refuses
/// the whole restore.
#[tokio::test]
async fn restore_refuses_rows_that_do_not_fit_the_restored_type() {
    for indexes in [json!([{ "name": "by_n", "fields": ["n"] }]), json!([])] {
        let def =
            |ty: &str| json!({ "fields": { "n": { "type": ty } }, "indexes": indexes.clone() });
        let h = H::new(json!({ "t": def("string") })).await;
        let version = first_version(&h).await;
        h.insert("t", json!({ "n": "1" })).await;
        h.migrate(json!([{ "op": "changeType", "table": "t", "field": "n",
                           "to": { "type": "number" }, "cast": "toNumber" }]))
            .await;
        let (status, body) = try_restore(&h, version).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{indexes}: {body}");
        h.insert("t", json!({ "n": 2 })).await;
        assert_eq!(h.query(json!({ "table": "t" })).await.len(), 2);
    }
}

/// RT-668: a column an earlier restore left with the wrong type is judged by
/// what is physically there.
#[tokio::test]
async fn restore_repairs_a_column_left_with_the_wrong_type() {
    let string = json!({ "fields": { "n": { "type": "string" } },
                         "indexes": [{ "name": "by_n", "fields": ["n"] }] });
    let h = H::new(json!({ "t": string })).await;
    let version = first_version(&h).await;
    let db = h.name().to_string();
    h.sql(format!(
        "ALTER TABLE \"db_{db}\".\"t_t\" ALTER COLUMN \"f_n\" TYPE double precision \
         USING NULL::double precision, ALTER COLUMN \"f_n\" DROP NOT NULL"
    ))
    .await;
    restore(&h, version).await;
    assert_eq!(column_type(&h, "t", "f_n").await, "text");
    h.insert("t", json!({ "n": "abc" })).await;
}

// ---- RT-613: a restore that drops a table logs its deletes ------------------

async fn feed(h: &H, token: &str, since: i64) -> Vec<Value> {
    let resp = reqwest::Client::new()
        .get(format!(
            "http://{}/api/db/{}/changes?since={since}&limit=1000",
            h.addr,
            h.name()
        ))
        .bearer_auth(token)
        .send()
        .await
        .expect("send");
    let (status, body) = split(resp).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["ops"].as_array().expect("ops").clone()
}

fn summary(ops: &[Value]) -> Vec<(String, String, String, bool)> {
    let text = |op: &Value, key: &str| op[key].as_str().expect(key).to_string();
    let mut out: Vec<_> = ops
        .iter()
        .map(|op| {
            (
                text(op, "table"),
                text(op, "docId"),
                text(op, "kind"),
                op["doc"].is_null(),
            )
        })
        .collect();
    out.sort();
    out
}

fn deletes(table: &str, ids: &[&String]) -> Vec<(String, String, String, bool)> {
    let mut out: Vec<_> = ids
        .iter()
        .map(|id| (table.to_string(), (*id).clone(), "delete".to_string(), true))
        .collect();
    out.sort();
    out
}

/// RT-613: one delete per live row, seen by the unrestricted feed and, for its
/// own rows only, by an owner-scoped one.
#[tokio::test]
async fn restore_dropping_a_table_logs_one_delete_per_live_row() {
    let kept = json!({ "fields": { "owner": { "type": "string" } }, "ownerField": "owner",
                       "indexes": [] });
    let gone = json!({ "fields": { "owner": { "type": "string" } }, "ownerField": "owner",
                       "softDelete": true, "indexes": [] });
    let h = H::new(json!({ "kept": kept })).await;
    let version = first_version(&h).await;
    h.push(json!({ "kept": kept, "gone": gone })).await;
    let scoped = h.mint(json!({ "owner": "alice" })).await;
    let mine = h.insert("gone", json!({ "owner": "alice" })).await;
    let theirs = h.insert("gone", json!({ "owner": "bob" })).await;
    let soft = h.insert("gone", json!({ "owner": "alice" })).await;
    let (status, body) = h
        .api(
            "/api/mutate",
            &h.token,
            json!({ "txn": { "steps": [{ "op": "delete", "table": "gone", "id": soft }] } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let since = rtdb_server::change_log::head(&h.state.pool, h.name())
        .await
        .expect("head")
        .seq;

    restore(&h, version).await;

    assert_eq!(
        summary(&feed(&h, &h.token, since).await),
        deletes("gone", &[&mine, &theirs])
    );
    assert_eq!(
        summary(&feed(&h, &scoped, since).await),
        deletes("gone", &[&mine])
    );
}

// ---- r3-sql-schema-09: changeType to int64 takes a whole float -------------

#[tokio::test]
async fn change_type_to_int64_keeps_whole_floats() {
    let h = H::new(json!({ "t": { "fields": {
        "n": { "type": "number" }, "k": { "type": "string" } } } }))
    .await;
    for (k, n) in [
        ("int", json!(5)),
        ("float", json!(7.0)),
        ("exp", json!(1e3)),
    ] {
        h.insert("t", json!({ "k": k, "n": n })).await;
    }
    h.migrate(json!([{ "op": "changeType", "table": "t", "field": "n",
        "to": { "type": "int64" }, "cast": "toInt64" }]))
        .await;
    let mut got: Vec<(String, String)> = h
        .query(json!({ "table": "t" }))
        .await
        .iter()
        .map(|d| {
            (
                d["k"].as_str().expect("k").to_string(),
                d["n"].as_str().expect("int64").to_string(),
            )
        })
        .collect();
    got.sort();
    let want = [("exp", "1000"), ("float", "7"), ("int", "5")];
    assert_eq!(got, want.map(|(k, n)| (k.to_string(), n.to_string())));
}

// ---- r3-sql-schema-12: legacy evalExpr keeps the declared type -------------

/// Applies a legacy `evalExpr` under a throwaway role confined to the database,
/// which the raw-SQL arm requires, and returns the rows it left. Everything,
/// the role included, is rolled back.
async fn legacy_eval(
    h: &H,
    set: &str,
    expr: &str,
) -> Result<Vec<Value>, rtdb_server::error::RtDbError> {
    let directives: Vec<rtdb_server::migrate::Directive> = serde_json::from_value(json!([
        { "op": "evalExpr", "table": "t", "set": set, "expr": expr }
    ]))
    .expect("directives");
    let schema = rtdb_server::db::load_schema(&h.state.pool, h.name())
        .await
        .expect("load schema")
        .expect("pushed schema");
    let derived = rtdb_server::migrate::plan_migration(&schema, &directives).expect("plan");
    let role = format!("rtdb_t{}", uuid::Uuid::now_v7().simple());
    let schema_name = format!("db_{}", h.name());
    let mut tx = h.state.pool.begin().await.expect("begin");
    for sql in [
        format!("CREATE ROLE \"{role}\" NOLOGIN NOSUPERUSER"),
        format!("GRANT USAGE ON SCHEMA \"{schema_name}\" TO \"{role}\""),
        format!("GRANT SELECT, UPDATE ON ALL TABLES IN SCHEMA \"{schema_name}\" TO \"{role}\""),
        format!("SET LOCAL ROLE \"{role}\""),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *tx)
            .await
            .expect("confine the transaction");
    }
    let applied =
        rtdb_server::migrate::apply_migration(&mut tx, h.name(), &directives, &derived, false)
            .await;
    let docs = match applied {
        Ok(_) => Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT doc FROM \"{schema_name}\".\"t_t\""
        )))
        .fetch_all(&mut *tx)
        .await
        .expect("docs")),
        Err(err) => Err(err),
    };
    tx.rollback().await.expect("rollback");
    docs
}

#[tokio::test]
async fn legacy_eval_expr_keeps_the_declared_type_and_constraints() {
    let h = H::new(json!({ "t": {
        "fields": { "k": { "type": "string" }, "n": { "type": "number" } },
        "constraints": { "n": { "max": 10 } }
    } }))
    .await;
    h.insert("t", json!({ "k": "a", "n": 1 })).await;

    for (set, expr) in [("k", "doc"), ("k", "5"), ("n", "500")] {
        let err = legacy_eval(&h, set, expr)
            .await
            .expect_err("the value does not fit the field");
        assert_eq!(
            err.code,
            rtdb_server::error::ErrorCode::SchemaViolation,
            "{set} = {expr}: {}",
            err.message
        );
    }

    let docs = legacy_eval(&h, "k", "upper(doc->>'k')")
        .await
        .expect("a fitting value applies");
    assert_eq!(docs[0]["k"], "A");
}
