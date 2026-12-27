//! Round-5 adversarial regressions: ownership stamping and anon merge.

use crate::common::{test_state, wrap_test_db};
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::ddl::{pg_schema, push_schema};
use rtdb_server::error::ErrorCode;
use rtdb_server::query::{Query, QueryResult, execute_query};
use rtdb_server::schema::SchemaDef;
use rtdb_server::txn::Transaction;
use rtdb_server::txn::test_support::execute_txn;
use serde_json::{Value, json};
use sqlx::PgPool;

/// `docs` is owner + collaborators; `shared` adds an `authorize` predicate
/// whose `$user` equality names the owner field.
fn schema() -> SchemaDef {
    let table = json!({
        "fields": {
            "title": {"type": "string"},
            "owner": {"type": "string"},
            "editors": {"type": "array", "element": {"type": "string"}},
            "n": {"type": "number"}
        },
        "indexes": [{"name": "by_title", "fields": ["title"]}],
        "ownerField": "owner",
        "collaboratorsField": "editors"
    });
    let mut shared = table.clone();
    shared["authorize"] = json!({"op": "or", "exprs": [
        {"op": "eq", "field": "owner", "value": {"$user": true}},
        {"op": "contains", "field": "editors", "value": {"$user": true}}
    ]});
    serde_json::from_value(json!({"tables": {"docs": table, "shared": shared}})).expect("schema")
}

fn user(id: &str) -> PrincipalCtx {
    PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some(id.to_string()),
        ..Default::default()
    }
}

async fn run(
    pool: &PgPool,
    db: &str,
    ctx: &PrincipalCtx,
    step: Value,
) -> anyhow::Result<Vec<Value>> {
    let txn: Transaction = serde_json::from_value(json!({ "steps": [step] }))?;
    Ok(execute_txn(pool, db, &schema(), &txn, ctx, None)
        .await?
        .results)
}

/// The stored owner is still alice and alice can still read the row.
async fn assert_alice_owns(
    pool: &PgPool,
    db: &str,
    table: &str,
    id: &str,
    after: &str,
) -> anyhow::Result<()> {
    let q: Query = serde_json::from_value(json!({ "table": table, "get": id }))?;
    let QueryResult::Doc(Some(doc)) =
        execute_query(pool, db, &schema(), &q, &user("alice"), false).await?
    else {
        panic!("alice lost read access to {table} after {after}");
    };
    assert_eq!(doc["owner"], json!("alice"), "{table} after {after}");
    Ok(())
}

/// RT-265: no update path lets a collaborator take, or hand over, ownership.
#[tokio::test]
async fn rt265_collaborator_writes_keep_the_stored_owner() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&pool, &db, schema()).await?;
    let bob = user("bob");

    for table in ["docs", "shared"] {
        let inserted = run(
            &pool,
            &db,
            &user("alice"),
            json!({"op": "insert", "table": table,
                   "doc": {"title": "a", "owner": "x", "editors": ["bob"], "n": 1}}),
        )
        .await?;
        let id = inserted[0]["id"].as_str().expect("inserted id").to_string();

        let steps = [
            (
                "patch",
                json!({"op": "patch", "table": table, "id": id, "fields": {"title": "a"}}),
            ),
            (
                "forged patch",
                json!({"op": "patch", "table": table, "id": id, "fields": {"owner": "bob"}}),
            ),
            (
                "adjustCounter",
                json!({"op": "adjustCounter", "table": table, "id": id, "field": "n", "delta": 1}),
            ),
            (
                "replace without owner",
                json!({"op": "replace", "table": table, "id": id,
                       "doc": {"title": "a", "editors": ["bob"], "n": 1}}),
            ),
            (
                "forged replace",
                json!({"op": "replace", "table": table, "id": id,
                       "doc": {"title": "a", "owner": "bob", "editors": ["bob"], "n": 1}}),
            ),
            (
                "upsert update",
                json!({"op": "upsert", "table": table, "index": "by_title", "eq": ["a"],
                       "insert": {}, "patch": {"n": 5}}),
            ),
            (
                "patchByQuery",
                json!({"op": "patchByQuery", "table": table,
                       "filter": {"op": "eq", "field": "title", "value": "a"},
                       "patch": {"n": 9}}),
            ),
        ];
        for (label, step) in steps {
            run(&pool, &db, &bob, step).await?;
            assert_alice_owns(&pool, &db, table, &id, label).await?;
        }
    }
    Ok(())
}

/// RT-236: an unknown merge target is refused before anything is restamped.
#[tokio::test]
async fn rt236_merge_to_unknown_user_changes_nothing() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&pool, &name).await?;
    let db = wrap_test_db(name);
    push_schema(&pool, &db, schema()).await?;

    let anon = format!("anon_{}", uuid::Uuid::now_v7().simple());
    let ghost = format!("ghost_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, anonymous, created_at) \
         VALUES ($1, 'anonymous', NULL, TRUE, $2)",
    )
    .bind(&anon)
    .bind(db::now_ms())
    .execute(&pool)
    .await?;
    run(
        &pool,
        &db,
        &PrincipalCtx::bypass(),
        json!({"op": "insert", "table": "docs",
               "doc": {"title": "a", "owner": anon, "editors": [], "n": 1}}),
    )
    .await?;

    let err = rtdb_server::merge::merge_users(&state, &anon, &ghost)
        .await
        .expect_err("unknown target must be refused");
    assert_eq!(err.code, ErrorCode::NotFound);

    let (owner,): (String,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"doc\"->>'owner' FROM \"{}\".\"t_docs\"",
        pg_schema(&db)
    )))
    .fetch_one(&pool)
    .await?;
    assert_eq!(owner, anon);
    let (users,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon)
        .fetch_one(&pool)
        .await?;
    assert_eq!(users, 1);
    sqlx::query("DELETE FROM rtdb_auth.users WHERE id = $1")
        .bind(&anon)
        .execute(&pool)
        .await?;
    Ok(())
}

/// No `ownerField`: `owner` is protected only by being a `$user` leaf of the
/// `authorize` rule.
fn authorize_only_schema() -> SchemaDef {
    serde_json::from_value(json!({"tables": {"posts": {
        "fields": {
            "title": {"type": "string"},
            "owner": {"type": "optional", "inner": {"type": "string"}},
            "visibility": {"type": "string"},
            "n": {"type": "number"}
        },
        "indexes": [{"name": "by_title", "fields": ["title"]}],
        "authorize": {"op": "or", "exprs": [
            {"op": "eq", "field": "owner", "value": {"$user": true}},
            {"op": "eq", "field": "visibility", "value": "public"}
        ]}
    }}}))
    .expect("schema")
}

/// A non-owner admitted by the other `Or` arm edits the row without taking it.
#[tokio::test]
async fn authorize_only_non_owner_writes_cannot_take_the_row() -> anyhow::Result<()> {
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = authorize_only_schema();
    push_schema(&pool, &db, schema.clone()).await?;

    let exec = async |ctx: &PrincipalCtx, step: Value| {
        let txn: Transaction =
            serde_json::from_value(json!({ "steps": [step] })).expect("transaction");
        execute_txn(&pool, &db, &schema, &txn, ctx, None).await
    };
    let stored = async |id: &str| -> anyhow::Result<Value> {
        let q: Query = serde_json::from_value(json!({ "table": "posts", "get": id }))?;
        let QueryResult::Doc(Some(doc)) =
            execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?
        else {
            panic!("row {id} is gone");
        };
        Ok(doc)
    };
    let (alice, bob) = (user("alice"), user("bob"));

    // Titles differ so upsert and patchByQuery each target one row. The second
    // row is seeded without an owner, which only a bypass principal can do.
    for (title, seeder, doc, owner) in [
        (
            "owned",
            alice.clone(),
            json!({"title": "owned", "visibility": "public", "n": 1}),
            json!("alice"),
        ),
        (
            "unowned",
            PrincipalCtx::bypass(),
            json!({"title": "unowned", "visibility": "public", "n": 1}),
            Value::Null,
        ),
    ] {
        let inserted = exec(
            &seeder,
            json!({"op": "insert", "table": "posts", "doc": doc}),
        )
        .await?;
        let id = inserted.results[0]["id"]
            .as_str()
            .expect("inserted id")
            .to_string();

        let steps = [
            json!({"op": "patch", "table": "posts", "id": id, "fields": {"title": title}}),
            json!({"op": "patch", "table": "posts", "id": id, "fields": {"owner": "bob"}}),
            json!({"op": "adjustCounter", "table": "posts", "id": id, "field": "n", "delta": 1}),
            json!({"op": "replace", "table": "posts", "id": id,
                   "doc": {"title": title, "visibility": "public", "n": 1}}),
            json!({"op": "replace", "table": "posts", "id": id,
                   "doc": {"title": title, "owner": "bob", "visibility": "public", "n": 1}}),
            json!({"op": "upsert", "table": "posts", "index": "by_title", "eq": [title],
                   "insert": {}, "patch": {"owner": "bob", "n": 5}}),
            json!({"op": "patchByQuery", "table": "posts",
                   "filter": {"op": "eq", "field": "title", "value": title},
                   "patch": {"owner": "bob", "n": 9}}),
        ];
        for step in steps {
            exec(&bob, step.clone()).await?;
            assert_eq!(stored(&id).await?["owner"], owner, "after {step}");
        }
        assert_eq!(stored(&id).await?["n"], json!(9));

        let err = exec(
            &bob,
            json!({"op": "patch", "table": "posts", "id": id,
                   "fields": {"visibility": "private"}}),
        )
        .await
        .expect_err("a non-owner cannot make the row private");
        assert_eq!(err.code, ErrorCode::Forbidden);
        assert_eq!(stored(&id).await?["visibility"], json!("public"));

        if title == "owned" {
            exec(
                &alice,
                json!({"op": "patch", "table": "posts", "id": id,
                       "fields": {"owner": "bob", "visibility": "private"}}),
            )
            .await?;
            assert_eq!(stored(&id).await?["owner"], json!("alice"));
            let err = exec(
                &bob,
                json!({"op": "patch", "table": "posts", "id": id, "fields": {"title": "b"}}),
            )
            .await
            .expect_err("a private row is closed to non-owners");
            assert_eq!(err.code, ErrorCode::NotFound);
        }

        exec(
            &PrincipalCtx::bypass(),
            json!({"op": "patch", "table": "posts", "id": id, "fields": {"owner": "carol"}}),
        )
        .await?;
        assert_eq!(stored(&id).await?["owner"], json!("carol"));
    }
    Ok(())
}

/// `$email` variant of the authorize-only table: `ownerEmail` is protected by
/// being an `$email` leaf of the rule (follow-up 7, the `$email` twin of the
/// `$user` fix).
fn authorize_email_schema() -> SchemaDef {
    serde_json::from_value(json!({"tables": {"posts": {
        "fields": {
            "title": {"type": "string"},
            "ownerEmail": {"type": "optional", "inner": {"type": "string"}},
            "visibility": {"type": "string"},
            "n": {"type": "number"}
        },
        "indexes": [{"name": "by_title", "fields": ["title"]}],
        "authorize": {"op": "or", "exprs": [
            {"op": "eq", "field": "ownerEmail", "value": {"$email": true}},
            {"op": "eq", "field": "visibility", "value": "public"}
        ]}
    }}}))
    .expect("schema")
}

fn email_user(id: &str, email: &str) -> PrincipalCtx {
    PrincipalCtx {
        owner_scope: None,
        insert_values: None,
        user_id: Some(id.to_string()),
        email: Some(email.to_string()),
        ..Default::default()
    }
}

/// `$email`-compared fields stamp from the authenticated principal on insert,
/// and a caller admitted by another `Or` arm cannot claim the row by writing
/// its email field: patch strips it, replace and upsert-update keep the
/// stored value, and only a bypass principal reassigns.
#[tokio::test]
async fn authorize_email_fields_stamp_on_insert_and_survive_foreign_updates() -> anyhow::Result<()>
{
    let state = test_state().await;
    let pool = state.pool.clone();
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(&pool, &name).await?;
    let db = wrap_test_db(name);
    let schema = authorize_email_schema();
    push_schema(&pool, &db, schema.clone()).await?;

    let exec = async |ctx: &PrincipalCtx, step: Value| {
        let txn: Transaction =
            serde_json::from_value(json!({ "steps": [step] })).expect("transaction");
        execute_txn(&pool, &db, &schema, &txn, ctx, None).await
    };
    let stored = async |id: &str| -> anyhow::Result<Value> {
        let q: Query = serde_json::from_value(json!({ "table": "posts", "get": id }))?;
        let QueryResult::Doc(Some(doc)) =
            execute_query(&pool, &db, &schema, &q, &PrincipalCtx::bypass(), false).await?
        else {
            panic!("row {id} is gone");
        };
        Ok(doc)
    };
    let alice = email_user("alice", "alice@pardev.test");
    let bob = email_user("bob", "bob@pardev.test");

    // Insert: the client tries to claim bob's email; the stamp overwrites it
    // with the authenticated principal's.
    let id = {
        let outcome = exec(
            &alice,
            json!({"op": "insert", "table": "posts",
                   "doc": {"title": "seeded", "visibility": "public", "n": 1,
                           "ownerEmail": "bob@pardev.test"}}),
        )
        .await
        .expect("alice insert");
        outcome.results[0]["id"].as_str().expect("id").to_string()
    };
    let doc = stored(&id).await?;
    assert_eq!(
        doc["ownerEmail"].as_str(),
        Some("alice@pardev.test"),
        "the $email leaf stamps the authenticated email, not the client's claim"
    );

    // Bob (admitted via the public arm) patches ownerEmail to himself — the
    // field is stripped and the stored value survives.
    exec(
        &bob,
        json!({"op": "patch", "table": "posts", "id": id,
               "fields": {"title": "bob-patched", "ownerEmail": "bob@pardev.test"}}),
    )
    .await
    .expect("bob patch admitted via public arm");
    let doc = stored(&id).await?;
    assert_eq!(doc["title"].as_str(), Some("bob-patched"));
    assert_eq!(
        doc["ownerEmail"].as_str(),
        Some("alice@pardev.test"),
        "a foreign update must not take the row's email ownership"
    );

    // Replace keeps the stored email too.
    exec(
        &bob,
        json!({"op": "replace", "table": "posts", "id": id,
               "doc": {"title": "bob-replaced", "visibility": "public", "n": 2,
                       "ownerEmail": "bob@pardev.test"}}),
    )
    .await
    .expect("bob replace admitted via public arm");
    let doc = stored(&id).await?;
    assert_eq!(
        doc["ownerEmail"].as_str(),
        Some("alice@pardev.test"),
        "replace must keep the stored $email leaf value"
    );

    // Bypass reassigns freely.
    exec(
        &PrincipalCtx::bypass(),
        json!({"op": "patch", "table": "posts", "id": id,
               "fields": {"ownerEmail": "carol@pardev.test"}}),
    )
    .await
    .expect("bypass reassign");
    let doc = stored(&id).await?;
    assert_eq!(doc["ownerEmail"].as_str(), Some("carol@pardev.test"));

    let _ = db::drop_database(&pool, &db).await;
    Ok(())
}
