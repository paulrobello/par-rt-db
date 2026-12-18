//! Regression tests from adversarial round 3 (build 72b17a36): the schema group.
//! One module of the single server integration-test binary (see main.rs).

use std::net::SocketAddr;

use crate::common::{admin_post, spawn_app, test_state, wrap_test_db};
use reqwest::StatusCode;
use serde_json::{Value, json};

/// A db created and schema-pushed over the admin HTTP surface, dropped (with
/// its schema) when `_db` goes out of scope.
struct Harness {
    addr: SocketAddr,
    name: String,
    _db: crate::common::TestDb,
}

async fn harness(schema: Value) -> Harness {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    let db = wrap_test_db(name.clone());
    let resp = admin_post(addr, "/admin/create-db", json!({ "name": name })).await;
    assert_eq!(resp.status(), StatusCode::OK, "create-db");
    let resp = admin_post(
        addr,
        "/admin/push-schema",
        json!({ "db": name, "schema": schema }),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK, "push-schema");
    Harness {
        addr,
        name,
        _db: db,
    }
}

impl Harness {
    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let resp = admin_post(self.addr, &format!("/admin/db/{}/{path}", self.name), body).await;
        let status = resp.status();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    async fn insert(&self, table: &str, doc: Value) -> (StatusCode, Value) {
        self.post(
            "mutate",
            json!({ "txn": { "steps": [{ "op": "insert", "table": table, "doc": doc }] } }),
        )
        .await
    }

    async fn rows(&self, table: &str) -> Vec<Value> {
        let (status, body) = self
            .post("query", json!({ "query": { "table": table } }))
            .await;
        assert_eq!(status, StatusCode::OK, "query: {body}");
        body["result"].as_array().cloned().unwrap_or_default()
    }

    async fn migrate(&self, directive: Value, dry_run: bool) -> (StatusCode, Value) {
        self.post(
            "migrate",
            json!({ "directives": [directive], "dryRun": dry_run }),
        )
        .await
    }
}

fn assert_client_error(status: StatusCode, body: &Value) {
    assert!(
        status.is_client_error(),
        "expected a 4xx, got {status}: {body}"
    );
}

// ---- RT-060: setDefault validates its value at plan time -------------------

fn set_default_schema() -> Value {
    json!({ "tables": { "t": {
        "fields": {
            "a": { "type": "string" },
            "i": { "type": "optional", "inner": { "type": "int64" } },
            "s": { "type": "optional", "inner": { "type": "string" } },
            "n": { "type": "optional", "inner": { "type": "number" } }
        },
        "constraints": { "n": { "min": 0 } }
    } } })
}

#[tokio::test]
async fn rt060_set_default_rejects_wrongly_typed_values_before_touching_rows() {
    let h = harness(set_default_schema()).await;
    let (status, body) = h.insert("t", json!({ "a": "x" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let bad: [(&str, Value); 4] = [
        ("i", json!("abc")),
        ("i", json!("99999999999999999999")),
        ("s", json!({ "x": [1, 2] })),
        ("n", json!(-1)),
    ];
    for (field, value) in bad {
        for dry_run in [true, false] {
            let (status, body) = h
                .migrate(
                    json!({ "op": "setDefault", "table": "t", "field": field, "value": value }),
                    dry_run,
                )
                .await;
            assert_client_error(status, &body);
            assert!(
                body["message"].as_str().unwrap_or_default().contains(field),
                "the error must name the field {field}: {body}"
            );
        }
    }

    let rows = h.rows("t").await;
    assert_eq!(rows.len(), 1);
    for field in ["i", "s", "n"] {
        assert!(
            rows[0].get(field).is_none(),
            "no row may be touched by a rejected setDefault, got {}",
            rows[0]
        );
    }
}

#[tokio::test]
async fn rt060_set_default_still_applies_a_valid_value() {
    let h = harness(set_default_schema()).await;
    let (status, body) = h.insert("t", json!({ "a": "x" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    for (field, value) in [("i", json!("42")), ("s", json!("hi")), ("n", json!(3))] {
        let (status, body) = h
            .migrate(
                json!({ "op": "setDefault", "table": "t", "field": field, "value": value }),
                false,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{field}: {body}");
    }
    let rows = h.rows("t").await;
    assert_eq!(rows[0]["i"], "42");
    assert_eq!(rows[0]["s"], "hi");
    assert_eq!(rows[0]["n"], 3);
}

// ---- RT-066: unknown keys on scalar field types ----------------------------

#[tokio::test]
async fn rt066_push_schema_and_preview_reject_unknown_keys_on_scalar_types() {
    let h =
        harness(json!({ "tables": { "ok": { "fields": { "a": { "type": "string" } } } } })).await;

    for tag in [
        "string", "number", "boolean", "null", "int64", "bytes", "any",
    ] {
        let schema = json!({ "tables": { "t": { "fields": {
            "n": { "type": tag, "optional": true }
        } } } });

        let resp = admin_post(
            h.addr,
            "/admin/push-schema",
            json!({ "db": h.name, "schema": schema }),
        )
        .await;
        let status = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        assert_eq!(status, StatusCode::BAD_REQUEST, "push {tag}: {body}");
        assert_eq!(body["code"], "BAD_REQUEST", "push {tag}: {body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("optional"),
            "push {tag} must name the unknown key: {body}"
        );

        let (status, body) = h.post("schema/preview", json!({ "schema": schema })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "preview {tag}: {body}");
    }

    let (status, body) = h
        .post(
            "schema/preview",
            json!({ "schema": { "tables": {
                "ok": { "fields": { "a": { "type": "string" } } },
                "t": { "fields": { "n": { "type": "optional", "inner": { "type": "int64" } } } }
            } } }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a valid optional still previews: {body}"
    );
}

// ---- RT-052: int64 accepts only the canonical decimal spelling -------------

#[tokio::test]
async fn rt052_int64_rejects_non_canonical_decimal_strings() {
    let h = harness(json!({ "tables": { "t": {
        "fields": { "n": { "type": "int64" } },
        "indexes": [{ "name": "by_n", "fields": ["n"] }]
    } } }))
    .await;

    for bad in [
        "+5", "005", "-0", "-00", "+0", "00", "-05", " 5", "5 ", "0x10", "1e3",
    ] {
        let (status, body) = h.insert("t", json!({ "n": bad })).await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{bad:?} must be rejected: {body}"
        );
        assert_eq!(body["code"], "SCHEMA_VIOLATION", "{bad:?}: {body}");
    }
    assert!(h.rows("t").await.is_empty());

    for good in [
        "0",
        "5",
        "-5",
        "10",
        "9223372036854775807",
        "-9223372036854775808",
    ] {
        let (status, body) = h.insert("t", json!({ "n": good })).await;
        assert_eq!(status, StatusCode::OK, "{good:?} must be accepted: {body}");
    }
    let mut stored: Vec<String> = h
        .rows("t")
        .await
        .iter()
        .map(|r| r["n"].as_str().unwrap_or_default().to_string())
        .collect();
    stored.sort();
    assert_eq!(stored.len(), 6);
    assert!(stored.contains(&"0".to_string()));
}

// The canonical rule also governs query binds: an `eq` on an int64 field
// rejects a non-canonical spelling on the typed-column and the jsonb path.
#[tokio::test]
async fn rt052_eq_binds_reject_non_canonical_int64_strings() {
    let h = harness(json!({ "tables": { "t": {
        "fields": { "n": { "type": "int64" }, "m": { "type": "int64" } },
        "indexes": [{ "name": "by_n", "fields": ["n"] }]
    } } }))
    .await;
    let (status, body) = h.insert("t", json!({ "n": "5", "m": "5" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    for bad in ["+5", "05"] {
        let (status, body) = h
            .post(
                "query",
                json!({ "query": { "table": "t", "index": "by_n", "eq": [bad] } }),
            )
            .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "indexed eq {bad:?}: {body}"
        );
        let (status, body) = h
            .post(
                "query",
                json!({ "query": {
                    "table": "t", "filter": { "op": "eq", "field": "m", "value": bad }
                } }),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "filter eq {bad:?}: {body}");
    }

    let (status, body) = h
        .post(
            "query",
            json!({ "query": { "table": "t", "index": "by_n", "eq": ["5"] } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"].as_array().map(Vec::len), Some(1));
    let (status, body) = h
        .post(
            "query",
            json!({ "query": {
                "table": "t", "filter": { "op": "eq", "field": "m", "value": "5" }
            } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"].as_array().map(Vec::len), Some(1));
}

// A change-type coercion of a string to int64 accepts only the canonical
// spelling, like document validation and like every client engine.
#[tokio::test]
async fn rt052_change_type_to_int64_rejects_non_canonical_strings() {
    let h =
        harness(json!({ "tables": { "t": { "fields": { "v": { "type": "string" } } } } })).await;
    let (status, body) = h.insert("t", json!({ "v": "+5" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let id = body["results"][0]["id"].as_str().expect("id").to_string();

    let directive = json!({
        "op": "changeType", "table": "t", "field": "v",
        "to": { "type": "int64" }, "cast": "toInt64"
    });
    let (status, body) = h.migrate(directive.clone(), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["message"].as_str().unwrap_or_default().contains(&id),
        "{body}"
    );

    let (status, body) = h
        .post(
            "mutate",
            json!({ "txn": { "steps": [
                { "op": "patch", "table": "t", "id": id, "fields": { "v": "5" } }
            ] } }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h.migrate(directive, false).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = h.rows("t").await;
    assert_eq!(rows[0]["v"], "5");
}

// ---- RT-065: int64 aggregate result forms ------------------------------------

fn aggregate_schema() -> Value {
    json!({ "tables": { "ag": {
        "fields": {
            "g": { "type": "string" },
            "i": { "type": "int64" },
            "x": { "type": "number" }
        },
        "indexes": [
            { "name": "by_i", "fields": ["g", "i"] },
            { "name": "by_x", "fields": ["g", "x"] }
        ]
    } } })
}

async fn aggregate(h: &Harness, index: &str, aggregate: Value) -> (StatusCode, Value) {
    let (status, body) = h
        .post(
            "query",
            json!({ "query": { "table": "ag", "index": index, "eq": ["a"], "aggregate": aggregate } }),
        )
        .await;
    (status, body)
}

// An int64 `sum` is exact beyond the i64 range by contract: it is a decimal
// string, not an int64 value. A number `sum` past its range is a 400.
#[tokio::test]
async fn rt065_int64_sum_past_i64_max_is_exact_while_a_number_sum_overflows() {
    let h = harness(aggregate_schema()).await;
    for _ in 0..2 {
        let (status, body) = h
            .insert(
                "ag",
                json!({ "g": "a", "i": "9223372036854775807", "x": 1e308 }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    let (status, body) = aggregate(&h, "by_i", json!({ "op": "sum" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"], "18446744073709551614");

    let (status, body) = aggregate(&h, "by_x", json!({ "op": "sum" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "number sum: {body}");
    assert_eq!(body["message"], "value out of range");

    let (status, body) = aggregate(&h, "by_i", json!({ "op": "avg" })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["result"].is_number(), "avg is a JSON number: {body}");
}

// ---- RT-064: typed evalExpr arithmetic errors are 4xx ----------------------

fn eval_schema() -> Value {
    json!({ "tables": { "ev": { "fields": {
        "x": { "type": "number" },
        "y": { "type": "number" },
        "s": { "type": "optional", "inner": { "type": "string" } }
    } } } })
}

fn field(name: &str) -> Value {
    json!({ "op": "field", "field": name })
}

fn literal(value: Value) -> Value {
    json!({ "op": "literal", "value": value })
}

#[tokio::test]
async fn rt064_typed_eval_expr_arithmetic_errors_are_client_errors() {
    let h = harness(eval_schema()).await;
    let (status, body) = h.insert("ev", json!({ "x": 1e308, "y": 0 })).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let cases: [(&str, Value); 7] = [
        (
            "literal zero divisor",
            json!({ "op": "div", "left": field("x"), "right": literal(json!(0)) }),
        ),
        (
            "field divisor that is zero",
            json!({ "op": "div", "left": field("x"), "right": field("y") }),
        ),
        (
            "float overflow",
            json!({ "op": "mul", "left": field("x"), "right": literal(json!(10)) }),
        ),
        (
            "bool operand",
            json!({ "op": "add", "left": literal(json!(true)), "right": literal(json!(1)) }),
        ),
        (
            "string field operand",
            json!({ "op": "add", "left": field("s"), "right": literal(json!(1)) }),
        ),
        (
            "string field on the right",
            json!({ "op": "add", "left": literal(json!(1)), "right": field("s") }),
        ),
        (
            "object operand",
            json!({ "op": "sub", "left": field("x"), "right": literal(json!({ "a": 1 })) }),
        ),
    ];
    for (label, expr) in cases {
        for dry_run in [true, false] {
            let (status, body) = h
                .migrate(
                    json!({ "op": "evalExpr", "table": "ev", "set": "x", "expr": expr }),
                    dry_run,
                )
                .await;
            assert_client_error(status, &body);
            assert_ne!(body["code"], "INTERNAL", "{label}: {body}");
            assert!(
                body["message"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("evalExpr"),
                "{label} must name the directive: {body}"
            );
        }
    }

    let rows = h.rows("ev").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]["x"].as_f64(),
        Some(1e308),
        "a rejected evalExpr leaves the doc alone"
    );
}

#[tokio::test]
async fn rt064_typed_eval_expr_valid_arithmetic_still_applies() {
    let h = harness(eval_schema()).await;
    let (status, body) = h.insert("ev", json!({ "x": 6, "y": 3 })).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = h
        .migrate(
            json!({ "op": "evalExpr", "table": "ev", "set": "x",
                "expr": { "op": "div", "left": field("x"), "right": field("y") } }),
            false,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(h.rows("ev").await[0]["x"].as_f64(), Some(2.0));
}
