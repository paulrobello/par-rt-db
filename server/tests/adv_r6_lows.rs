//! Round-6 adversarial regressions: low-severity error-shape and strictness fixes.

use crate::common::{admin_post, fresh_db, spawn_app, test_state};
use reqwest::StatusCode;
use serde_json::{Value, json};

/// RT-360: `POST /api/schedule` and the in-txn `schedule` step answer the same
/// error for an undeclared table.
#[tokio::test]
async fn rt360_schedule_surfaces_agree_on_undeclared_table() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let db = db.as_str();
    let minted: Value = admin_post(addr, "/admin/mint-token", json!({"db": db, "name": "t"}))
        .await
        .json()
        .await?;
    let token = minted["token"].as_str().expect("token");
    let when = json!({"type": "afterMs", "ms": 3_600_000});
    let ghost = json!({"steps": [{"op": "insert", "table": "ghost", "doc": {}}]});

    let mut answers = Vec::new();
    for (path, body) in [
        (
            "/api/mutate",
            json!({"db": db, "txn": {"steps": [{"op": "schedule", "when": when, "txn": ghost}]}}),
        ),
        (
            "/api/schedule",
            json!({"db": db, "when": when, "txn": ghost}),
        ),
    ] {
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}{path}"))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await?;
        answers.push((resp.status(), resp.json::<Value>().await?));
    }
    let expected = (
        StatusCode::NOT_FOUND,
        json!({"code": "NOT_FOUND", "message": "table 'ghost' not found"}),
    );
    assert_eq!(answers[0], expected, "in-txn schedule step");
    assert_eq!(answers[1], expected, "standalone /api/schedule");
    Ok(())
}

/// IMP-080: `POST /admin/merge-users` refuses an undeclared field.
#[tokio::test]
async fn imp080_merge_users_rejects_unknown_field() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let resp = admin_post(
        addr,
        "/admin/merge-users",
        json!({
            "anonUserId": "nobody_xyz",
            "realUserId": "ghost_xyz",
            "confirm": "ghost_xyz",
            "bogusField": 123,
        }),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await?;
    assert_eq!(body["code"], json!("BAD_REQUEST"), "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.contains("bogusField")),
        "{body}"
    );
    Ok(())
}
