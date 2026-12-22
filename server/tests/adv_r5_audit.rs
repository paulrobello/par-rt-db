// Round-5 adversarial fix-train regression tests (admin audit area).

use crate::common::{admin_get, fresh_db, rtdb_config_guard, spawn_app, test_state_with_audit};
use serde_json::{Value, json};
use std::net::SocketAddr;

async fn admin_patch(addr: SocketAddr, path: &str, body: Value) -> reqwest::StatusCode {
    reqwest::Client::new()
        .patch(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&body)
        .send()
        .await
        .expect("admin PATCH")
        .status()
}

async fn audit_entries(addr: SocketAddr, query: &str) -> anyhow::Result<Vec<Value>> {
    let resp = admin_get(addr, &format!("/admin/audit?{query}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    Ok(body["entries"].as_array().expect("entries array").clone())
}

/// IMP-069: flipping a per-db access switch names the action and db.
#[tokio::test]
async fn imp069_verified_email_flip_is_audited() -> anyhow::Result<()> {
    let state = test_state_with_audit().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;

    let path = format!("/admin/db/{}/verified-email-access", db.as_str());
    let status = admin_patch(addr, &path, json!({"enabled": true})).await;
    assert_eq!(status, reqwest::StatusCode::OK);

    let entries = audit_entries(addr, &format!("db={}", db.as_str())).await?;
    assert_eq!(entries.len(), 1, "{entries:?}");
    let entry = &entries[0];
    assert_eq!(entry["db"], json!(db.as_str()));
    assert_eq!(entry["op"], json!("verified-email-access"));
    assert_eq!(entry["source"], json!("admin"));
    assert_eq!(entry["principal"], json!("admin-key"));
    let summary: Value = serde_json::from_str(entry["docId"].as_str().expect("docId"))?;
    assert_eq!(summary, json!({"before": false, "after": true}));
    Ok(())
}

/// IMP-069: a rate-limit resize through `PATCH /admin/config` is audited.
#[tokio::test]
async fn imp069_config_resize_is_audited() -> anyhow::Result<()> {
    let state = test_state_with_audit().await;
    let _config_guard = rtdb_config_guard().await?;
    let addr = spawn_app(state.clone()).await;
    sqlx::query("DELETE FROM rtdb_config WHERE id = 1")
        .execute(&state.pool)
        .await?;

    // Large and unique: identifies this run's row in the shared table without
    // throttling anyone.
    let rpm = 1_000_000_000 + (uuid::Uuid::new_v4().as_u128() % 1_000_000) as u32;
    let status = admin_patch(addr, "/admin/config", json!({"perDbRpm": rpm})).await;
    sqlx::query("DELETE FROM rtdb_config WHERE id = 1")
        .execute(&state.pool)
        .await?;
    assert_eq!(status, reqwest::StatusCode::OK);

    let entries = audit_entries(addr, "source=admin&op=config&limit=1000").await?;
    let found = entries.iter().any(|entry| {
        entry["docId"]
            .as_str()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|summary| summary["perDbRpm"]["after"] == json!(rpm))
    });
    assert!(found, "no config audit row for perDbRpm={rpm}: {entries:?}");
    Ok(())
}
