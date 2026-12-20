//! Hot-config live reload (`PATCH /admin/config`) — server integration tests.
//!
//! `admin_test.rs` covers `GET /admin/config` (redaction + the SEC-108 gate);
//! until now no integration test PATCHed the endpoint. These close that gap:
//! multi-field happy path round-tripped through GET, quota-cap patching, the
//! live-reload proof (a patched `maxTablesPerDb` is consumed by the push-schema
//! enforcement path, not just echoed back), the 400 validation surface, and the
//! admin gate.
//!
//! Each test spawns its own app: hot config lives per-`AppState` behind an
//! `ArcSwap`, so a PATCH in one test must not leak into another's. The PATCH
//! also persists the merged row to `rtdb_config`, but no test AppState ever
//! loads it (`load_hot` runs only in `main.rs`), so the shared single-row table
//! cannot carry state between tests.

use std::net::SocketAddr;

use crate::common::{admin_get, admin_post, spawn_app, test_state, wrap_test_db};
use rtdb_server::db;

/// A PATCH helper, mirroring `crate::common::admin_post` (POST-only): bearer-authed
/// with the test admin key `crate::common::test_config` seeds. The PATCH
/// persists the merged row to the GLOBAL `rtdb_config`, so the send holds the
/// harness row guard (`config_row_guard`) — without it a hot-config patch interleaving into
/// config_convergence_test's held span overwrites the values that test is
/// polling for (the CI-red flake).
async fn admin_patch(addr: SocketAddr, path: &str, body: serde_json::Value) -> reqwest::Response {
    let _row = crate::common::cluster::config_row_guard().await;
    reqwest::Client::new()
        .patch(format!("http://{addr}{path}"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&body)
        .send()
        .await
        .expect("send admin request")
}

/// GETs `/admin/config` and returns its `hot` object (the camelCase wire form
/// of `HotConfig` — hot values are shown in full, unlike the masked boot
/// fields).
async fn hot_via_get(addr: SocketAddr) -> serde_json::Value {
    let resp = admin_get(addr, "/admin/config").await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("config json");
    assert!(
        body["hot"].is_object(),
        "config response carries a hot object: {body}"
    );
    body["hot"].clone()
}

/// Copied inline from `server/tests/quota_test.rs:28` because it is not in
/// `common`. Table count is the only knob the cap check reads, so bare
/// single-field tables suffice.
fn schema_with_n_tables(n: usize) -> serde_json::Value {
    let mut tables = serde_json::Map::new();
    for i in 0..n {
        tables.insert(
            format!("t{i}"),
            serde_json::json!({ "fields": { "name": { "type": "string" } } }),
        );
    }
    serde_json::json!({ "tables": tables })
}

// A multi-field PATCH applies every provided field (each fully replaces the
// prior value), and both the PATCH response and a follow-up GET report them in
// `hot`. Origin entries are trimmed and empties dropped by the handler before
// validation, so the round-tripped list is the cleaned one.
#[tokio::test]
async fn patch_applies_multiple_fields_and_get_round_trips() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;

    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({
            "allowedOrigins": ["https://one.example", "  https://two.example:8443  ", ""],
            "sessionTtlDays": 7,
            "idempotencyTtlMs": 60_000,
            "perTokenRpm": 600,
            "perDbRpm": 6000,
        }),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    // The PATCH response is the same redacted config GET returns.
    let patched: serde_json::Value = resp.json().await?;
    assert_eq!(patched["hot"]["sessionTtlDays"], serde_json::json!(7));

    let hot: serde_json::Value = hot_via_get(addr).await;
    assert_eq!(
        hot["allowedOrigins"],
        serde_json::json!(["https://one.example", "https://two.example:8443"])
    );
    assert_eq!(hot["sessionTtlDays"], serde_json::json!(7));
    assert_eq!(hot["idempotencyTtlMs"], serde_json::json!(60_000));
    assert_eq!(hot["perTokenRpm"], 600);
    assert_eq!(hot["perDbRpm"], 6000);
    Ok(())
}

// Quota caps (ENH-011) are patchable hot fields like the original four: a low
// non-zero `maxTablesPerDb` round-trips through the redacted config (0 would
// mean unlimited, the seed default, so it proves nothing).
#[tokio::test]
async fn patch_max_tables_per_db_round_trips() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;

    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 2}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let hot: serde_json::Value = hot_via_get(addr).await;
    assert_eq!(hot["maxTablesPerDb"], serde_json::json!(2));
    Ok(())
}

// THE live-reload proof: PATCH swaps the `ArcSwap<HotConfig>` that the
// enforcement path re-loads per request — the admin push-schema handler reads
// `state.runtime.hot.load().max_tables_per_db` before every push
// (`admin/dbs.rs`), and the cap rejects a schema whose table count exceeds it
// (`SchemaDef::check_table_quota`). With the cap PATCHed to 2 a 3-table push
// fails 507 QUOTA_EXCEEDED; after PATCHing the cap to 5 the SAME push succeeds.
// That round trip is only possible if the swap is actually consumed by
// enforcement, not just echoed back by GET.
#[tokio::test]
async fn patched_table_cap_is_enforced_live_and_raising_it_unblocks() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // Created directly (not via `fresh_db`, which pushes the 2-table kanban
    // fixture), so wrap for RAII cleanup — mirrors `quota_test.rs`.
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    db::create_database(&state.pool, db.as_str()).await?;

    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 2}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // 2 tables: at cap -> ok.
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema_with_n_tables(2) }),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    // 3 tables: over cap -> 507 INSUFFICIENT_STORAGE (QUOTA_EXCEEDED).
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema_with_n_tables(3) }),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::INSUFFICIENT_STORAGE);
    let body: serde_json::Value = r.json().await?;
    assert_eq!(body["code"], "QUOTA_EXCEEDED");

    // Raise the cap live; the SAME over-cap push now succeeds.
    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 5}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema_with_n_tables(3) }),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    Ok(())
}

// RT-123: a db that already sits over a LOWERED `maxTablesPerDb` cap keeps
// running table-count-neutral schema work. The cap bounds table COUNT, so only
// a push that would GROW the db past the cap is rejected: re-pushing the
// identical schema and a renameField migrate both succeed at 3 tables / cap 2,
// while adding a 4th table answers 507 QUOTA_EXCEEDED.
#[tokio::test]
async fn over_cap_db_admits_table_count_neutral_schema_work() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    db::create_database(&state.pool, db.as_str()).await?;

    // Build the over-cap state while the cap is unset (0 = unlimited).
    let schema3 = schema_with_n_tables(3);
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema3 }),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    // Lower the cap below the live table count.
    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 2}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Table-count-neutral re-push of the identical schema -> admitted (the
    // pre-fix code answered 507 QUOTA_EXCEEDED here).
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema3 }),
    )
    .await;
    assert_eq!(
        r.status(),
        reqwest::StatusCode::OK,
        "identical re-push at 3 tables / cap 2 must be admitted"
    );

    // renameField is table-count-neutral too (was 507 before the fix).
    let r = admin_post(
        addr,
        &format!("/admin/db/{db}/migrate"),
        serde_json::json!({
            "directives": [
                {"op": "renameField", "table": "t2", "from": "name", "to": "renamed"}
            ]
        }),
    )
    .await;
    assert_eq!(
        r.status(),
        reqwest::StatusCode::OK,
        "renameField at 3 tables / cap 2 must be admitted"
    );

    // Growth past the cap is still rejected.
    let r = admin_post(
        addr,
        "/admin/push-schema",
        serde_json::json!({ "db": db.as_str(), "schema": schema_with_n_tables(4) }),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::INSUFFICIENT_STORAGE);
    let body: serde_json::Value = r.json().await?;
    assert_eq!(body["code"], "QUOTA_EXCEEDED");

    // Restore the cap so the persisted hot row does not pin 2 on the shared
    // dev Postgres (`load_hot` only runs in a real server, not these tests).
    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 0}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

// Restore applies the ABSOLUTE `maxTablesPerDb` cap to its target snapshot (the
// push/migrate growth-only exemption does not apply: a restore target over the
// live cap is rejected even when it is no larger than the live schema), while a
// SMALLER target that fits the cap restores fine. cap 0 (unlimited) admits any
// target.
#[tokio::test]
async fn restore_schema_enforces_absolute_table_cap() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = wrap_test_db(format!("t{}", uuid::Uuid::now_v7().simple()));
    db::create_database(&state.pool, db.as_str()).await?;

    let name = db.as_str().to_owned();
    let push = |n: usize| {
        admin_post(
            addr,
            "/admin/push-schema",
            serde_json::json!({ "db": name, "schema": schema_with_n_tables(n) }),
        )
    };
    let latest_version = || async {
        let body: serde_json::Value = admin_get(addr, &format!("/admin/db/{name}/schema/history"))
            .await
            .json()
            .await
            .expect("history json");
        body["entries"][0]["version"].as_i64().expect("version")
    };
    let restore = |version: i64| {
        let name = name.clone();
        async move {
            admin_post(
                addr,
                &format!("/admin/db/{name}/schema/restore"),
                serde_json::json!({ "version": version, "confirm": name }),
            )
            .await
        }
    };

    // Cap unset (0 = unlimited): push v1 (1 table) and v2 (4 tables).
    assert_eq!(push(1).await.status(), reqwest::StatusCode::OK);
    let v1 = latest_version().await;
    assert_eq!(push(4).await.status(), reqwest::StatusCode::OK);
    let v2 = latest_version().await;

    // Unlimited cap: restoring to the 4-table snapshot is admitted (no-op shape).
    let r = restore(v2).await;
    assert_eq!(r.status(), reqwest::StatusCode::OK, "{:?}", r.text().await);

    // Lower the cap below v2's table count while the live schema IS v2.
    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 2}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Restoring to v2 (4 tables > cap 2) is rejected, even though it does not
    // grow the db.
    let r = restore(v2).await;
    assert_eq!(r.status(), reqwest::StatusCode::INSUFFICIENT_STORAGE);
    let body: serde_json::Value = r.json().await?;
    assert_eq!(body["code"], "QUOTA_EXCEEDED");

    // Restoring to the smaller v1 (1 table <= cap 2) shrinks the db and works.
    let r = restore(v1).await;
    assert_eq!(r.status(), reqwest::StatusCode::OK, "{:?}", r.text().await);
    let live: serde_json::Value = admin_get(addr, &format!("/admin/dbs/{db}/schema"))
        .await
        .json()
        .await?;
    assert_eq!(live["tables"].as_object().map(|t| t.len()), Some(1));

    // Restore the cap so the persisted hot row does not pin 2 on the shared
    // dev Postgres.
    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"maxTablesPerDb": 0}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

// Every invalid PATCH is 400 BAD_REQUEST and leaves the hot config untouched:
// validation runs on the merged copy and the ArcSwap is only stored after the
// row persists, so a rejected PATCH cannot partially apply the other fields it
// carried either. `maxFileSize` over the ceiling uses the literal value of
// `HARD_MAX_FILE_SIZE` in `src/config.rs` (2 GiB, `2 * 1024 * 1024 * 1024`) —
// the constant is `pub(crate)`, invisible to an integration test. An origin
// without a scheme (`not-an-origin`) fails `HotConfig::origins_valid`, which
// accepts only `http(s)://host[:port]`. An unknown field is a
// `deny_unknown_fields` deserialization failure, mapped to 400 by the `ApiJson`
// extractor.
#[tokio::test]
async fn invalid_patches_are_400_and_change_nothing() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;

    let hot_before: serde_json::Value = hot_via_get(addr).await;

    let cases: Vec<serde_json::Value> = vec![
        serde_json::json!({"sessionTtlDays": 0}),
        serde_json::json!({"idempotencyTtlMs": 0}),
        serde_json::json!({"idempotencyTtlMs": -1}),
        serde_json::json!({"maxFileSize": 0}),
        serde_json::json!({"maxFileSize": 2 * 1024 * 1024 * 1024u64 + 1}),
        serde_json::json!({"allowedOrigins": ["https://ok.example", "not-an-origin"]}),
        serde_json::json!({"bogusField": 1}),
        serde_json::json!({"perTokenRpm": -1}),
        serde_json::json!({"perDbRpm": -1}),
        serde_json::json!({"perTokenRpm": 4294967296u64}),
        serde_json::json!({"perDbRpm": 4294967296u64}),
        serde_json::json!({"perTokenRpm": 1.5}),
        serde_json::json!({"perDbRpm": "100"}),
    ];
    for body in &cases {
        let resp = admin_patch(addr, "/admin/config", body.clone()).await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "case must be rejected: {body}"
        );
        let error: serde_json::Value = resp.json().await?;
        assert_eq!(
            error["code"], "BAD_REQUEST",
            "case must carry the BAD_REQUEST envelope: {body}"
        );
    }

    let hot_after: serde_json::Value = hot_via_get(addr).await;
    assert_eq!(
        hot_after, hot_before,
        "rejected PATCHes must not change any hot value"
    );

    // RT-021: these rules are shared with the env seed (`HotConfig::from_env`),
    // so the message a PATCH returns is the one a boot with the same value in
    // `RTDB_IDEMPOTENCY_TTL_MS` exits with.
    let resp = admin_patch(
        addr,
        "/admin/config",
        serde_json::json!({"idempotencyTtlMs": -1}),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let error: serde_json::Value = resp.json().await?;
    assert_eq!(error["message"], "idempotencyTtlMs must be > 0");
    Ok(())
}

// PATCH /admin/config is gated by the same path-based admin middleware as every
// /admin route (SEC-108): a missing bearer and a wrong bearer are both 401
// before the handler runs.
#[tokio::test]
async fn patch_config_requires_admin() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;

    // Missing bearer -> 401.
    let resp = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/config"))
        .json(&serde_json::json!({"sessionTtlDays": 7}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Wrong bearer -> 401 + the RtDbError envelope.
    let resp = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/config"))
        .header("Authorization", "Bearer wrong-key")
        .json(&serde_json::json!({"sessionTtlDays": 7}))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let body: serde_json::Value = resp.json().await?;
    assert_eq!(body["code"], "UNAUTHORIZED");
    Ok(())
}

#[tokio::test]
async fn rate_limit_patch_accepts_unsigned_bounds() -> anyhow::Result<()> {
    let addr = spawn_app(test_state().await).await;
    for limit in [0u32, u32::MAX] {
        let resp = admin_patch(
            addr,
            "/admin/config",
            serde_json::json!({
                "perTokenRpm": limit, "perDbRpm": limit
            }),
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["hot"]["perTokenRpm"], limit);
        assert_eq!(body["hot"]["perDbRpm"], limit);
    }
    Ok(())
}

// IMP-003: `hotSources` names the effective source per hot field — "env"
// while the running value equals the env seed, "persisted" once the
// `rtdb_config` row diverges from it (env edits to that knob no longer
// apply). The contract is checked as the invariant itself (source == env
// iff seed == effective) rather than hardcoded values, because the test
// process legitimately carries env (e.g. RTDB_ALLOWED_ORIGINS) that the
// fresh in-memory state may not mirror.
#[tokio::test]
async fn get_config_reports_per_field_hot_sources() -> anyhow::Result<()> {
    // The persisted hot row is GLOBAL across the shared dev Postgres: hold
    // the row guard for the whole body so a parallel PATCH test cannot write
    // the row between this test's reads (same discipline as the patch tests
    // above).
    let _row = crate::common::cluster::config_row_guard().await;
    let state = test_state().await;
    let addr = spawn_app(state).await;

    let env_seed = rtdb_server::config::HotConfig::from_env().expect("env valid");
    let get = || async {
        let resp = admin_get(addr, "/admin/config").await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = resp.json().await.expect("config json");
        body
    };
    let expected_for = |seed: u64, effective: u64| {
        if seed == effective {
            "env"
        } else {
            "persisted"
        }
    };

    let body = get().await;
    let src = body["hotSources"].clone();
    let keys = [
        "allowedOrigins",
        "sessionTtlDays",
        "maxFileSize",
        "idempotencyTtlMs",
        "maxTablesPerDb",
        "maxStorageBytesPerDb",
        "maxSubsPerDb",
        "changeLogMaxRows",
        "perTokenRpm",
        "perDbRpm",
    ];
    for key in keys {
        let v = src[key].as_str().expect("source is a string");
        assert!(
            v == "env" || v == "persisted",
            "{key} source must be env|persisted, got {v}"
        );
    }
    // Spot-check the invariant on the numeric knobs (string/list fields are
    // covered by the same code path via the macro).
    assert_eq!(
        src["perTokenRpm"],
        expected_for(
            env_seed.per_token_rpm as u64,
            body["hot"]["perTokenRpm"].as_u64().expect("num")
        )
    );
    assert_eq!(
        src["perDbRpm"],
        expected_for(
            env_seed.per_db_rpm as u64,
            body["hot"]["perDbRpm"].as_u64().expect("num")
        )
    );

    // PATCH one field: only that field's source flips to "persisted"; every
    // untouched field keeps its prior source. Raw request on purpose —
    // `admin_patch` re-takes the non-reentrant config_row_guard this test
    // already holds, which would deadlock.
    let patched = reqwest::Client::new()
        .patch(format!("http://{addr}/admin/config"))
        .header("Authorization", "Bearer test-admin-key")
        .json(&serde_json::json!({"perTokenRpm": 7777}))
        .send()
        .await
        .expect("send patch")
        .json::<serde_json::Value>()
        .await
        .expect("patch response json");
    assert_eq!(patched["hotSources"]["perTokenRpm"], "persisted");
    let body = get().await;
    assert_eq!(body["hotSources"]["perTokenRpm"], "persisted");
    Ok(())
}

// IMP-011(a): wrong-typed PATCH bodies answer agent-friendly messages that
// name the field and its accepted range — not serde's Rust-type text
// ("invalid value: integer `-1`, expected u32 at line 1 column 17").
#[tokio::test]
async fn patch_config_type_errors_name_the_field_and_range() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state).await;
    let cases: Vec<(serde_json::Value, &str)> = vec![
        (
            serde_json::json!({"perTokenRpm": -1}),
            "perTokenRpm must be an integer in [0, 4294967295]",
        ),
        (
            serde_json::json!({"perTokenRpm": 1.5}),
            "perTokenRpm must be an integer in [0, 4294967295]",
        ),
        (
            serde_json::json!({"perTokenRpm": 4294967296u64}),
            "perTokenRpm must be an integer in [0, 4294967295]",
        ),
        (
            serde_json::json!({"maxFileSize": "abc"}),
            "maxFileSize must be a non-negative integer",
        ),
        (
            serde_json::json!({"sessionTtlDays": "soon"}),
            "sessionTtlDays must be an integer",
        ),
        (
            serde_json::json!({"allowedOrigins": "nope"}),
            "allowedOrigins must be an array of strings",
        ),
        (
            serde_json::json!([]),
            "PATCH /admin/config expects a JSON object with camelCase hot-config field names",
        ),
        (
            serde_json::json!({"bogusField": 1}),
            "unknown field `bogusField`; valid fields:",
        ),
    ];
    for (body, needle) in cases {
        let resp = admin_patch(addr, "/admin/config", body).await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "body {needle}"
        );
        let err: serde_json::Value = resp.json().await.expect("error envelope");
        assert_eq!(err["code"], "BAD_REQUEST", "needle {needle}");
        let msg = err["message"].as_str().expect("message str");
        assert!(msg.contains(needle), "needle `{needle}`, got `{msg}`");
    }
    Ok(())
}
