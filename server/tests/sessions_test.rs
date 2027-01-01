use crate::common::{admin_delete, admin_get, mint_user_session, spawn_app, test_state};
use rtdb_server::auth::Principal;
use rtdb_server::auth::session::{
    create_admin_session, create_session, delete_session_by_hash, delete_sessions_for_user,
    list_sessions, resolve_session, stamp_revoke_capability,
};
use rtdb_server::db::sha256_hex;
use serde_json::Value;

/// Stamps a capability pair onto a freshly minted session, the way the bearer
/// settlement path does: the stored verifier is sha256 of the client-only
/// secret, so `POST /auth/session/revoke` can confirm against it.
async fn stamp_capability(
    pool: &sqlx::PgPool,
    token: &str,
    suffix: impl std::fmt::Display,
    label: &str,
) {
    let secret = format!("secret-{label}-{suffix}");
    stamp_revoke_capability(
        pool,
        token,
        &format!("sid-{label}-{suffix}"),
        &sha256_hex(&secret),
    )
    .await
    .expect("stamp capability");
}

#[tokio::test]
async fn list_and_delete_sessions_works() -> anyhow::Result<()> {
    let state = test_state().await;
    let suffix = uuid::Uuid::now_v7().simple();
    let id_a = format!("u-list-a-{suffix}");
    let email_a = format!("a-{suffix}@example.com");
    let id_b = format!("u-list-b-{suffix}");
    let email_b = format!("b-{suffix}@example.com");

    mint_user_session(&state.pool, &id_a, &email_a).await;
    // second session, same user — inserted a tick later so created_at can differ
    mint_user_session(&state.pool, &id_a, &email_a).await;
    mint_user_session(&state.pool, &id_b, &email_b).await;

    // filter to user A — exactly the two we just seeded
    let for_a = list_sessions(&state.pool, Some(&id_a), 1000).await?;
    assert_eq!(for_a.len(), 2, "two sessions for user A");
    assert!(for_a.iter().all(|s| s.user_id == id_a));
    assert_eq!(for_a[0].email.as_deref(), Some(email_a.as_str()));

    // filter by email also works
    let by_email = list_sessions(&state.pool, Some(&email_b), 1000).await?;
    assert_eq!(by_email.len(), 1);

    // newest-first ordering
    assert!(for_a[0].created_at >= for_a[1].created_at);

    // revoke one of A's sessions by hash (fetched from the list, not recomputed)
    let real_hash = for_a[0].token_hash.clone();
    let n = delete_session_by_hash(&state.pool, &real_hash).await?;
    assert_eq!(n, 1);
    assert_eq!(
        list_sessions(&state.pool, Some(&id_a), 1000).await?.len(),
        1
    );

    // revoke all remaining for A
    let n = delete_sessions_for_user(&state.pool, &id_a).await?;
    assert_eq!(n, 1);
    assert_eq!(
        list_sessions(&state.pool, Some(&id_a), 1000).await?.len(),
        0
    );

    // idempotent: deleting a gone hash is 0, not an error
    assert_eq!(delete_session_by_hash(&state.pool, &real_hash).await?, 0);
    Ok(())
}

/// `users.name` is read back onto the resolved principal, which is what makes
/// `AuthedUser.name` non-null on `/auth/me`, the WS `authOk` frame, and every
/// presence member — they all serialize the same principal.
#[tokio::test]
async fn resolve_session_carries_the_stored_display_name() -> anyhow::Result<()> {
    let state = test_state().await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-name-{suffix}");
    let email = format!("name-{suffix}@example.com");
    mint_user_session(&state.pool, &user_id, &email).await;
    sqlx::query("UPDATE rtdb_auth.users SET name = $1 WHERE id = $2")
        .bind("Ada Lovelace")
        .bind(&user_id)
        .execute(&state.pool)
        .await?;

    let token = create_session(&state.pool, &user_id, 1).await?;
    let principal = resolve_session(&state.pool, &token)
        .await?
        .expect("session resolves");
    match principal {
        Principal::User { name, .. } => assert_eq!(name.as_deref(), Some("Ada Lovelace")),
        Principal::Machine { .. } => panic!("a session must resolve to a user principal"),
    }

    // A user with no stored name stays null rather than borrowing `login`.
    let bare_id = format!("u-noname-{suffix}");
    let bare_email = format!("noname-{suffix}@example.com");
    mint_user_session(&state.pool, &bare_id, &bare_email).await;
    let bare_token = create_session(&state.pool, &bare_id, 1).await?;
    let bare = resolve_session(&state.pool, &bare_token)
        .await?
        .expect("session resolves");
    match bare {
        Principal::User { name, .. } => assert_eq!(name, None),
        Principal::Machine { .. } => panic!("a session must resolve to a user principal"),
    }
    Ok(())
}

/// The admin session list surfaces the display name alongside `login`, so an
/// operator UI can prefer it without a second lookup.
#[tokio::test]
async fn list_sessions_surfaces_the_display_name() -> anyhow::Result<()> {
    let state = test_state().await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-listname-{suffix}");
    let email = format!("listname-{suffix}@example.com");
    mint_user_session(&state.pool, &user_id, &email).await;
    sqlx::query("UPDATE rtdb_auth.users SET name = $1 WHERE id = $2")
        .bind("Grace Hopper")
        .bind(&user_id)
        .execute(&state.pool)
        .await?;

    let rows = list_sessions(&state.pool, Some(&user_id), 1000).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name.as_deref(), Some("Grace Hopper"));
    Ok(())
}

#[tokio::test]
async fn admin_can_list_revoke_one_and_revoke_all_sessions() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let id = format!("u-http-{suffix}");
    let email = format!("http-{suffix}@example.com");
    mint_user_session(&state.pool, &id, &email).await;
    mint_user_session(&state.pool, &id, &email).await;

    // GET list (server-wide, filtered by user)
    let resp = admin_get(addr, &format!("/admin/sessions?user={id}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    let sessions = body["sessions"].as_array().expect("sessions array");
    assert_eq!(sessions.len(), 2);
    assert!(sessions[0]["tokenHash"].is_string());

    // DELETE one by hash
    let hash = sessions[0]["tokenHash"].as_str().unwrap();
    let resp = admin_delete(addr, &format!("/admin/sessions/{hash}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(list_sessions(&state.pool, Some(&id), 1000).await?.len(), 1);

    // DELETE all for user (bare path + ?user=)
    let resp = admin_delete(addr, &format!("/admin/sessions?user={id}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["revoked"], 1);
    assert_eq!(list_sessions(&state.pool, Some(&id), 1000).await?.len(), 0);
    Ok(())
}

#[tokio::test]
async fn sessions_endpoints_require_admin() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    // no admin bearer
    let resp = reqwest::get(format!("http://{addr}/admin/sessions")).await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let resp = reqwest::Client::new()
        .delete(format!("http://{addr}/admin/sessions?user=anyone"))
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn revoke_all_without_user_is_bad_request() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let resp = admin_delete(addr, "/admin/sessions").await; // no ?user=
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    // both scopes at once is equally refused
    let resp = admin_delete(addr, "/admin/sessions?user=abc&expired=true").await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn admin_can_remove_all_expired_sessions() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let id = format!("u-exp-{suffix}");
    let email = format!("exp-{suffix}@example.com");

    // Two live user sessions; one to be expired in place.
    let tok_live = mint_user_session(&state.pool, &id, &email).await;
    let tok_dead = mint_user_session(&state.pool, &id, &email).await;
    let dead_hash = sha256_hex(&tok_dead);
    sqlx::query("UPDATE rtdb_auth.sessions SET expires_at = 1 WHERE token_hash = $1")
        .bind(&dead_hash)
        .execute(&state.pool)
        .await?;

    // An expired admin-key login row too — the list unions both tables, so
    // the cleanup must sweep both.
    let admin_tok = create_admin_session(&state.pool, 30).await?;
    sqlx::query("UPDATE rtdb_auth.admin_sessions SET expires_at = 1 WHERE token_hash = $1")
        .bind(sha256_hex(&admin_tok))
        .execute(&state.pool)
        .await?;

    let resp = admin_delete(addr, "/admin/sessions?expired=true").await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["ok"], serde_json::json!(true));
    // The sweep is instance-wide and tests share one Postgres, so other
    // binaries' expired rows may ride along — assert the floor, then the
    // per-row outcomes below (which are isolated to this test's ids).
    assert!(
        body["revoked"].as_u64().unwrap_or(0) >= 2,
        "at least this test's expired user row + expired admin row"
    );

    // The live session survives; the expired ones are gone.
    let remaining = list_sessions(&state.pool, Some(&id), 1000).await?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].token_hash, sha256_hex(&tok_live));
    let admin_row: Option<(String,)> =
        sqlx::query_as("SELECT token_hash FROM rtdb_auth.admin_sessions WHERE token_hash = $1")
            .bind(sha256_hex(&admin_tok))
            .fetch_optional(&state.pool)
            .await?;
    assert!(admin_row.is_none(), "expired admin-key row was swept");

    // Repeat sweep still succeeds (idempotent — count not asserted: another
    // test binary may expire rows into the shared DB at any moment).
    let resp = admin_delete(addr, "/admin/sessions?expired=true").await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    Ok(())
}

/// Admin revocation-by-deletion preserves capability anchors the same way the
/// capability endpoint does: revoke-one by hash and revoke-all for a user
/// tombstone capability rows (revoked_at set, row retained) instead of
/// destroying them, so a client's `POST /auth/session/revoke` retry keeps
/// answering a confirmed `revoked`. Non-capability rows keep the plain
/// delete, and revoked tombstones never reappear in `/admin/sessions`.
#[tokio::test]
async fn admin_revoke_paths_tombstone_capability_rows() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let id = format!("u-cap-{suffix}");
    let email = format!("cap-{suffix}@example.com");
    mint_user_session(&state.pool, &id, &email).await;

    // Two capability-stamped rows + one plain row for the same user.
    let tok_a = create_session(&state.pool, &id, 1).await?;
    let tok_b = create_session(&state.pool, &id, 1).await?;
    stamp_capability(&state.pool, &tok_a, &suffix, "a").await;
    stamp_capability(&state.pool, &tok_b, &suffix, "b").await;
    let _plain = create_session(&state.pool, &id, 1).await?;

    // Revoke-one by hash: tombstones, count semantics unchanged. Four rows
    // were created (the minted one plus three); one is now a tombstone.
    let hash_a = sha256_hex(&tok_a);
    let resp = admin_delete(addr, &format!("/admin/sessions/{hash_a}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(list_sessions(&state.pool, Some(&id), 1000).await?.len(), 3);
    let (tombstones,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM rtdb_auth.sessions WHERE token_hash = $1 AND revoked_at IS NOT NULL",
    )
    .bind(&hash_a)
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(tombstones, 1, "revoke-one must tombstone, not delete");

    // Revoke-all for the user: tombstones the other capability row, hard-
    // deletes the plain one. Count semantics unchanged (3 = 1 tombstone + 1
    // capability tombstone + 1 plain delete).
    let resp = admin_delete(addr, &format!("/admin/sessions?user={id}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["revoked"], serde_json::json!(3));
    assert_eq!(list_sessions(&state.pool, Some(&id), 1000).await?.len(), 0);

    // Both capability retries confirm from their tombstones.
    for label in ["a", "b"] {
        let secret = format!("secret-{label}-{suffix}");
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/auth/session/revoke"))
            .json(&serde_json::json!({
                "sessionId": format!("sid-{label}-{suffix}"),
                "revokeSecret": secret
            }))
            .send()
            .await?;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(
            resp.json::<Value>().await?,
            serde_json::json!({"status": "revoked"}),
            "capability retry after admin revoke-all must confirm"
        );
    }
    Ok(())
}

/// Downgrade hazard probe (card 01a18a17f1a3): an OLD server binary
/// (pre-b5c27c3) resolved sessions with `WHERE token_hash = $1` and no
/// `revoked_at` filter — it cannot see revocation. Against the upgraded
/// schema, a tombstoned (revoked) row therefore still authenticates under the
/// old resolver shape, and an old logout hard-deletes the tombstone,
/// destroying the capability anchor. Rolling back across b5c27c3 resurrects
/// revoked sessions until their TTL; the address is the purge runbook step in
/// `deploy/README.md` (Rollback — Downgrading across session revocation).
/// This probe pins the hazard against the CURRENT schema so a schema change
/// that invalidates the runbook forces this test to be re-derived.
#[tokio::test]
async fn old_resolver_sql_resolves_revoked_tombstones_downgrade_hazard() -> anyhow::Result<()> {
    let state = test_state().await;
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-rollback-{suffix}");
    let email = format!("rollback-{suffix}@example.com");
    mint_user_session(&state.pool, &user_id, &email).await;

    // A capability-stamped session, tombstoned exactly as
    // POST /auth/session/revoke leaves it (revoked_at set, row retained).
    let token = create_session(&state.pool, &user_id, 1).await?;
    stamp_capability(&state.pool, &token, &suffix, "rb").await;
    let hash = sha256_hex(&token);
    sqlx::query("UPDATE rtdb_auth.sessions SET revoked_at = $1 WHERE token_hash = $2")
        .bind(rtdb_server::db::now_ms())
        .bind(&hash)
        .execute(&state.pool)
        .await?;

    // The CURRENT resolver excludes the tombstone.
    assert!(
        resolve_session(&state.pool, &token).await?.is_none(),
        "current resolver must exclude the tombstone"
    );

    // The PRE-b5c27c3 resolver shape — verbatim old WHERE clause — resolves
    // it: the resurrection hazard the runbook's purge step addresses.
    let old_row: Option<(String, i64)> = sqlx::query_as(
        "SELECT s.user_id, s.expires_at \
         FROM rtdb_auth.sessions s \
         WHERE s.token_hash = $1",
    )
    .bind(&hash)
    .fetch_optional(&state.pool)
    .await?;
    assert!(
        old_row.is_some(),
        "old resolver shape resurrects the tombstone"
    );
    Ok(())
}

/// The status `GET /auth/me` gives a session token.
async fn me_status(addr: std::net::SocketAddr, token: &str) -> reqwest::StatusCode {
    reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("send /auth/me")
        .status()
}

/// r4-auth-03: `DELETE /admin/sessions?user=` takes the same value as the
/// listing, a user id or an email address. An address used to answer
/// `{ok: true, revoked: 0}` and leave every session of that user alive.
#[tokio::test]
async fn revoke_all_for_user_accepts_the_email_address() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let by_email = format!("u-mail-{suffix}");
    let by_id = format!("u-id-{suffix}");
    let email = format!("mail-{suffix}@example.com");
    let token_email = mint_user_session(&state.pool, &by_email, &email).await;
    let token_id =
        mint_user_session(&state.pool, &by_id, &format!("id-{suffix}@example.com")).await;
    assert_eq!(me_status(addr, &token_email).await, reqwest::StatusCode::OK);
    assert_eq!(me_status(addr, &token_id).await, reqwest::StatusCode::OK);

    // Control: the listing takes the address.
    let resp = admin_get(addr, &format!("/admin/sessions?user={email}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(
        body["sessions"].as_array().expect("sessions array").len(),
        1
    );

    let resp = admin_delete(addr, &format!("/admin/sessions?user={email}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["revoked"], 1, "revoked by email: {body}");
    assert_eq!(
        me_status(addr, &token_email).await,
        reqwest::StatusCode::UNAUTHORIZED,
        "the session outlived DELETE /admin/sessions?user=<email>"
    );

    let resp = admin_delete(addr, &format!("/admin/sessions?user={by_id}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await?;
    assert_eq!(body["revoked"], 1, "revoked by user id: {body}");
    assert_eq!(
        me_status(addr, &token_id).await,
        reqwest::StatusCode::UNAUTHORIZED,
        "the session outlived DELETE /admin/sessions?user=<user id>"
    );
    Ok(())
}
