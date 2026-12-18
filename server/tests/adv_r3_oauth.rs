//! Regression tests from adversarial round 3 (build 72b17a36): the oauth group.
//! One module of the single server integration-test binary (see main.rs).

use std::net::SocketAddr;
use std::sync::Arc;

use crate::common::{spawn_app, test_config, test_hot, test_pool};
use rtdb_server::auth::{
    ConflictStyle, PROVIDER_COL_GITLAB_ID, PROVIDER_COL_OIDC_SUB, ProviderIdentity,
    normalize_operator_email, resolve_user, validate_email,
};
use rtdb_server::{AppState, db};
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ORIGIN: &str = "http://localhost:5173";

/// A state whose GitHub and OIDC providers both point at `mock`.
async fn state_for(
    mock: &MockServer,
    tune: impl FnOnce(&mut rtdb_server::config::Config),
) -> (Arc<AppState>, SocketAddr) {
    let mut cfg = test_config();
    cfg.oauth.github.base_url = mock.uri();
    cfg.oauth.github.api_url = mock.uri();
    cfg.oauth.github.client_id = Some("gh-client".into());
    cfg.oauth.github.client_secret = Some("gh-secret".into());
    cfg.oauth.oidc.client_id = Some("oidc-client".into());
    cfg.oauth.oidc.client_secret = Some("oidc-secret".into());
    cfg.oauth.oidc.authorize_url = Some(format!("{}/authorize", mock.uri()));
    cfg.oauth.oidc.token_url = Some(format!("{}/token", mock.uri()));
    cfg.oauth.oidc.userinfo_url = Some(format!("{}/userinfo", mock.uri()));
    tune(&mut cfg);
    let pool = test_pool(&cfg.database_url)
        .await
        .expect("connect to test postgres");
    db::bootstrap(&pool).await.expect("bootstrap rtdb_auth");
    let state = AppState::new(pool, cfg, test_hot());
    let addr = spawn_app(state.clone()).await;
    (state, addr)
}

fn jar_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .cookie_store(true)
        .build()
        .expect("build client")
}

/// `begin` for `provider`; returns the state token (cookies land in the jar).
async fn begin(client: &reqwest::Client, addr: SocketAddr, provider: &str) -> String {
    let resp = client
        .get(format!(
            "http://{addr}/auth/{provider}/begin?origin={ORIGIN}"
        ))
        .send()
        .await
        .expect("begin");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("begin json");
    body["state"].as_str().expect("state").to_string()
}

fn callback_path(provider: &str) -> &'static str {
    if provider == "github" {
        "/auth/callback"
    } else {
        "/auth/oidc/callback"
    }
}

async fn callback(
    client: &reqwest::Client,
    addr: SocketAddr,
    provider: &str,
    query: &str,
) -> reqwest::Response {
    client
        .get(format!("http://{addr}{}?{query}", callback_path(provider)))
        .send()
        .await
        .expect("callback")
}

async fn poll_status(client: &reqwest::Client, addr: SocketAddr, state: &str) -> Value {
    client
        .get(format!("http://{addr}/auth/state?state={state}"))
        .send()
        .await
        .expect("poll")
        .json()
        .await
        .expect("poll json")
}

async fn mount_oidc(mock: &MockServer, userinfo: Value) {
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token": "oidc-at"})))
        .mount(mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/userinfo"))
        .respond_with(ResponseTemplate::new(200).set_body_json(userinfo))
        .mount(mock)
        .await;
}

async fn mount_github(mock: &MockServer, id: i64, login: &str, name: &str, email: &str) {
    Mock::given(method("POST"))
        .and(path("/login/oauth/access_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token": "gh-at"})))
        .mount(mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/user"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": id, "login": login, "name": name})),
        )
        .mount(mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/user/emails"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!([{"email": email, "primary": true, "verified": true}])),
        )
        .mount(mock)
        .await;
}

fn unique_email(tag: &str) -> String {
    format!("{tag}-{}@adv-r3.example", db::new_id())
}

fn unique_id() -> i64 {
    i64::from_str_radix(&db::sha256_hex(&db::new_id())[..12], 16).expect("hex id")
}

async fn login_cookie(resp: reqwest::Response) -> String {
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "callback must succeed"
    );
    let set_cookie = resp
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find(|c| c.starts_with("rtdb_session="))
        .expect("rtdb_session cookie")
        .to_string();
    let rest = &set_cookie["rtdb_session=".len()..];
    rest[..rest.find(';').unwrap_or(rest.len())].to_string()
}

async fn me(addr: SocketAddr, token: &str) -> Value {
    reqwest::Client::new()
        .get(format!("http://{addr}/auth/me"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("me")
        .json()
        .await
        .expect("me json")
}

// RT-047: GitHub linked first, then a GitLab-shaped and an OIDC login on the
// same verified email. `githubLogin` must keep the GitHub handle.
#[tokio::test]
async fn rt047_non_github_login_does_not_rewrite_the_github_handle() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email("rt047");
    let gh_id = unique_id();
    mount_github(&mock, gh_id, "ghuser", "GH Name", &email).await;
    mount_oidc(
        &mock,
        json!({"sub": format!("s-{}", db::new_id()), "email": email, "email_verified": true, "name": "OIDC Name"}),
    )
    .await;
    let (state, addr) = state_for(&mock, |_| {}).await;

    let client = jar_client();
    let s = begin(&client, addr, "github").await;
    let token =
        login_cookie(callback(&client, addr, "github", &format!("code=x&state={s}")).await).await;
    assert_eq!(
        me(addr, &token).await["user"]["githubLogin"],
        json!("ghuser")
    );

    let client = jar_client();
    let s = begin(&client, addr, "oidc").await;
    let token =
        login_cookie(callback(&client, addr, "oidc", &format!("code=x&state={s}")).await).await;
    let body = me(addr, &token).await;
    assert_eq!(body["user"]["githubId"], json!(gh_id));
    assert_eq!(body["user"]["githubLogin"], json!("ghuser"));
    assert_eq!(body["user"]["name"], json!("OIDC Name"));

    // GitLab shares the same resolver path.
    let gl_sub = unique_id().to_string();
    resolve_user(
        &state.pool,
        ProviderIdentity {
            provider_id_column: PROVIDER_COL_GITLAB_ID,
            provider_id: &gl_sub,
            login: "GL Name",
            email: &email,
            display_name: Some("GL Name"),
            allow_email_link: true,
            conflict_style: ConflictStyle::Conflict,
        },
    )
    .await?;
    let (login,): (String,) = sqlx::query_as("SELECT login FROM rtdb_auth.users WHERE email = $1")
        .bind(&email)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(login, "ghuser");
    Ok(())
}

// RT-048: a provider outage during the code exchange is a retryable 503
// OVERLOADED, never 500 INTERNAL. A provider 4xx stays a 400.
#[tokio::test]
async fn rt048_idp_outage_answers_503_and_idp_rejection_stays_400() -> anyhow::Result<()> {
    for (provider, token_path, upstream, want_status, want_code) in [
        ("oidc", "/token", 500u16, 503u16, "OVERLOADED"),
        ("oidc", "/token", 503, 503, "OVERLOADED"),
        ("oidc", "/token", 400, 400, "BAD_REQUEST"),
        (
            "github",
            "/login/oauth/access_token",
            500,
            503,
            "OVERLOADED",
        ),
        (
            "github",
            "/login/oauth/access_token",
            503,
            503,
            "OVERLOADED",
        ),
        (
            "github",
            "/login/oauth/access_token",
            400,
            400,
            "BAD_REQUEST",
        ),
    ] {
        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(token_path))
            .respond_with(ResponseTemplate::new(upstream).set_body_string("<html>down</html>"))
            .mount(&mock)
            .await;
        let (_state, addr) = state_for(&mock, |_| {}).await;
        let client = jar_client();
        let s = begin(&client, addr, provider).await;
        let resp = callback(&client, addr, provider, &format!("code=x&state={s}")).await;
        let tag = format!("{provider} upstream {upstream}");
        assert_eq!(resp.status().as_u16(), want_status, "{tag}");
        let body: Value = resp.json().await?;
        assert_eq!(body["code"], json!(want_code), "{tag}");
        assert_eq!(
            poll_status(&client, addr, &s).await["status"],
            json!("error"),
            "{tag}"
        );
    }
    Ok(())
}

// RT-048: the userinfo / user-fetch leg maps outages the same way.
#[tokio::test]
async fn rt048_userinfo_outage_answers_503() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_token": "at"})))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/userinfo"))
        .respond_with(ResponseTemplate::new(502))
        .mount(&mock)
        .await;
    let (_state, addr) = state_for(&mock, |_| {}).await;
    let client = jar_client();
    let s = begin(&client, addr, "oidc").await;
    let resp = callback(&client, addr, "oidc", &format!("code=x&state={s}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp.json::<Value>().await?["code"], json!("OVERLOADED"));
    Ok(())
}

// RT-049: rotating X-Forwarded-For with trusted_proxy on and no CIDRs
// (every peer trusted) must still hit a per-peer ceiling on /begin.
#[tokio::test]
async fn rt049_rotated_forwarded_for_cannot_bypass_the_begin_limit() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (state, addr) = state_for(&mock, |cfg| {
        cfg.trusted_proxy = true;
        cfg.limits.oauth_begin_per_ip_rpm = 1;
    })
    .await;

    let client = reqwest::Client::new();
    let mut states = Vec::new();
    let mut allowed = 0usize;
    let mut denied = 0usize;
    for i in 0..40 {
        let resp = client
            .get(format!("http://{addr}/auth/oidc/begin?origin={ORIGIN}"))
            .header(
                "X-Forwarded-For",
                format!("10.9.{}.{}", i / 250, i % 250 + 1),
            )
            .send()
            .await?;
        match resp.status() {
            reqwest::StatusCode::OK => {
                allowed += 1;
                let body: Value = resp.json().await?;
                states.push(body["state"].as_str().expect("state").to_string());
            }
            reqwest::StatusCode::TOO_MANY_REQUESTS => {
                assert!(resp.headers().get("retry-after").is_some());
                denied += 1;
            }
            other => panic!("unexpected status {other}"),
        }
    }
    sqlx::query("DELETE FROM rtdb_auth.oauth_states WHERE state = ANY($1)")
        .bind(&states)
        .execute(&state.pool)
        .await?;
    assert!(
        allowed <= 20,
        "a rotating X-Forwarded-For minted {allowed} states from one peer"
    );
    assert!(denied > 0, "the per-peer ceiling never engaged");
    Ok(())
}

// RT-050: an IdP denial redirect (`error` without `code`) settles the state
// as failed and answers a stable 400, never serde text.
#[tokio::test]
async fn rt050_idp_denial_settles_the_state_and_hides_serde_text() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = state_for(&mock, |_| {}).await;
    for provider in ["oidc", "github"] {
        let client = jar_client();
        let s = begin(&client, addr, provider).await;
        let resp = callback(
            &client,
            addr,
            provider,
            &format!("error=access_denied&error_description=User+denied&state={s}"),
        )
        .await;
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "{provider}"
        );
        let text = resp.text().await?;
        assert!(!text.contains("deserialize"), "{provider}: {text}");
        assert!(!text.contains("missing field"), "{provider}: {text}");
        assert!(!text.contains("User denied"), "{provider}: {text}");
        assert_eq!(
            poll_status(&client, addr, &s).await["status"],
            json!("error"),
            "{provider}: the denied state must settle as failed"
        );
    }
    Ok(())
}

// RT-050: the CSRF gate still runs first, so a denial callback with no
// begin cookie cannot settle someone else's state.
#[tokio::test]
async fn rt050_denial_without_the_begin_cookie_does_not_settle_the_state() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (_state, addr) = state_for(&mock, |_| {}).await;
    let client = jar_client();
    let s = begin(&client, addr, "oidc").await;
    let stranger = jar_client();
    let resp = callback(
        &stranger,
        addr,
        "oidc",
        &format!("error=access_denied&state={s}"),
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        poll_status(&client, addr, &s).await["status"],
        json!("pending")
    );
    Ok(())
}

// RT-051: an IdP userinfo body over the size cap is rejected before any user
// row is written.
#[tokio::test]
async fn rt051_oversized_userinfo_is_rejected_without_a_user_row() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email("rt051");
    mount_oidc(
        &mock,
        json!({"sub": format!("big-{}", db::new_id()), "email": email, "email_verified": true,
               "name": "B".repeat(200_000)}),
    )
    .await;
    let (state, addr) = state_for(&mock, |_| {}).await;
    let client = jar_client();
    let s = begin(&client, addr, "oidc").await;
    let resp = callback(&client, addr, "oidc", &format!("code=x&state={s}")).await;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let (rows,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM rtdb_auth.users WHERE email = $1")
        .bind(&email)
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(rows, 0);
    Ok(())
}

// RT-051: a within-cap but oversized, control-character-laden profile name is
// truncated and stripped before it is stored.
#[tokio::test]
async fn rt051_profile_text_is_truncated_and_stripped_before_storage() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let email = unique_email("rt051b");
    let name = format!("A\u{1b}]0;x\u{7}\r\n{}", "é".repeat(5_000));
    mount_oidc(
        &mock,
        json!({"sub": format!("n-{}", db::new_id()), "email": email, "email_verified": true, "name": name}),
    )
    .await;
    let (state, addr) = state_for(&mock, |_| {}).await;
    let client = jar_client();
    let s = begin(&client, addr, "oidc").await;
    let token =
        login_cookie(callback(&client, addr, "oidc", &format!("code=x&state={s}")).await).await;

    let (stored_name, stored_login): (String, String) =
        sqlx::query_as("SELECT name, login FROM rtdb_auth.users WHERE email = $1")
            .bind(&email)
            .fetch_one(&state.pool)
            .await?;
    for value in [&stored_name, &stored_login] {
        assert!(
            value.chars().count() <= 256,
            "len {}",
            value.chars().count()
        );
        assert!(!value.chars().any(char::is_control), "{value:?}");
        assert!(value.starts_with('A'));
    }
    let body = me(addr, &token).await;
    assert!(body.to_string().len() < 4_096);
    Ok(())
}

// IMP-014: pure validator behavior.
#[test]
fn imp014_validate_email_rejects_blank_spaced_and_invisible_values() {
    assert_eq!(validate_email("A@X.io").expect("valid"), "a@x.io");
    for bad in [
        "",
        " ",
        " victim@x.io",
        "victim@x.io ",
        "vic tim@x.io",
        "victim@x.io\u{200b}",
        "vic\u{feff}tim@x.io",
        "victim@x.io\n",
        "victim",
        "@x.io",
        "victim@",
        "a@b@c.io",
    ] {
        let err = validate_email(bad).expect_err(bad);
        assert_eq!(
            err.code,
            rtdb_server::error::ErrorCode::BadRequest,
            "{bad:?}"
        );
    }
}

// IMP-014: an IdP email with a leading space or a zero-width suffix is
// rejected, never trimmed onto the real account.
#[tokio::test]
async fn imp014_idp_email_with_padding_is_rejected_not_linked() -> anyhow::Result<()> {
    let mock = MockServer::start().await;
    let (state, _addr) = state_for(&mock, |_| {}).await;
    let victim = unique_email("victim");
    let victim_id = db::new_id();
    sqlx::query(
        "INSERT INTO rtdb_auth.users (id, login, email, created_at) VALUES ($1, $1, $2, $3)",
    )
    .bind(&victim_id)
    .bind(&victim)
    .bind(db::now_ms())
    .execute(&state.pool)
    .await?;

    for hostile in [format!(" {victim}"), format!("{victim}\u{200b}")] {
        let sub = format!("att-{}", db::new_id());
        let err = resolve_user(
            &state.pool,
            ProviderIdentity {
                provider_id_column: PROVIDER_COL_OIDC_SUB,
                provider_id: &sub,
                login: "attacker",
                email: &hostile,
                display_name: None,
                allow_email_link: true,
                conflict_style: ConflictStyle::Conflict,
            },
        )
        .await
        .expect_err("padded email must be rejected");
        assert_eq!(err.code, rtdb_server::error::ErrorCode::BadRequest);
    }
    let (linked,): (Option<String>,) =
        sqlx::query_as("SELECT oidc_sub FROM rtdb_auth.users WHERE id = $1")
            .bind(&victim_id)
            .fetch_one(&state.pool)
            .await?;
    assert_eq!(linked, None, "the victim account must stay unlinked");
    Ok(())
}

// IMP-014: operator-typed emails (allowlist, admins) are trimmed, then
// validated; blank input is a 400.
#[test]
fn imp014_operator_email_is_trimmed_and_blank_rejected() {
    assert_eq!(
        normalize_operator_email("  WS@X.IO ").expect("valid"),
        "ws@x.io"
    );
    for bad in ["", "   ", "a b@x.io", "ws@x.io\u{200b}"] {
        assert!(normalize_operator_email(bad).is_err(), "{bad:?}");
    }
}
