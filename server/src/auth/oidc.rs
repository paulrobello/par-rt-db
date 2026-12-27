//! Generic OIDC provider (`/auth/oidc/*`): discovery-driven issuer, so any
//! compliant IdP works via `RTDB_OIDC_*` env. See `docs/OAUTH_SETUP.md`.

use std::sync::Arc;

use async_trait::async_trait;

use crate::AppState;
use crate::auth::provider::OAuthProvider;
use crate::auth::{self, ConflictStyle, ProviderIdentity, session};
use crate::config::Config;
use crate::error::RtDbError;

/// Generic OpenID Connect provider — one implementation serving any
/// standards-compliant IdP (Azure AD, Keycloak, Auth0, Okta, self-hosted).
/// Unlike the per-IdP modules, the authorize/token/userinfo endpoints are not
/// constants: the operator supplies them from their IdP's
/// `/.well-known/openid-configuration`. The trait's `authorize_url` is sync, so
/// it cannot perform live OIDC discovery at request time — endpoints are
/// configuration rather than discovered per login. The provider is active only
/// when all five required fields are set; otherwise the routes return 503, like
/// an unconfigured google/gitlab.
pub struct OidcProvider {
    client_id: String,
    client_secret: String,
    authorize_url: String,
    token_url: String,
    userinfo_url: String,
}

impl OidcProvider {
    fn redirect_uri(&self, public_url: &str) -> String {
        format!("{public_url}/auth/oidc/callback")
    }
}

/// Normalized identity extracted from the IdP's userinfo response.
struct OidcIdentity {
    /// The IdP's `sub` claim — the stable identifier written to
    /// `users.oidc_sub`. `sub` is unique per issuer, and a deployment
    /// configures exactly one OIDC issuer, so the bare claim is the key (no
    /// issuer prefix, unlike Microsoft's multi-tenant `{tid}.{sub}`).
    sub: String,
    email: String,
    name: Option<String>,
}

#[async_trait]
impl OAuthProvider for OidcProvider {
    fn name() -> &'static str {
        "oidc"
    }

    fn from_config(config: &Config) -> Option<Self> {
        let client_id = config.oauth.oidc.client_id.clone()?;
        let client_secret = config.oauth.oidc.client_secret.clone()?;
        let authorize_url = config.oauth.oidc.authorize_url.clone()?;
        let token_url = config.oauth.oidc.token_url.clone()?;
        let userinfo_url = config.oauth.oidc.userinfo_url.clone()?;
        Some(Self {
            client_id,
            client_secret,
            authorize_url,
            token_url,
            userinfo_url,
        })
    }

    fn callback_path(&self) -> &'static str {
        "/auth/oidc/callback"
    }

    fn authorize_url(&self, redirect_uri: &str, state: &str) -> String {
        format!(
            "{}?client_id={}&redirect_uri={redirect_uri}&response_type=code&scope=openid%20email%20profile&state={state}",
            self.authorize_url, self.client_id,
        )
    }

    async fn complete_login(&self, state: &Arc<AppState>, code: &str) -> Result<String, RtDbError> {
        let http = state.auth.http.clone();
        let redirect_uri = self.redirect_uri(&state.config.public_url);

        let userinfo = crate::auth::provider::oidc_exchange_and_fetch_userinfo(
            crate::auth::provider::OidcExchange {
                http: &http,
                slug: Self::name(),
                token_url: &self.token_url,
                userinfo_url: &self.userinfo_url,
                client_id: &self.client_id,
                client_secret: &self.client_secret,
                code,
                redirect_uri: &redirect_uri,
            },
        )
        .await?;

        let identity = parse_userinfo(userinfo)?;
        let email = identity.email.to_lowercase();

        // Identity keys on the IdP's stable `sub` (`users.oidc_sub`), not on
        // email, so an IdP-side email change follows the account instead of
        // forking a second one. Cross-provider linking still works — step (2)
        // of `auth::resolve_user` adopts an existing row that carries the same
        // verified email and no `oidc_sub` yet, which is also what links a row
        // created before this column existed.
        let login = identity.name.clone().unwrap_or_else(|| email.clone());
        let user_id = auth::resolve_user(
            &state.pool,
            ProviderIdentity {
                provider_id_column: auth::PROVIDER_COL_OIDC_SUB,
                provider_id: &identity.sub,
                login: &login,
                email: &email,
                display_name: auth::normalize_display_name(identity.name.as_deref()),
                allow_email_link: true,
                conflict_style: ConflictStyle::Conflict,
            },
        )
        .await?;

        session::create_session(
            &state.pool,
            &user_id,
            state.runtime.hot.load().session_ttl_days,
        )
        .await
    }
}

/// `email_verified` may arrive as a JSON boolean or the string `"true"` —
/// the exact spellings OAUTH_SETUP.md documents. A case variant ("TRUE")
/// is treated as unverified (RT-174): a contract that names one string
/// cannot silently widen to any casing of it.
fn is_email_verified(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Bool(b) => *b,
        serde_json::Value::String(s) => s == "true",
        _ => false,
    }
}

/// Parses userinfo into a normalized identity. A present, **verified** email
/// is required.
///
/// SEC-122: the default is now unverified. A generic OIDC IdP's verification
/// posture cannot be assumed, so an absent `email_verified` no longer trusts
/// the address — the IdP must positively assert `email_verified: true` (as a
/// boolean or the string `"true"`). Operators whose IdP genuinely verifies
/// mail but omits the claim should patch their IdP's userinfo to emit it
/// rather than relax this gate.
fn parse_userinfo(value: serde_json::Value) -> Result<OidcIdentity, RtDbError> {
    // OIDC Core requires `sub` in every userinfo response, and it is the
    // durable identity key here, so a response without it is rejected rather
    // than silently falling back to email-keyed identity. An IdP that omits
    // `sub` from userinfo (non-compliant) must be fixed on the IdP side.
    let sub = value
        .get("sub")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RtDbError::forbidden("userinfo missing sub"))?
        .to_string();

    let email = value
        .get("email")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RtDbError::forbidden("no email"))?
        .to_string();

    let verified = value
        .get("email_verified")
        .map(is_email_verified)
        .unwrap_or(false);
    if !verified {
        return Err(RtDbError::forbidden("email is not verified"));
    }

    let name = value.get("name").and_then(|v| v.as_str()).map(String::from);

    Ok(OidcIdentity { sub, email, name })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::OAuthConfig;
    use serde_json::json;

    #[test]
    fn parse_userinfo_accepts_verified_boolean_email() {
        let id = parse_userinfo(json!({
            "sub": "123",
            "email": "Alice@Example.com",
            "email_verified": true,
            "name": "Alice"
        }))
        .unwrap();
        assert_eq!(id.email, "Alice@Example.com");
        assert_eq!(id.name.as_deref(), Some("Alice"));
        assert_eq!(id.sub, "123", "sub is the durable identity key");
    }

    #[test]
    fn parse_userinfo_accepts_verified_string_email() {
        let id = parse_userinfo(
            json!({"sub": "456", "email": "bob@example.com", "email_verified": "true"}),
        )
        .unwrap();
        assert_eq!(id.email, "bob@example.com");
        assert!(id.name.is_none());
    }

    // RT-174: only the documented spellings assert verification — the exact
    // string "true" or the boolean true. A case variant is not the
    // documented assertion and must not count as verified.
    #[test]
    fn parse_userinfo_rejects_case_variant_string_true() {
        for spelling in ["TRUE", "True"] {
            let parsed =
                parse_userinfo(json!({"sub": "1", "email": "v@x.io", "email_verified": spelling}));
            assert!(
                parsed.is_err(),
                "email_verified {spelling:?} must not count as verified"
            );
        }
    }

    /// `sub` is what keeps identity stable across an IdP-side email change,
    /// so userinfo without it is rejected rather than silently degrading to
    /// email-keyed identity. OIDC Core requires the claim.
    #[test]
    fn parse_userinfo_rejects_missing_sub() {
        let err = parse_userinfo(json!({"email": "e@x.com", "email_verified": true}));
        assert!(err.is_err());
    }

    #[test]
    fn parse_userinfo_rejects_absent_verified_flag() {
        // SEC-122: an absent email_verified is now treated as unverified, not
        // verified. The IdP must positively assert email_verified.
        let err = parse_userinfo(json!({"sub": "9", "email": "c@x.com", "name": "C"}));
        assert!(err.is_err());
    }

    #[test]
    fn parse_userinfo_rejects_unverified_email() {
        let err = parse_userinfo(json!({"sub": "2", "email": "c@x.com", "email_verified": false}));
        assert!(err.is_err());
    }

    #[test]
    fn parse_userinfo_rejects_missing_email() {
        let err = parse_userinfo(json!({"sub": "1", "email_verified": true}));
        assert!(err.is_err());
    }

    #[test]
    fn authorize_url_uses_configured_endpoint_and_scope() {
        let provider = OidcProvider {
            client_id: "oidc-client".into(),
            client_secret: "oidc-secret".into(),
            authorize_url: "https://idp.example.com/oauth2/authorize".into(),
            token_url: "https://idp.example.com/oauth2/token".into(),
            userinfo_url: "https://idp.example.com/userinfo".into(),
        };
        let url = provider.authorize_url("https://app.example/auth/oidc/callback", "st");
        assert!(url.starts_with("https://idp.example.com/oauth2/authorize?"));
        assert!(url.contains("client_id=oidc-client"));
        assert!(url.contains("response_type=code"));
        assert!(url.contains("scope=openid%20email%20profile"));
        assert!(url.contains("state=st"));
    }

    #[test]
    fn from_config_requires_all_five_fields() {
        let mut cfg = base_cfg();
        assert!(OidcProvider::from_config(&cfg).is_none());
        cfg.oauth.oidc.client_id = Some("id".into());
        assert!(
            OidcProvider::from_config(&cfg).is_none(),
            "still missing secret+urls"
        );
        cfg.oauth.oidc.client_secret = Some("secret".into());
        assert!(
            OidcProvider::from_config(&cfg).is_none(),
            "still missing urls"
        );
        cfg.oauth.oidc.authorize_url = Some("https://idp/authorize".into());
        cfg.oauth.oidc.token_url = Some("https://idp/token".into());
        assert!(
            OidcProvider::from_config(&cfg).is_none(),
            "still missing userinfo url"
        );
        cfg.oauth.oidc.userinfo_url = Some("https://idp/userinfo".into());
        assert!(OidcProvider::from_config(&cfg).is_some());
    }

    /// Minimal `Config` with every OAuth provider unconfigured — shared by the
    /// `from_config` test. Mirrors the literal `Config { ... }` the google
    /// provider's test constructs.
    fn base_cfg() -> Config {
        Config {
            port: 0,
            database_url: "x".into(),
            admin_key: "k".into(),
            public_url: "http://localhost:0".into(),
            oauth: OAuthConfig::default(),
            max_affected_docs: 100,
            auth_anonymous_enabled: false,
            anonymous_session_ttl_days: 1,
            static_dir: None,
            pool_max_connections: 75,
            schema_cache_max_entries: 1024,
            slow_query_ms: 0,
            slow_query_capacity: 200,
            slow_query_log_params: false,
            audit_log_enabled: false,
            audit_log_retention_days: 0,
            oauth_login_csrf: true,
            webhooks_enabled: false,
            webhook_allow_http: false,
            subs_verify_skip_every: 0,
            ttl_sweep_interval_secs: 60,
            ttl_batch: 5000,
            presence_enabled: false,
            presence_max_state_bytes: 1024,
            presence_max_room_size: 100,
            presence_max_rooms_per_conn: 32,
            presence_max_room_bytes: 256,
            presence_broadcast_interval_ms: 50,
            presence_update_limit_per_sec: 20,
            presence_max_ttl_ms: 300_000,
            presence_beat_interval_ms: 5000,
            presence_beat_timeout_ms: 15000,
            quota_cache_ttl_secs: 60,
            db_idle_reclaim_secs: 0,
            wake_sweep_interval_secs: 0,
            cookie_secure: false,
            trusted_proxy: false,
            shutdown_drain_ms: 30_000,
            otel_enabled: false,
            otel_endpoint: String::new(),
            otel_service_name: String::new(),
            otel_sample_ratio: 0.0,
            limits: crate::config::LimitsConfig {
                exact: false,
                sync_ms: 1000,
                storage_per_ip_rpm: 0,
                anonymous_per_ip_rpm: 0,
                admin_per_ip_rpm: 0,
                oauth_begin_per_ip_rpm: 0,
                rate_limit_exempt_dbs: Vec::new(),
            },
            storage: crate::config::StorageConfig {
                require_signed_urls: crate::config::SignedUrlsScope::Off,
                share_grants_enabled: false,
                image: crate::config::ImageTransformConfig {
                    enabled: true,
                    max_dim: 2048,
                    max_pixels: 25_000_000,
                    cache_bytes: 256 * 1024 * 1024,
                    concurrency: 4,
                    default_quality: 80,
                },
            },
            backup: crate::config::BackupConfig {
                enabled: false,
                cron: "0 3 * * *".into(),
                dir: "./backups".into(),
                retention: 7,
            },
            multi_instance: crate::config::MultiInstanceConfig {
                enabled: false,
                instance_id: None,
                forward_timeout_ms: 5000,
                forward_concurrency: 64,
            },
            ..Default::default()
        }
    }

    // --- QA-004: returning user via the shared email-keyed resolver --------

    async fn users_pool() -> sqlx::PgPool {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .idle_timeout(std::time::Duration::from_secs(1))
            .connect(&url)
            .await
            .expect("connect to dev postgres");
        crate::db::bootstrap(&pool)
            .await
            .expect("bootstrap rtdb_auth");
        pool
    }

    /// The IdP's `sub` (`users.oidc_sub`) is the durable key, not the email: a
    /// returning login with the same `sub` but an IdP-side email change reuses
    /// the row instead of forking a new account.
    #[tokio::test]
    async fn returning_user_with_the_same_sub_reuses_the_row_across_an_email_change() {
        let pool = users_pool().await;
        let sub = uuid::Uuid::now_v7().simple().to_string();
        let email = format!(
            "{}@oidc-resolve-test.example",
            uuid::Uuid::now_v7().simple()
        );
        let new_email = format!(
            "{}@oidc-resolve-test.example",
            uuid::Uuid::now_v7().simple()
        );

        let first_id = auth::resolve_user(
            &pool,
            ProviderIdentity {
                provider_id_column: auth::PROVIDER_COL_OIDC_SUB,
                provider_id: &sub,
                login: "Carol",
                email: &email,
                display_name: None,
                allow_email_link: true,
                conflict_style: ConflictStyle::Conflict,
            },
        )
        .await
        .expect("initial insert");

        let second_id = auth::resolve_user(
            &pool,
            ProviderIdentity {
                provider_id_column: auth::PROVIDER_COL_OIDC_SUB,
                provider_id: &sub,
                login: "Carol Renamed",
                email: &new_email,
                display_name: None,
                allow_email_link: true,
                conflict_style: ConflictStyle::Conflict,
            },
        )
        .await
        .expect("returning-user resolve");

        assert_eq!(
            second_id, first_id,
            "the same oidc_sub reuses the row across an email change"
        );
        let (login, row_email): (String, String) =
            sqlx::query_as("SELECT login, email FROM rtdb_auth.users WHERE id = $1")
                .bind(&first_id)
                .fetch_one(&pool)
                .await
                .expect("user row exists");
        assert_eq!(
            login, "Carol Renamed",
            "login follows the provider-side change"
        );
        assert_eq!(
            row_email, new_email,
            "email follows the provider-side change"
        );
    }
}
