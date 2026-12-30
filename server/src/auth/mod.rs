//! Per-database authentication and authorization: machine tokens, OAuth
//! sessions, and optional anonymous. The WS handler re-runs `authorize` on
//! every Subscribe and Mutate — not just at connect — so revocation, allowlist
//! changes, and session expiry take effect on open connections. This module
//! owns the shared `authorize` gate every transport calls.

pub mod apple;
pub mod cookie;
pub mod enrollment;
pub mod github;
pub mod gitlab;
pub mod google;
pub mod guest_sweep;
pub mod host_policy;
pub mod jwks;
pub mod microsoft;
pub mod oidc;
pub mod provider;
pub mod session;
pub mod tokens;

use sqlx::PgPool;
use sqlx::types::Json;

use par_rt_db_core::host_capability::HostCapability;
use par_rt_db_core::insert_values::InsertValues;

use crate::db::{new_id, now_ms, sha256_hex};
use crate::error::RtDbError;
use crate::protocol::{AuthedUser, UserKind};

/// Who is making a request: a per-database machine token, or a
/// GitHub-authenticated user session.
#[derive(Debug, Clone)]
pub enum Principal {
    Machine {
        db: String,
        token_id: String,
        /// ENH-005: when `true`, the token may only read; writes are rejected
        /// (enforced by the executors, not here). Captured once at resolution.
        read_only: bool,
        /// ENH-005: when `Some`, the token is scoped to exactly these tables;
        /// `None` means all tables. Captured once at resolution.
        tables: Option<Vec<String>>,
        /// Host machine authorization: the token's optional host capability.
        /// `None` means legacy semantics (no host restriction). Captured once
        /// at resolution; enforcement is Task 2 (`host_policy`).
        host_capability: Option<HostCapability>,
        /// Owner-scoped machine tokens (PA-008): when `Some`, the token may
        /// only see and touch rows whose ownerField value equals the scope,
        /// on every table it covers. `None` means legacy semantics (no owner
        /// boundary). Captured once at resolution; the live value re-reads
        /// per-op through `principal_ctx_live` (token PATCH).
        owner_scope: Option<String>,
        /// The token's per-table insert rules (`txn::authorize_txn_inserts`).
        /// `None` means inserts are not restricted by content.
        insert_values: Option<InsertValues>,
    },
    User {
        user_id: String,
        /// `None` for an anonymous user (no OAuth identity, no email). OAuth
        /// users always carry a verified email.
        email: Option<String>,
        name: Option<String>,
        expires_at: i64,
        /// `true` for a credential-less guest minted by `POST /auth/anonymous`.
        /// An anonymous user is authorized for any database via the
        /// `RTDB_AUTH_ANONYMOUS_ENABLED` boot gate (no allowlist entry) and owns
        /// its own documents via per-row `ownerField` (the anon `user_id`).
        anonymous: bool,
        /// GitHub numeric id; `None` for users who authenticated through a
        /// non-GitHub provider (Google). Pairs with `github_login`.
        github_id: Option<i64>,
        /// GitHub login (`users.login`), but only when `github_id` is `Some` —
        /// `login` also stores the display name for Google users, so it is a
        /// genuine GitHub handle only when paired with a github id.
        github_login: Option<String>,
        /// sha256 digest of the session token == `rtdb_auth.sessions.token_hash`
        /// PK. `None` for principals not built from a session row (test fixtures,
        /// the OAuth-callback principal that is never the connection principal).
        /// Set by `session::resolve_session`; the per-op `session_still_valid`
        /// check reads it to deny a revoked session on its next op.
        session_hash: Option<String>,
        /// The session row's PUBLIC `session_id`, set only when the row
        /// carries a stamped revoke capability (bearer-mode logins) — the
        /// wire `AuthedUser.sessionId` binding target. Cookie-mode and
        /// machine principals hold `None`.
        session_id: Option<String>,
    },
}

impl Principal {
    /// ENH-005: whether this principal is read-only. Only `Machine` tokens
    /// minted with `read_only = true` are; `User` principals are never
    /// read-only. Used by the executors to gate writes.
    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            Principal::Machine {
                read_only: true,
                ..
            }
        )
    }

    /// The `rtdb_auth.sessions.token_hash` backing this principal, if any.
    /// `None` for `Machine` and for `User` principals not built from a session
    /// row. Used by the per-op live-revocation check (`session_still_valid`).
    pub fn session_hash(&self) -> Option<&str> {
        match self {
            Principal::User { session_hash, .. } => session_hash.as_deref(),
            Principal::Machine { .. } => None,
        }
    }

    /// The durable identity a background job enqueued by this principal runs
    /// as (SEC-001): `Some` for `User` (the job keeps the user's row rights
    /// after they log out), `None` for `Machine` (jobs keep firing as the
    /// system bypass exactly as before). Stored on the `scheduled_txns` /
    /// `workflows` rows at enqueue and resolved back to a `PrincipalCtx` at
    /// fire time via [`resolve_enqueuer`].
    pub fn enqueuer(&self) -> Option<EnqueuerIdentity> {
        match self {
            Principal::User {
                user_id,
                email,
                anonymous,
                ..
            } => Some(EnqueuerIdentity {
                user_id: user_id.clone(),
                email: email.clone(),
                anonymous: *anonymous,
            }),
            Principal::Machine { .. } => None,
        }
    }
}

/// The persisted enqueuer identity of a scheduled job or workflow run
/// (SEC-001): the `Principal::User` that enqueued it, captured at enqueue
/// time and stored as the row's `enqueuer` jsonb column. `NULL` means a
/// system or machine-token enqueue, which fires as the bypass principal
/// exactly as before. `Serialize`/`Deserialize` because the column is jsonb
/// and `Clone` because the identity is copied into the claimed job payload.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EnqueuerIdentity {
    pub user_id: String,
    pub email: Option<String>,
    pub anonymous: bool,
}

/// Database-level re-authorization of a stored enqueuer identity at fire
/// time (SEC-001). Checks ONLY the database gates — anonymous opt-in or the
/// email allowlist — deliberately NOT session liveness or expiry: a user's
/// recurring cron job must keep firing after they log out. The security
/// property is that the job runs with the enqueuer's row rights (ownerField
/// scoping via the returned `PrincipalCtx.user_id`), not that the enqueuer
/// still holds a live session. Any failure is `Forbidden`, which the fire
/// path turns into a terminal job error.
pub async fn resolve_enqueuer(
    pool: &PgPool,
    db: &str,
    enqueuer: &EnqueuerIdentity,
) -> Result<PrincipalCtx, RtDbError> {
    if enqueuer.anonymous {
        if db_allows_anonymous(pool, db).await? {
            return Ok(PrincipalCtx {
                user_id: Some(enqueuer.user_id.clone()),
                email: None,
                token_id: None,
                tables: None,
                host_capability: None,
                owner_scope: None,
                insert_values: None,
                enqueuer: Some(enqueuer.clone()),
                admin: false,
                session_hash: None,
            });
        }
        return Err(RtDbError::forbidden(
            "anonymous access is not enabled for this database",
        ));
    }
    let Some(email) = &enqueuer.email else {
        return Err(RtDbError::forbidden(
            "enqueuer has no verified email and is not allowlisted for this database",
        ));
    };
    if db_admits_email(pool, db, email).await? {
        Ok(PrincipalCtx {
            user_id: Some(enqueuer.user_id.clone()),
            email: Some(email.clone()),
            token_id: None,
            tables: None,
            host_capability: None,
            owner_scope: None,
            insert_values: None,
            enqueuer: Some(enqueuer.clone()),
            admin: false,
            session_hash: None,
        })
    } else {
        Err(RtDbError::forbidden(
            "enqueuer is no longer allowlisted for this database",
        ))
    }
}

/// Shared database gate behind `authorize`'s anonymous branch and
/// [`resolve_enqueuer`]: `true` only when `rtdb_auth.databases.anonymous_enabled`
/// is set for `db` (missing row ⇒ false, safe default).
pub async fn db_allows_anonymous(pool: &PgPool, db: &str) -> Result<bool, RtDbError> {
    let (allowed,): (bool,) = sqlx::query_as(
        "SELECT COALESCE((
            SELECT anonymous_enabled FROM rtdb_auth.databases WHERE name = $1
        ), FALSE)",
    )
    .bind(db)
    .fetch_one(pool)
    .await?;
    Ok(allowed)
}

/// Shared database gate behind `authorize`'s allowlist branch and
/// [`resolve_enqueuer`]: `true` only when `email` is on `db`'s allowlist.
/// Allowlist emails are stored lowercase (see `admin::allowlist_write`), so
/// the input is lowercased here — the same case-insensitive choke point
/// `authorize` uses.
pub async fn db_email_allowlisted(pool: &PgPool, db: &str, email: &str) -> Result<bool, RtDbError> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT email FROM rtdb_auth.allowlist WHERE db_name = $1 AND email = $2")
            .bind(db)
            .bind(email.to_lowercase())
            .fetch_optional(pool)
            .await?;
    Ok(row.is_some())
}

/// Database-wide opt-in that admits every verified-email principal, whether
/// or not its address is on the exact allowlist (Plot Pals saves). Read live
/// per op like [`db_email_allowlisted`] and [`db_allows_anonymous`], so an
/// operator disabling it denies admitted users on their next op. Missing row
/// ⇒ FALSE, the same safe default as the anonymous flag.
pub async fn db_allows_verified_email(pool: &PgPool, db: &str) -> Result<bool, RtDbError> {
    let (allowed,): (bool,) = sqlx::query_as(
        "SELECT COALESCE((
            SELECT verified_email_enabled FROM rtdb_auth.databases WHERE name = $1
        ), FALSE)",
    )
    .bind(db)
    .fetch_one(pool)
    .await?;
    Ok(allowed)
}

/// `true` when `email` is admitted to `db`: on the exact allowlist, or the
/// database has opted in to all verified email addresses via
/// `PATCH /admin/db/{db}/verified-email-access`. Guests and principals
/// without a verified email never reach this gate — `authorize` denies them
/// before it.
pub async fn db_admits_email(pool: &PgPool, db: &str, email: &str) -> Result<bool, RtDbError> {
    if db_email_allowlisted(pool, db, email).await? {
        return Ok(true);
    }
    db_allows_verified_email(pool, db).await
}

/// Resolves a bearer token to a `Principal`: first a machine-token digest
/// lookup (`rtdb_auth.machine_tokens`, revoked tokens excluded), then falls
/// back to session tokens. Errors `Unauthorized` if neither resolves.
///
/// ENH-005: the machine-token row also carries `read_only` and `tables`,
/// which are threaded onto `Principal::Machine` for the executors. Expiry is
/// NOT resolved here — it stays a live check in `authorize` so an expired
/// token that still resolves (for the live-reject path) is denied per-op.
pub async fn resolve_bearer(pool: &PgPool, token: &str) -> Result<Principal, RtDbError> {
    let hash = sha256_hex(token);

    // `(id, db_name, read_only, tables, capability, owner, insert_values, expires_at)`. `expires_at`
    // is read here only so the row shape matches the SELECT — it is NOT
    // threaded onto the Principal; `authorize` re-queries it live per-op.
    // `capability` decodes through the strict `HostCapability` deserializer
    // (the `Json` wrapper bridges JSONB ⇄ serde): a malformed stored value
    // fails closed rather than resolving as legacy.
    type MachineRow = (
        String,
        String,
        bool,
        Option<Vec<String>>,
        Option<Json<HostCapability>>,
        Option<String>,
        Option<Json<InsertValues>>,
        Option<i64>,
    );
    let machine: Option<MachineRow> = sqlx::query_as(
        "SELECT id, db_name, read_only, tables, capability, owner, insert_values, expires_at \
             FROM rtdb_auth.machine_tokens WHERE token_hash = $1 AND NOT revoked",
    )
    .bind(&hash)
    .fetch_optional(pool)
    .await?;

    if let Some((
        token_id,
        db,
        read_only,
        tables,
        capability,
        owner_scope,
        insert_values,
        _expires_at,
    )) = machine
    {
        return Ok(Principal::Machine {
            db,
            token_id,
            read_only,
            tables,
            host_capability: capability.map(|Json(cap)| cap),
            owner_scope,
            insert_values: insert_values.map(|Json(rules)| rules),
        });
    }

    if let Some(principal) = session::resolve_session(pool, token).await? {
        return Ok(principal);
    }

    Err(RtDbError::unauthorized("invalid token"))
}

/// Authorization for a database: a machine token must match `db` exactly and
/// still be un-revoked AND un-expired — checked live against
/// `rtdb_auth.machine_tokens` on every call, so a token revoked or expired
/// mid-session is denied on its very next operation rather than only at the
/// next fresh connection; a user must hold an unexpired session and be present
/// in `rtdb_auth.allowlist` for `db`.
/// Session expiry is checked against `expires_at`, captured once at session
/// resolution — a session's expiry is immutable once minted, so this cached
/// comparison is exactly as live as a fresh DB query, without costing one
/// per operation. Allowlist emails are stored lowercase (see
/// `admin::allowlist_write`), so the principal's email is lowercased here
/// before the lookup — the sole choke point for case-insensitive comparison.
pub async fn authorize(pool: &PgPool, principal: &Principal, db: &str) -> Result<(), RtDbError> {
    match principal {
        Principal::Machine {
            db: token_db,
            token_id,
            ..
        } => {
            if token_db != db {
                return Err(RtDbError::forbidden("token is not valid for this database"));
            }
            // Live check: the token must still be un-revoked AND un-expired.
            // `expires_at IS NULL` ⇒ never expires (legacy full-access path);
            // otherwise it must be in the future. Re-queried per op so a token
            // that expires or is revoked mid-session is denied on its next use.
            let (live,): (bool,) = sqlx::query_as(
                "SELECT EXISTS(SELECT 1 FROM rtdb_auth.machine_tokens \
                 WHERE id = $1 AND NOT revoked AND (expires_at IS NULL OR expires_at > $2))",
            )
            .bind(token_id)
            .bind(now_ms())
            .fetch_one(pool)
            .await?;
            if live {
                Ok(())
            } else {
                Err(RtDbError::unauthorized("token revoked or expired"))
            }
        }
        Principal::User {
            email,
            expires_at,
            anonymous,
            ..
        } => {
            // Live revocation: a session deleted via the admin surface must be
            // denied on its next op. (Non-admin path; admins bypass `authorize`
            // per-op and are covered by the explicit check in the WS arms.)
            session_still_valid(pool, principal).await?;
            if *expires_at < now_ms() {
                return Err(RtDbError::unauthorized("session expired"));
            }
            // SEC-103: an anonymous user is authorized for a database ONLY when
            // that database has opted in via `rtdb_auth.databases.anonymous_enabled`.
            // The instance-wide boot gate `RTDB_AUTH_ANONYMOUS_ENABLED` remains a
            // master kill switch enforced at mint time (`POST /auth/anonymous`
            // refuses when off), so no new anonymous principals arise while it is
            // off; this per-db check is the additional gate that closes the
            // "enabling anon for one guest app opens EVERY database" hole. The
            // column defaults FALSE (safe), so a db must be explicitly opted in
            // by an operator via `PATCH /admin/db/{db}/anonymous-access`. An
            // anonymous principal authorized for db A is rejected for db B.
            // Per-row `ownerField` still scopes it to its own documents.
            if *anonymous {
                if db_allows_anonymous(pool, db).await? {
                    return Ok(());
                }
                return Err(RtDbError::forbidden(
                    "anonymous access is not enabled for this database",
                ));
            }
            let Some(email) = email else {
                return Err(RtDbError::forbidden(
                    "user has no verified email and is not allowlisted for this database",
                ));
            };

            if db_admits_email(pool, db, email).await? {
                Ok(())
            } else {
                Err(RtDbError::forbidden(
                    "user is not allowlisted for this database",
                ))
            }
        }
    }
}

/// Live check that the session backing `principal` still exists (has not been
/// revoked via the admin surface, or tombstoned by
/// `POST /auth/session/revoke` — the tombstone keeps the row (and the
/// capability) but every live check excludes it via `revoked_at`). Mirrors the
/// machine-token per-op re-check: a session revoked mid-connection must be
/// denied on its very next op over an already-open `/sync`. `Ok(())` for
/// principals with no session hash. Errors `Unauthorized` ("session revoked")
/// when the row is gone or revoked. Expiry is handled separately by the cached
/// `expires_at` comparison in `authorize`; this check is purely for
/// revocation.
pub async fn session_still_valid(pool: &PgPool, principal: &Principal) -> Result<(), RtDbError> {
    let Some(hash) = principal.session_hash() else {
        return Ok(());
    };
    let (live,): (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM rtdb_auth.sessions \
         WHERE token_hash = $1 AND revoked_at IS NULL)",
    )
    .bind(hash)
    .fetch_one(pool)
    .await?;
    if live {
        Ok(())
    } else {
        Err(RtDbError::unauthorized("session revoked"))
    }
}

/// Per-row auth view threaded into the executors for model C's `authorize`
/// predicate evaluation. `user_id == None` ⇒ bypass (`Machine`/admin/scheduled);
/// `Some` ⇒ `$user`/`$email` markers in a `FilterExpr` resolve to this identity.
///
/// ENH-005 Task 4: `tables` carries the machine-token table allowlist so the
/// executor boundary can gate reads/writes/subscriptions without a separate
/// `&Principal` thread. `None` ⇒ all tables (admin/scheduled/`User`/full-access
/// machine tokens); `Some(non-empty)` ⇒ only those tables. An empty list is
/// treated as "no restriction" (mint-time contract: empty ⇒ `None`).
///
/// Held as owned `Option<String>` (rather than the brief's `&'a str` sketch) so
/// Task 5 can thread it through the executors without lifetime gymnastics.
/// `Default` is the bypass view (`user_id`/`email`/`tables` all `None`); the
/// `..Default::default()` spread keeps the many test literals that construct a
/// `PrincipalCtx` for per-row-auth scenarios stable when new fields are added.
///
/// `Serialize`/`Deserialize` (ENH-022 Stage 4c): a forwarded write carries the
/// origin's principal to the lease owner over NOTIFY so per-row authz
/// (`ownerField`/`collaboratorsField`, `$user`/`$email` markers) evaluates
/// against the SAME identity that authorized the write at the edge.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct PrincipalCtx {
    pub user_id: Option<String>,
    pub email: Option<String>,
    /// IMP-004: the machine token's stable id, threaded so the idempotency
    /// key namespace keys on an identity that does NOT move when the token's
    /// `tables` allowlist is updated in place (PATCH /admin/token/{id} — the
    /// namespace must not shift, or a keyed retry after the patch re-executes
    /// instead of replaying). Also stored on the jobs and runs this context
    /// creates, for their fire-time re-check. `None` for user/bypass contexts.
    #[serde(default)]
    pub token_id: Option<String>,
    pub tables: Option<Vec<String>>,
    /// Host machine authorization (host-machine-auth Task 1): the machine
    /// token's capability, threaded so enforcement (Task 2) and forwarded
    /// execution evaluate against the SAME restriction that authorized the
    /// request at the edge. `None` for legacy/`User`/system contexts.
    /// Absent fields decode as legacy. Restricted credentials require all
    /// replicas upgraded before cutover: old owners ignore this restriction
    /// (see `forward`'s rollout prerequisite).
    #[serde(default)]
    pub host_capability: Option<HostCapability>,
    /// PA-008: an owner-scoped machine token's single-owner boundary, carried
    /// so per-row enforcement (`ownerField` equality) and forwarded execution
    /// evaluate against the SAME scope that authorized the request at the
    /// edge. `None` for legacy/user/system contexts. `#[serde(default)]` keeps
    /// a mixed-version fleet decoding; the same rollout caveat as
    /// `host_capability` applies (restricted credentials require all replicas
    /// upgraded before cutover: old owners ignore this restriction).
    #[serde(default)]
    pub owner_scope: Option<String>,
    /// The machine token's per-table insert rules, carried so a forwarded
    /// write is judged by the same rules. The same rollout caveat as
    /// `host_capability` applies.
    #[serde(default)]
    pub insert_values: Option<InsertValues>,
    /// SEC-001: the durable enqueuer identity carried on a fire context so a
    /// `Schedule`/`StartWorkflow` step inside a user's mutate enqueues the
    /// background row AS THAT USER. `None` for bypass/machine contexts (and
    /// `#[serde(default)]` keeps a mixed-version fleet during a rolling
    /// multi-instance deploy decoding — a `Some` from a newer origin simply
    /// arrives as `None` on the older owner, which then fires as bypass).
    #[serde(default)]
    pub enqueuer: Option<EnqueuerIdentity>,
    /// Admin owner-bypass writes (`POST /admin/db/{db}/mutate`, the WS admin
    /// bypass): the only context allowed to patch/replace/delete rows of an
    /// `insertOnly` table. `#[serde(default)]` keeps mixed-version forwarding
    /// decoding (an older origin's context arrives as non-admin).
    #[serde(default)]
    pub admin: bool,
    /// The subscriber's session row digest (`Principal::User.session_hash`),
    /// captured at subscribe time and carried on every stored subscription so
    /// `fan_out` can re-check session liveness before pushing (a session
    /// revoked by ANY path — logout, admin revoke, `/auth/session/revoke` —
    /// stops receiving query updates). `None` for bypass/machine/system
    /// contexts and for principals without a session (those subscriptions keep
    /// the pre-existing unconditional fan-out). `#[serde(default)]` keeps
    /// mixed-version forwarding decoding (an older origin's context arrives
    /// without the field, falling back to the pre-existing unconditional
    /// fan-out — the safe posture for a rolling upgrade).
    #[serde(default)]
    pub session_hash: Option<String>,
}

impl PrincipalCtx {
    /// Bypass context: no user identity, no table restriction. Used for machine
    /// tokens (the table allowlist is populated separately by `row_ctx` for
    /// scoped tokens), the TTL reaper, schema migrations, and the WS admin
    /// bypass — every path that must NOT enforce per-row ownership
    /// (ownerField / collaboratorsField) or resolve `$user`/`$email` markers.
    /// Equivalent to the pre-Task-5 `owner = None`.
    ///
    /// SEC-001: user-enqueued scheduled jobs and workflow runs are the one
    /// exception to "background jobs run as system" — since that fix they
    /// fire with the ENQUEUER's per-row identity (see [`resolve_enqueuer`]);
    /// system/admin enqueues fire exactly as this bypass context, and
    /// machine-token enqueues add the token's id, allowlist and insert rules
    /// to it.
    pub fn bypass() -> Self {
        PrincipalCtx {
            user_id: None,
            email: None,
            token_id: None,
            tables: None,
            host_capability: None,
            owner_scope: None,
            insert_values: None,
            enqueuer: None,
            admin: false,
            session_hash: None,
        }
    }

    /// [`PrincipalCtx::bypass`] marked as an admin owner-bypass write, exempt
    /// from the `insertOnly` table gate.
    pub fn admin_bypass() -> Self {
        PrincipalCtx {
            admin: true,
            ..Self::bypass()
        }
    }
}

impl Principal {
    /// Builds the per-row auth view. `Machine` ⇒ identity bypass
    /// (`user_id = None`) but carries the table allowlist so the executor
    /// boundary can enforce it. `User` ⇒ `Some(user_id)` and `Some(email)` so
    /// `$email` predicates resolve; `User` principals are never table-scoped.
    pub fn row_ctx(&self) -> PrincipalCtx {
        match self {
            Principal::User {
                user_id,
                email,
                session_hash,
                ..
            } => PrincipalCtx {
                user_id: Some(user_id.clone()),
                email: email.clone(),
                token_id: None,
                tables: None,
                host_capability: None,
                owner_scope: None,
                insert_values: None,
                enqueuer: self.enqueuer(),
                admin: false,
                session_hash: session_hash.clone(),
            },
            Principal::Machine {
                token_id,
                tables,
                host_capability,
                owner_scope,
                insert_values,
                ..
            } => PrincipalCtx {
                user_id: None,
                email: None,
                token_id: Some(token_id.clone()),
                tables: tables.clone(),
                host_capability: host_capability.clone(),
                owner_scope: owner_scope.clone(),
                insert_values: insert_values.clone(),
                enqueuer: None,
                admin: false,
                session_hash: None,
            },
        }
    }
}

/// Schema-read authorization for a machine token on the admin introspection
/// routes. `Ok` only when the token is live (un-revoked AND un-expired, the
/// same per-op check as `authorize`), scoped to `db`, carries the additive
/// `schema_read` grant, and is NOT host-capability restricted (a restricted
/// credential is denied outright — the grant never widens a host restriction).
/// GET-only enforcement lives in the router: only GET routes are registered on
/// the schema-read router, so no method filtering happens here.
pub async fn authorize_schema_read(
    pool: &PgPool,
    token_id: &str,
    token_db: &str,
    db: &str,
) -> Result<(), RtDbError> {
    if token_db != db {
        return Err(RtDbError::forbidden("token is not valid for this database"));
    }
    // Live check, re-queried per request: a token revoked or expired after the
    // mint is denied on its very next schema read.
    let (live,): (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM rtdb_auth.machine_tokens \
         WHERE id = $1 AND NOT revoked AND (expires_at IS NULL OR expires_at > $2))",
    )
    .bind(token_id)
    .bind(now_ms())
    .fetch_one(pool)
    .await?;
    if !live {
        return Err(RtDbError::unauthorized("token revoked or expired"));
    }
    // The grant itself, plus the host-capability deny. A dedicated query keeps
    // `Principal` (and every transport's resolution path) untouched.
    let (granted,): (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM rtdb_auth.machine_tokens \
         WHERE id = $1 AND schema_read AND capability IS NULL)",
    )
    .bind(token_id)
    .fetch_one(pool)
    .await?;
    if granted {
        Ok(())
    } else {
        Err(RtDbError::forbidden("token is not scoped for schema reads"))
    }
}

/// ENH-005 Task 4: table allowlist gate for machine tokens. The executor
/// boundary (reads in `query::execute_query`, every write step in
/// `txn::execute_txn`, subscription registration in `subs::register`) calls this
/// with the `PrincipalCtx` already in scope. `tables = None` (admin, scheduled,
/// `User`, full-access machine tokens) and `tables = Some([])` (treated as
/// no-restriction, matching the mint-time contract) bypass; only
/// `tables = Some(non-empty)` restricts, rejecting a table not on the list with
/// `Forbidden`. A pure read-only gate — writes nothing, leaves the single-writer
/// invariant untouched.
pub fn authorize_table(ctx: &PrincipalCtx, table: &str) -> Result<(), RtDbError> {
    host_policy::document_table(ctx, table)?;
    if let Some(list) = &ctx.tables
        && !list.is_empty()
        && !list.iter().any(|t| t == table)
    {
        return Err(RtDbError::forbidden("token is not scoped for this table"));
    }
    Ok(())
}

/// PA-008 fail-closed table gate: an owner-scoped machine token may only touch
/// tables that declare an `ownerField` — there is no owner to compare against
/// on a table without one, so every read and write is refused rather than
/// silently bypassing the boundary. `403 FORBIDDEN` is the TABLE-level denial
/// (same severity class as the table allowlist and insertOnly gates).
pub(crate) fn authorize_owner_scope_table(
    table_def: &crate::schema::TableDef,
    ctx: &PrincipalCtx,
) -> Result<(), RtDbError> {
    if ctx.owner_scope.is_some() && table_def.owner_field.is_none() {
        return Err(RtDbError::forbidden(
            "token is owner-scoped but the table declares no ownerField",
        ));
    }
    Ok(())
}

/// PA-008: the control-flow steps fire their jobs later as the system
/// (bypass) principal — scheduled txns and workflow steps do not carry the
/// caller's owner scope, so an owner-scoped token is refused outright rather
/// than handed a way out of its boundary. The restriction is deliberate and
/// cheap to relax later (thread the scope through `EnqueuerIdentity`).
pub fn refuse_owner_scope_control_flow(ctx: &PrincipalCtx) -> Result<(), RtDbError> {
    if ctx.owner_scope.is_some() {
        return Err(RtDbError::forbidden(
            "owner-scoped tokens cannot schedule transactions or start workflows",
        ));
    }
    Ok(())
}

/// The per-op PrincipalCtx with the machine token's PATCH-able scope read
/// LIVE (the token PATCH, admin in-place scope updates): `row_ctx` captures
/// the allowlist once at resolution, which would leave an open WS connection
/// pinned to the pre-PATCH scope until reconnect. Callers run this after
/// `authorize` succeeded, so the token is known live; a racing revoke that
/// removes the row between the two reads simply keeps the captured list for
/// that one op (the next op's `authorize` denies).
pub async fn principal_ctx_live(
    pool: &PgPool,
    principal: &Principal,
) -> Result<PrincipalCtx, RtDbError> {
    let mut ctx = principal.row_ctx();
    if let Principal::Machine { token_id, .. } = principal
        && let Some(live) = tokens::live_scope(pool, token_id).await?
    {
        ctx.tables = live.tables;
        ctx.owner_scope = live.owner;
        ctx.insert_values = live.insert_values.map(|Json(rules)| rules);
    }
    Ok(ctx)
}

/// Idempotently seeds `RTDB_ADMIN_EMAILS` into `rtdb_auth.admins` at startup
/// (see `main.rs`). Emails are lowercased and trimmed; blanks are skipped.
/// Seeded rows carry a NULL `github_id` and are matched by email at login.
pub async fn seed_admin_emails(pool: &PgPool, emails: &[String]) -> Result<(), RtDbError> {
    let now = now_ms();
    for raw in emails {
        let email = raw.trim().to_lowercase();
        if email.is_empty() {
            continue;
        }
        sqlx::query(
            "INSERT INTO rtdb_auth.admins (email, github_id, added_at) VALUES ($1, NULL, $2) \
             ON CONFLICT (email) DO NOTHING",
        )
        .bind(&email)
        .bind(now)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Whether `principal` is a server-wide dashboard admin — present in
/// `rtdb_auth.admins` by email (lowercased) or GitHub id. Machine principals are
/// never admin. Used by the admin gate (`admin::require_admin`) and the dashboard
/// WS bypass (Phase 5). Returns `false` on DB error rather than propagating, so a
/// transient failure degrades to "not admin" (deny) without an error envelope —
/// but the error is logged so a Postgres outage locking out admins is observable
/// and not silently misdiagnosed as "user is not an admin".
pub async fn is_admin(pool: &PgPool, principal: &Principal) -> bool {
    match try_is_admin(pool, principal).await {
        Ok(admin) => admin,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "is_admin lookup failed; denying as not-admin (safe default)"
            );
            false
        }
    }
}

/// [`is_admin`] with the database error surfaced, for callers that must tell
/// "not an admin" apart from "could not check" (the SEC-301 push-path gate
/// retains subscribers across a Postgres blip rather than severing them).
async fn try_is_admin(pool: &PgPool, principal: &Principal) -> Result<bool, sqlx::Error> {
    let Principal::User {
        email, github_id, ..
    } = principal
    else {
        return Ok(false);
    };
    // An anonymous user (no email) is never a dashboard admin.
    let Some(email) = email else {
        return Ok(false);
    };
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM rtdb_auth.admins WHERE email = $1 OR github_id = $2)",
    )
    .bind(email.to_lowercase())
    .bind(*github_id)
    .fetch_one(pool)
    .await
}

/// SEC-301 push-path liveness: whether a stored subscription's credential may
/// still receive pushes. Mirrors `ws::authorize_op` so a de-admined, revoked,
/// expired or de-allowlisted subscriber stops receiving pushes at the next
/// fan-out batch. `admin` is whether the subscription was admitted through the
/// admin bypass: that bypass is re-justified against the live
/// `rtdb_auth.admins` list, otherwise the per-database `authorize` runs. A
/// database error surfaces as a non-auth error so the caller treats it as
/// transient, never as a revocation.
pub async fn push_still_authorized(
    pool: &PgPool,
    principal: &Principal,
    db: &str,
    admin: bool,
) -> Result<(), RtDbError> {
    if !admin {
        return authorize(pool, principal, db).await;
    }
    if !try_is_admin(pool, principal).await? {
        return Err(RtDbError::forbidden("admin access revoked"));
    }
    session_still_valid(pool, principal).await?;
    if let Principal::User { expires_at, .. } = principal
        && *expires_at < now_ms()
    {
        return Err(RtDbError::unauthorized("session expired"));
    }
    Ok(())
}

/// Wire-facing identity for a resolved principal (see `protocol::AuthedUser`).
/// A machine token's name is not an identity, so `name` is always `None` for
/// `Machine`. A user's stable opaque `user_id` (the `rtdb_auth.users.id` that
/// survives provider-side email/name changes) is exposed for every user
/// principal, user or anonymous; machines carry no identity and omit it.
pub fn authed_user(p: &Principal) -> AuthedUser {
    match p {
        Principal::Machine { .. } => AuthedUser {
            kind: UserKind::Machine,
            email: None,
            name: None,
            github_login: None,
            github_id: None,
            user_id: None,
            session_id: None,
        },
        Principal::User {
            user_id,
            email,
            name,
            github_id,
            github_login,
            session_id,
            ..
        } => AuthedUser {
            kind: UserKind::User,
            email: email.clone(),
            name: name.clone(),
            github_login: github_login.clone(),
            github_id: *github_id,
            user_id: Some(user_id.clone()),
            session_id: session_id.clone(),
        },
    }
}

// --- QA-004: one `resolve_user` for every OAuth provider -------------------
//
// Every provider used to hand-roll its own "find or create the user" block.
// `resolve_user` below is the one implementation they all share, so the
// resolution rules can't silently drift between providers again.
//
// All six now persist a stable per-provider subject and resolve by that
// column first, falling back to linking an existing email-keyed row only when
// the subject is not yet on file. Google, GitLab and OIDC previously had no
// such column and resolved purely by the UNIQUE `email` column, which forked a
// second account whenever the provider-side email changed; they key on
// `google_sub`/`gitlab_id`/`oidc_sub` now (see `db.rs` for the columns).

/// The fixed set of columns `resolve_user` may splice into SQL as
/// `provider_id_column`. Every provider passes one of these `&'static str`
/// constants — never a caller-supplied string — so the interpolation can
/// never carry attacker-controlled text; the identifier *value* still binds
/// through `$n` like any other parameter.
pub const PROVIDER_COL_GITHUB_ID: &str = "github_id";
pub const PROVIDER_COL_APPLE_SUB: &str = "apple_sub";
pub const PROVIDER_COL_MICROSOFT_SUB: &str = "microsoft_sub";
pub const PROVIDER_COL_GOOGLE_SUB: &str = "google_sub";
pub const PROVIDER_COL_GITLAB_ID: &str = "gitlab_id";
pub const PROVIDER_COL_OIDC_SUB: &str = "oidc_sub";

/// How `resolve_user` reports a unique-violation race on the final
/// insert/update. The three providers disagreed before consolidation
/// (GitHub and Microsoft returned `PRECONDITION_FAILED`, Apple returned
/// `CONFLICT`); both are preserved verbatim here per provider — GitHub's is
/// asserted by `oauth_test.rs`, Microsoft's by its own DB-level tests — so no
/// existing wire contract shifts. Google/GitLab/OIDC use `Conflict` as the
/// more descriptive default.
#[derive(Debug, Clone, Copy)]
pub enum ConflictStyle {
    Precondition,
    Conflict,
}

/// Normalizes a provider-supplied profile name for `ProviderIdentity::display_name`:
/// trims surrounding whitespace and treats an empty result as no name at all.
/// Several providers return `""` rather than omitting the field, and a blank
/// display name is worse than none — `None` lets a consumer fall back to the
/// email, `Some("")` renders as nothing.
pub fn normalize_display_name(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|name| !name.is_empty())
}

/// Longest `login` / display name stored from an IdP (RT-051), in characters.
const MAX_PROFILE_TEXT_CHARS: usize = 256;
/// Longest email accepted (RFC 5321 path limit).
const MAX_EMAIL_BYTES: usize = 320;

/// Zero-width, bidi-control and other invisible format characters that make two
/// visually identical emails distinct strings. `char::is_whitespace` does not
/// match them.
fn is_invisible_format_char(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2064}'
            | '\u{FEFF}'
    )
}

/// Validates an email and returns it lowercased (IMP-014). Rejects, rather than
/// repairs, an empty value, anything over 320 bytes, any whitespace, control or
/// invisible format character, and anything but exactly one `@` with text on
/// both sides. IdP emails go through this untrimmed on purpose: trimming a
/// verified `" victim@x.io"` would email-link the IdP user onto the real
/// `victim@x.io` account.
pub fn validate_email(raw: &str) -> Result<String, RtDbError> {
    let invalid = || RtDbError::bad_request("email is not valid");
    if raw.is_empty() || raw.len() > MAX_EMAIL_BYTES {
        return Err(invalid());
    }
    if raw
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || is_invisible_format_char(c))
    {
        return Err(invalid());
    }
    match raw.split_once('@') {
        Some((local, domain))
            if !local.is_empty() && !domain.is_empty() && !domain.contains('@') =>
        {
            Ok(raw.to_lowercase())
        }
        _ => Err(invalid()),
    }
}

/// Operator-typed email (admin allowlist, admin members): surrounding
/// whitespace is trimmed (a typo, not an identity), then [`validate_email`].
pub fn normalize_operator_email(raw: &str) -> Result<String, RtDbError> {
    validate_email(raw.trim())
}

/// Bounds IdP-supplied free text before it is stored (RT-051): strips control
/// characters, trims, and truncates to `MAX_PROFILE_TEXT_CHARS` characters
/// (never a byte slice, which can split a UTF-8 sequence).
fn sanitize_profile_text(raw: &str) -> String {
    raw.chars()
        .filter(|c| !c.is_control())
        .take(MAX_PROFILE_TEXT_CHARS)
        .collect::<String>()
        .trim()
        .to_string()
}

/// The identity a provider extracted from its token exchange / claims,
/// normalized for `resolve_user`.
pub struct ProviderIdentity<'a> {
    pub provider_id_column: &'static str,
    pub provider_id: &'a str,
    pub login: &'a str,
    pub email: &'a str,
    /// The provider's free-form profile name, stored on `users.name` and
    /// surfaced as `AuthedUser.name`. Display-only and never an identity key.
    /// `None` when the provider supplies no usable name, which leaves any
    /// stored name intact rather than clearing it (see `resolve_user`).
    pub display_name: Option<&'a str>,
    /// Whether step (b) below — linking an existing email-keyed row that has
    /// no value for `provider_id_column` — is permitted at all. `true` for
    /// every provider except Microsoft, which passes
    /// `xms_edov` ("email domain owner verified"): SEC-102's nOAuth defense
    /// requires that a tenant-spoofable, domain-unverified email can never
    /// adopt an existing account. This is a deliberate deviation from the
    /// audit's literal 4-field struct sketch — the plan's flat "match by
    /// provider_id_column, else email-link, else insert" would have silently
    /// reintroduced the nOAuth hole for Microsoft if applied uniformly.
    pub allow_email_link: bool,
    pub conflict_style: ConflictStyle,
}

/// Resolves (finds or creates) the `rtdb_auth.users` row for a completed
/// OAuth login and returns its id.
///
/// One resolution shape for every provider, keyed on the stable per-provider
/// subject column named by `id.provider_id_column`:
///
/// 1. An existing user with this `provider_id_column` value (a returning
///    user of this provider) is reused, with `login`/`email` refreshed — so a
///    provider-side email change follows the account instead of forking it.
///    `name` refreshes the same way, except that a `display_name` of `None`
///    leaves the stored value alone (`COALESCE`): a provider with no profile
///    name must not erase one another provider supplied. The email-link step
///    below writes `name` under the same rule.
/// 2. Otherwise, when `id.allow_email_link` is true and the verified email
///    already belongs to an account not yet linked to this provider
///    (`provider_id_column IS NULL`), that account is linked by setting its
///    `provider_id_column`. Both providers verified the email, so this is the
///    same person. This is also what adopts a pre-existing Google/GitLab/OIDC
///    row from before those three had a subject column — their first login
///    after the upgrade links; every later login matches at step (1).
/// 3. Otherwise a new row is inserted.
///
/// A UNIQUE violation on a write is first taken to be a concurrent sign-in that
/// got there between the reads and the write: the whole resolution runs once
/// more in a new transaction, which finds or links the winner's row. A second
/// violation is a real conflict (the email belongs to a *different* account)
/// and is mapped per `id.conflict_style` rather than leaked as a 500.
pub async fn resolve_user(pool: &PgPool, id: ProviderIdentity<'_>) -> Result<String, RtDbError> {
    // Only `github_id` is a non-text column (bigint); the value still arrives
    // as `&str` (the plan's struct shape), so it is cast explicitly rather
    // than bound as a mismatched type. Every other subject column is text and
    // needs no cast.
    let cast = if id.provider_id_column == PROVIDER_COL_GITHUB_ID {
        "::bigint"
    } else {
        ""
    };
    let email = validate_email(id.email)?;
    let email = email.as_str();
    let login = Some(sanitize_profile_text(id.login))
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| email.to_string());
    let login = login.as_str();
    let display_name = id
        .display_name
        .map(sanitize_profile_text)
        .filter(|n| !n.is_empty());
    let display_name = display_name.as_deref();

    let account = Account {
        id: &id,
        cast,
        login,
        email,
        display_name,
    };
    let result = match resolve_once(pool, &account).await {
        Err(err) if is_unique_violation(&err) => resolve_once(pool, &account).await,
        result => result,
    };
    result.map_err(|e| map_conflict(e, id.conflict_style))
}

/// The sanitized values one `resolve_user` call writes.
struct Account<'a> {
    id: &'a ProviderIdentity<'a>,
    cast: &'static str,
    login: &'a str,
    email: &'a str,
    display_name: Option<&'a str>,
}

/// One pass of the three resolution steps in its own transaction.
async fn resolve_once(pool: &PgPool, account: &Account<'_>) -> Result<String, sqlx::Error> {
    let Account {
        id,
        cast,
        login,
        email,
        display_name,
    } = *account;
    // RT-047: `users.login` doubles as the GitHub handle (`github_login`
    // pairs it with `github_id`), so only GitHub may rewrite it on an account
    // that has GitHub linked.
    let login_set = |param: &str| {
        if id.provider_id_column == PROVIDER_COL_GITHUB_ID {
            format!("login = {param}")
        } else {
            format!("login = CASE WHEN github_id IS NULL THEN {param} ELSE login END")
        }
    };

    let mut tx = pool.begin().await?;

    // (1) returning user of this provider: reuse the row, refresh login/email.
    let select_sql = format!(
        "SELECT id FROM rtdb_auth.users WHERE {col} = $1{cast}",
        col = id.provider_id_column,
    );
    if let Some((row_id,)) = sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(select_sql))
        .bind(id.provider_id)
        .fetch_optional(&mut *tx)
        .await?
    {
        let update_sql = format!(
            "UPDATE rtdb_auth.users \
             SET {login_set}, email = $2, name = COALESCE($3::text, name) \
             WHERE id = $4",
            login_set = login_set("$1"),
        );
        sqlx::query(sqlx::AssertSqlSafe(update_sql))
            .bind(login)
            .bind(email)
            .bind(display_name)
            .bind(&row_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(row_id);
    }

    // (2) link an email-keyed account not yet linked to this provider.
    if id.allow_email_link {
        let link_sql = format!(
            "UPDATE rtdb_auth.users \
             SET {col} = $1{cast}, {login_set}, name = COALESCE($3::text, name) \
             WHERE email = $4 AND {col} IS NULL \
             RETURNING id",
            col = id.provider_id_column,
            login_set = login_set("$2"),
        );
        if let Some((row_id,)) = sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(link_sql))
            .bind(id.provider_id)
            .bind(login)
            .bind(display_name)
            .bind(email)
            .fetch_optional(&mut *tx)
            .await?
        {
            tx.commit().await?;
            return Ok(row_id);
        }
    }

    // (3) brand-new user.
    let row_id = new_id();
    let now = now_ms();
    let insert_sql = format!(
        "INSERT INTO rtdb_auth.users (id, {col}, login, email, name, created_at) \
         VALUES ($1, $2{cast}, $3, $4, $5, $6)",
        col = id.provider_id_column,
    );
    sqlx::query(sqlx::AssertSqlSafe(insert_sql))
        .bind(&row_id)
        .bind(id.provider_id)
        .bind(login)
        .bind(email)
        .bind(display_name)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(row_id)
}

fn is_unique_violation(err: &sqlx::Error) -> bool {
    matches!(
        err,
        sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505")
    )
}

/// Maps a Postgres unique-violation (`23505`) from a `resolve_user` write to
/// a deliberate conflict response per `style` (see `ConflictStyle`). Any
/// other database error passes through as the usual internal-error mapping
/// (logged, never leaked).
fn map_conflict(err: sqlx::Error, style: ConflictStyle) -> RtDbError {
    if !is_unique_violation(&err) {
        return RtDbError::from(err);
    }
    match style {
        ConflictStyle::Precondition => {
            RtDbError::precondition("email already linked to another sign-in method")
        }
        ConflictStyle::Conflict => RtDbError::conflict("account conflict"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_display_name_trims_and_drops_blanks() {
        assert_eq!(
            normalize_display_name(Some("  Ada Lovelace  ")),
            Some("Ada Lovelace")
        );
        assert_eq!(normalize_display_name(Some("")), None);
        assert_eq!(normalize_display_name(Some("   ")), None);
        assert_eq!(normalize_display_name(None), None);
    }

    #[test]
    fn authed_user_for_machine_has_no_email_or_name() {
        let principal = Principal::Machine {
            db: "d".to_string(),
            token_id: "t".to_string(),
            read_only: false,
            tables: None,
            host_capability: None,
            owner_scope: None,
            insert_values: None,
        };
        let user = authed_user(&principal);
        assert_eq!(user.kind, UserKind::Machine);
        assert_eq!(user.email, None);
        assert_eq!(user.name, None);
        assert_eq!(user.user_id, None);
    }

    #[test]
    fn authed_user_for_user_carries_email_and_name() {
        let principal = Principal::User {
            user_id: "u".to_string(),
            email: Some("a@b.com".to_string()),
            name: Some("Alice".to_string()),
            expires_at: i64::MAX,
            anonymous: false,
            github_id: None,
            github_login: None,
            session_hash: None,
            session_id: None,
        };
        let user = authed_user(&principal);
        assert_eq!(user.kind, UserKind::User);
        assert_eq!(user.email, Some("a@b.com".to_string()));
        assert_eq!(user.name, Some("Alice".to_string()));
        assert_eq!(user.github_id, None);
        assert_eq!(user.github_login, None);
        assert_eq!(user.user_id, Some("u".to_string()));
    }

    #[test]
    fn authed_user_for_user_surfaces_github_identity() {
        let principal = Principal::User {
            user_id: "u".to_string(),
            email: Some("a@b.com".to_string()),
            name: Some("Alice".to_string()),
            expires_at: i64::MAX,
            anonymous: false,
            github_id: Some(42),
            github_login: Some("alice".to_string()),
            session_hash: None,
            session_id: None,
        };
        let user = authed_user(&principal);
        assert_eq!(user.github_id, Some(42));
        assert_eq!(user.github_login, Some("alice".to_string()));
        assert_eq!(user.user_id, Some("u".to_string()));
    }
}

/// QA-004 `resolve_user` coverage. Shared dev Postgres (never
/// created/dropped); every value is uuid-unique so tests never collide.
#[cfg(test)]
mod resolve_user_tests {
    use super::*;
    use crate::error::ErrorCode;

    async fn users_pool() -> PgPool {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .idle_timeout(std::time::Duration::from_secs(1))
            .connect(&url)
            .await
            .expect("connect to dev postgres");
        crate::db::bootstrap(&pool)
            .await
            .expect("bootstrap rtdb_auth");
        pool
    }

    fn uniq(prefix: &str) -> String {
        format!("{prefix}-{}", uuid::Uuid::now_v7().simple())
    }

    async fn user_row(
        pool: &PgPool,
        id: &str,
    ) -> (String, String, Option<i64>, Option<String>, Option<String>) {
        sqlx::query_as::<_, (String, String, Option<i64>, Option<String>, Option<String>)>(
            "SELECT login, email, github_id, apple_sub, microsoft_sub \
             FROM rtdb_auth.users WHERE id = $1",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("user row exists")
    }

    async fn insert_email_user(pool: &PgPool, login: &str, email: &str) -> String {
        let id = new_id();
        sqlx::query(
            "INSERT INTO rtdb_auth.users (id, login, email, created_at) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(&id)
        .bind(login)
        .bind(email)
        .bind(now_ms())
        .execute(pool)
        .await
        .expect("pre-insert email-keyed user");
        id
    }

    fn apple_identity<'a>(sub: &'a str, login: &'a str, email: &'a str) -> ProviderIdentity<'a> {
        ProviderIdentity {
            provider_id_column: PROVIDER_COL_APPLE_SUB,
            provider_id: sub,
            login,
            email,
            display_name: None,
            allow_email_link: true,
            conflict_style: ConflictStyle::Conflict,
        }
    }

    async fn name_of(pool: &PgPool, id: &str) -> Option<String> {
        let (value,): (Option<String>,) =
            sqlx::query_as("SELECT name FROM rtdb_auth.users WHERE id = $1")
                .bind(id)
                .fetch_one(pool)
                .await
                .expect("user row exists");
        value
    }

    // --- id-keyed path (github_id / apple_sub / microsoft_sub) -------------

    #[tokio::test]
    async fn id_keyed_insert_creates_a_brand_new_user() {
        let pool = users_pool().await;
        let sub = uniq("sub");
        let login = uniq("login");
        let email = format!("{}@resolve-user-test.example", uniq("a"));

        let id = resolve_user(&pool, apple_identity(&sub, &login, &email))
            .await
            .expect("insert brand-new user");

        let (row_login, row_email, _, row_sub, _) = user_row(&pool, &id).await;
        assert_eq!(row_login, login);
        assert_eq!(row_email, email);
        assert_eq!(row_sub.as_deref(), Some(sub.as_str()));
    }

    /// The scenario QA-004 exists to fix: a returning user is found by their
    /// stable provider id even though the provider's email for them changed —
    /// the row is reused and the email follows the account instead of
    /// forking a new row.
    #[tokio::test]
    async fn id_keyed_returning_user_is_reused_when_provider_email_changed() {
        let pool = users_pool().await;
        let sub = uniq("sub");
        let old_email = format!("{}@resolve-user-test.example", uniq("old"));
        let first_id = resolve_user(&pool, apple_identity(&sub, &uniq("login-a"), &old_email))
            .await
            .expect("initial insert");

        let new_login = uniq("login-b");
        let new_email = format!("{}@resolve-user-test.example", uniq("new"));
        let second_id = resolve_user(&pool, apple_identity(&sub, &new_login, &new_email))
            .await
            .expect("returning-user resolve");

        assert_eq!(second_id, first_id, "same provider id reuses the row");
        let (row_login, row_email, _, row_sub, _) = user_row(&pool, &first_id).await;
        assert_eq!(
            row_login, new_login,
            "login follows the provider-side change"
        );
        assert_eq!(
            row_email, new_email,
            "email follows the provider-side change"
        );
        assert_eq!(row_sub.as_deref(), Some(sub.as_str()));
    }

    #[tokio::test]
    async fn id_keyed_links_an_unlinked_email_keyed_account_when_allowed() {
        let pool = users_pool().await;
        let email = format!("{}@resolve-user-test.example", uniq("carol"));
        let existing_id = insert_email_user(&pool, &uniq("gh-carol"), &email).await;

        let sub = uniq("sub");
        let id = resolve_user(&pool, apple_identity(&sub, &uniq("login-carol"), &email))
            .await
            .expect("link by email");

        assert_eq!(
            id, existing_id,
            "the existing account is adopted, not forked"
        );
        let (_, _, _, row_sub, _) = user_row(&pool, &existing_id).await;
        assert_eq!(row_sub.as_deref(), Some(sub.as_str()));
    }

    /// SEC-102 regression guard: with `allow_email_link: false` (Microsoft's
    /// nOAuth defense), the victim's existing row must never be adopted even
    /// though the identity's provider id is new — a fresh account is created
    /// instead. Mirrors the real caller contract: a provider that cannot
    /// verify the email domain (`microsoft.rs::parse_identity`) never passes
    /// the raw, potentially spoofed victim email through to `resolve_user`
    /// in the first place — it substitutes a safe, provider-namespaced
    /// contact address (the UPN) — so the identity here uses a distinct
    /// email, exactly as every real caller does.
    #[tokio::test]
    async fn id_keyed_never_links_by_email_when_link_is_disallowed() {
        let pool = users_pool().await;
        let victim_email = format!("{}@resolve-user-test.example", uniq("victim"));
        let victim_id = insert_email_user(&pool, &uniq("gh-victim"), &victim_email).await;

        let sub = uniq("sub");
        let login = uniq("login-attacker");
        let safe_email = format!("{}@resolve-user-test.example", uniq("attacker"));
        let mut identity = apple_identity(&sub, &login, &safe_email);
        identity.allow_email_link = false;
        let id = resolve_user(&pool, identity)
            .await
            .expect("a fresh account is created instead");

        assert_ne!(id, victim_id, "the victim account is never adopted");
        let (_, row_email, _, row_sub, _) = user_row(&pool, &victim_id).await;
        assert_eq!(row_email, victim_email);
        assert_eq!(row_sub, None, "the victim row stays unlinked");
    }

    /// First sign-ins of one new identity that overlap all resolve to one user.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlapping_first_sign_ins_resolve_to_one_user() {
        let pool = users_pool().await;
        for _ in 0..40 {
            let sub = uniq("sub");
            let email = format!("{}@resolve-user-test.example", uniq("overlap"));
            let tasks: Vec<_> = (0..4)
                .map(|_| {
                    let (pool, sub, email) = (pool.clone(), sub.clone(), email.clone());
                    tokio::spawn(async move {
                        resolve_user(&pool, apple_identity(&sub, "login", &email)).await
                    })
                })
                .collect();
            let mut ids = std::collections::BTreeSet::new();
            for task in tasks {
                ids.insert(task.await.expect("join").expect("no conflict"));
            }
            assert_eq!(ids.len(), 1, "one identity, one account");
        }
    }

    /// Two providers with one verified email, at once: the loser of the insert
    /// links to the winner's account.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlapping_first_sign_ins_of_two_providers_link_one_account() {
        let pool = users_pool().await;
        for _ in 0..40 {
            let email = format!("{}@resolve-user-test.example", uniq("two"));
            let tasks: Vec<_> = [PROVIDER_COL_APPLE_SUB, PROVIDER_COL_GOOGLE_SUB]
                .into_iter()
                .map(|column| {
                    let (pool, email, sub) = (pool.clone(), email.clone(), uniq("sub"));
                    tokio::spawn(async move {
                        let mut identity = apple_identity(&sub, "login", &email);
                        identity.provider_id_column = column;
                        resolve_user(&pool, identity).await
                    })
                })
                .collect();
            let mut ids = std::collections::BTreeSet::new();
            for task in tasks {
                ids.insert(task.await.expect("join").expect("no conflict"));
            }
            assert_eq!(ids.len(), 1, "one verified email, one account");
        }
    }

    #[tokio::test]
    async fn id_keyed_insert_conflict_maps_to_the_requested_style() {
        let pool = users_pool().await;
        let taken_email = format!("{}@resolve-user-test.example", uniq("taken"));
        insert_email_user(&pool, &uniq("gh-owner"), &taken_email).await;

        let sub = uniq("sub");
        let login = uniq("login");
        let mut identity = apple_identity(&sub, &login, &taken_email);
        identity.allow_email_link = false; // force the race onto the INSERT
        identity.conflict_style = ConflictStyle::Precondition;
        let err = resolve_user(&pool, identity).await.unwrap_err();

        assert_eq!(err.code, ErrorCode::PreconditionFailed);
        assert_ne!(err.code, ErrorCode::Internal);
    }

    #[tokio::test]
    async fn github_id_column_casts_the_text_provider_id_to_bigint() {
        let pool = users_pool().await;
        let github_id: i64 = 900_000_000 + (uuid::Uuid::now_v7().as_u128() % 90_000_000) as i64;
        let github_id_str = github_id.to_string();
        let login = uniq("gh-login");
        let email = format!("{}@resolve-user-test.example", uniq("gh"));

        let id = resolve_user(
            &pool,
            ProviderIdentity {
                provider_id_column: PROVIDER_COL_GITHUB_ID,
                provider_id: &github_id_str,
                login: &login,
                email: &email,
                display_name: None,
                allow_email_link: true,
                conflict_style: ConflictStyle::Precondition,
            },
        )
        .await
        .expect("insert with a bigint-cast provider id");

        let (_, _, row_github_id, _, _) = user_row(&pool, &id).await;
        assert_eq!(row_github_id, Some(github_id));
    }

    // --- Google / GitLab / OIDC subject columns ---------------------------
    //
    // These three used to resolve on the UNIQUE `email` column alone, so a
    // provider-side email change forked a second account. They now carry a
    // stable subject (`google_sub`/`gitlab_id`/`oidc_sub`) and take the same
    // three-step path as GitHub/Apple/Microsoft.

    fn subject_identity<'a>(
        column: &'static str,
        subject: &'a str,
        login: &'a str,
        email: &'a str,
    ) -> ProviderIdentity<'a> {
        ProviderIdentity {
            provider_id_column: column,
            provider_id: subject,
            login,
            email,
            display_name: None,
            allow_email_link: true,
            conflict_style: ConflictStyle::Conflict,
        }
    }

    async fn subject_of(pool: &PgPool, id: &str, column: &str) -> Option<String> {
        let (value,): (Option<String>,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {column} FROM rtdb_auth.users WHERE id = $1"
        )))
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("user row exists");
        value
    }

    #[tokio::test]
    async fn subject_keyed_insert_creates_a_brand_new_user() {
        let pool = users_pool().await;
        let login = uniq("login");
        let email = format!("{}@resolve-user-test.example", uniq("g"));
        let sub = uniq("google-sub");

        let id = resolve_user(
            &pool,
            subject_identity(PROVIDER_COL_GOOGLE_SUB, &sub, &login, &email),
        )
        .await
        .expect("insert brand-new user");

        let (row_login, row_email, ..) = user_row(&pool, &id).await;
        assert_eq!(row_login, login);
        assert_eq!(row_email, email);
        assert_eq!(subject_of(&pool, &id, "google_sub").await, Some(sub));
    }

    /// The bug this column exists to fix: a second login carrying the SAME
    /// provider subject but a DIFFERENT email must reuse the row and follow
    /// the email change, not insert a second account. Runs for all three
    /// newly-keyed providers.
    #[tokio::test]
    async fn subject_keyed_email_change_reuses_the_row() {
        let pool = users_pool().await;
        for (column, tag) in [
            (PROVIDER_COL_GOOGLE_SUB, "google_sub"),
            (PROVIDER_COL_GITLAB_ID, "gitlab_id"),
            (PROVIDER_COL_OIDC_SUB, "oidc_sub"),
        ] {
            let sub = uniq(tag);
            let old_email = format!("{}@resolve-user-test.example", uniq("before"));
            let new_email = format!("{}@resolve-user-test.example", uniq("after"));

            let first_id = resolve_user(
                &pool,
                subject_identity(column, &sub, &uniq("login-a"), &old_email),
            )
            .await
            .expect("initial insert");

            let new_login = uniq("login-b");
            let second_id = resolve_user(
                &pool,
                subject_identity(column, &sub, &new_login, &new_email),
            )
            .await
            .expect("returning-user resolve after an email change");

            assert_eq!(
                second_id, first_id,
                "{tag}: the same subject reuses the row across an email change"
            );
            let (row_login, row_email, ..) = user_row(&pool, &first_id).await;
            assert_eq!(row_email, new_email, "{tag}: email follows the change");
            assert_eq!(row_login, new_login, "{tag}: login follows the change");
        }
    }

    /// The upgrade path: a row that predates the subject columns has a NULL
    /// subject, so the owner's first post-upgrade login links it (step 2)
    /// instead of forking, and the subject is written for every later login.
    #[tokio::test]
    async fn subject_keyed_first_login_adopts_a_pre_existing_email_row() {
        let pool = users_pool().await;
        let email = format!("{}@resolve-user-test.example", uniq("legacy"));
        let existing = insert_email_user(&pool, &uniq("legacy-login"), &email).await;
        let sub = uniq("oidc-sub");

        let resolved = resolve_user(
            &pool,
            subject_identity(PROVIDER_COL_OIDC_SUB, &sub, &uniq("login"), &email),
        )
        .await
        .expect("first login after the column was added");

        assert_eq!(resolved, existing, "the pre-existing row is adopted");
        assert_eq!(
            subject_of(&pool, &existing, "oidc_sub").await,
            Some(sub.clone()),
            "the subject is written on the adopting login"
        );

        // A later login with a changed email now matches at step (1).
        let changed_email = format!("{}@resolve-user-test.example", uniq("moved"));
        let again = resolve_user(
            &pool,
            subject_identity(PROVIDER_COL_OIDC_SUB, &sub, &uniq("login"), &changed_email),
        )
        .await
        .expect("second login after the email changed");
        assert_eq!(again, existing);
    }

    // --- display name (ENH: AuthedUser.name) ------------------------------
    //
    // `display_name` is the provider's free-form profile name, stored purely
    // so identity surfaces can show it. It is never an identity key: the
    // subject column still decides which row a login resolves to.

    #[tokio::test]
    async fn display_name_is_persisted_on_insert() {
        let pool = users_pool().await;
        let sub = uniq("sub");
        let login = uniq("login");
        let email = format!("{}@resolve-user-test.example", uniq("named"));

        let mut identity = apple_identity(&sub, &login, &email);
        identity.display_name = Some("Ada Lovelace");
        let id = resolve_user(&pool, identity).await.expect("insert");

        assert_eq!(name_of(&pool, &id).await.as_deref(), Some("Ada Lovelace"));
    }

    #[tokio::test]
    async fn display_name_is_refreshed_on_a_returning_sign_in() {
        let pool = users_pool().await;
        let sub = uniq("sub");
        let login = uniq("login");
        let email = format!("{}@resolve-user-test.example", uniq("rename"));

        let mut first = apple_identity(&sub, &login, &email);
        first.display_name = Some("Old Name");
        let id = resolve_user(&pool, first).await.expect("initial insert");

        let mut second = apple_identity(&sub, &login, &email);
        second.display_name = Some("New Name");
        let again = resolve_user(&pool, second).await.expect("returning login");

        assert_eq!(again, id);
        assert_eq!(name_of(&pool, &id).await.as_deref(), Some("New Name"));
    }

    /// A provider that supplies no profile name (Apple usually, GitHub for a
    /// user who never set one) must not wipe a name a different provider
    /// already stored — hence `COALESCE` rather than a plain assignment.
    #[tokio::test]
    async fn a_stored_display_name_survives_a_provider_that_omits_it() {
        let pool = users_pool().await;
        let sub = uniq("sub");
        let login = uniq("login");
        let email = format!("{}@resolve-user-test.example", uniq("keep"));

        let mut first = apple_identity(&sub, &login, &email);
        first.display_name = Some("Grace Hopper");
        let id = resolve_user(&pool, first).await.expect("initial insert");

        // Same subject, no name this time.
        let second = apple_identity(&sub, &login, &email);
        let again = resolve_user(&pool, second).await.expect("returning login");

        assert_eq!(again, id);
        assert_eq!(name_of(&pool, &id).await.as_deref(), Some("Grace Hopper"));
    }

    #[tokio::test]
    async fn display_name_is_written_when_linking_an_email_keyed_row() {
        let pool = users_pool().await;
        let email = format!("{}@resolve-user-test.example", uniq("link"));
        let existing = insert_email_user(&pool, &uniq("legacy-login"), &email).await;

        let sub = uniq("sub");
        let login = uniq("login");
        let mut identity = apple_identity(&sub, &login, &email);
        identity.display_name = Some("Linked Name");
        let id = resolve_user(&pool, identity).await.expect("link by email");

        assert_eq!(id, existing);
        assert_eq!(
            name_of(&pool, &existing).await.as_deref(),
            Some("Linked Name")
        );
    }

    #[tokio::test]
    async fn linking_without_a_display_name_keeps_the_stored_one() {
        let pool = users_pool().await;
        let email = format!("{}@resolve-user-test.example", uniq("link-keep"));
        let existing = insert_email_user(&pool, &uniq("legacy-login"), &email).await;
        sqlx::query("UPDATE rtdb_auth.users SET name = $1 WHERE id = $2")
            .bind("Prior Name")
            .bind(&existing)
            .execute(&pool)
            .await
            .expect("seed a stored display name");

        let sub = uniq("sub");
        let id = resolve_user(&pool, apple_identity(&sub, &uniq("login"), &email))
            .await
            .expect("link by email without a name");

        assert_eq!(id, existing);
        assert_eq!(
            name_of(&pool, &existing).await.as_deref(),
            Some("Prior Name")
        );
    }
}
