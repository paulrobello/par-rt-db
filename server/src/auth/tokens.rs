//! Per-database machine tokens on `rtdb_auth.machine_tokens`: mint (with optional
//! scope/expiry and host capability), verify via sha256 hash, list, and revoke
//! — the `Principal::Machine` source that bypasses per-row rules but never the
//! db-level gate.

use sqlx::PgPool;

use par_rt_db_core::host_capability::HostCapability;

use crate::db::{new_id, now_ms, random_token, sha256_hex};
use crate::error::RtDbError;

/// Mints a new machine token for `db`, the full form carrying an optional
/// [`HostCapability`]. The plaintext is never stored — only its sha256 digest
/// is persisted — and is returned exactly once, here, at mint time. Callers
/// must not log the returned plaintext.
///
/// `expires_at` / `read_only` / `tables` are the ENH-005 capability columns;
/// `capability` is the host-machine-auth column — `None` stores NULL, which
/// resolves to exactly the pre-feature legacy semantics.
pub async fn mint_token_with_capability(
    pool: &PgPool,
    db: &str,
    name: &str,
    expires_at: Option<i64>,
    read_only: bool,
    tables: Option<&[String]>,
    capability: Option<&HostCapability>,
) -> Result<(String /* id */, String /* plaintext */), RtDbError> {
    mint_token_with_schema_read(
        pool, db, name, expires_at, read_only, tables, capability, false, None,
    )
    .await
}

/// Mints a token with an additive, database-scoped schema introspection grant.
/// This does not grant admin access or relax a host capability restriction.
#[allow(clippy::too_many_arguments)]
pub async fn mint_token_with_schema_read(
    pool: &PgPool,
    db: &str,
    name: &str,
    expires_at: Option<i64>,
    read_only: bool,
    tables: Option<&[String]>,
    capability: Option<&HostCapability>,
    schema_read: bool,
    owner: Option<&str>,
) -> Result<(String, String), RtDbError> {
    let id = new_id();
    let token = random_token();
    let hash = sha256_hex(&token);
    let capability_json = match capability {
        Some(c) => Some(
            serde_json::to_value(c)
                .map_err(|_| RtDbError::internal("failed to serialize host capability"))?,
        ),
        None => None,
    };

    sqlx::query(
        "INSERT INTO rtdb_auth.machine_tokens \
         (id, db_name, name, token_hash, revoked, created_at, expires_at, read_only, tables, capability, schema_read, owner) \
         VALUES ($1, $2, $3, $4, false, $5, $6, $7, $8, $9, $10, $11)",
    )
    .bind(&id)
    .bind(db)
    .bind(name)
    .bind(&hash)
    .bind(now_ms())
    .bind(expires_at)
    .bind(read_only)
    .bind(tables)
    .bind(capability_json)
    .bind(schema_read)
    .bind(owner)
    .execute(pool)
    .await?;

    Ok((id, token))
}

/// Longest accepted machine-token name, in characters.
const MAX_TOKEN_NAME_CHARS: usize = 128;

/// The one validator for token restrictions, shared by `POST /admin/mint-token`
/// and `PATCH /admin/token/{id}` (IMP-015): `name` is 1..=128 characters with
/// no control characters (rejected, never truncated), `expires_at` must lie in
/// the future, and every `tables` entry must be declared in `db`'s pushed
/// schema. `None` skips the corresponding check, and an empty `tables` slice
/// means no restriction exactly like `None`.
///
/// The schema check reads a snapshot outside the committer's serialization, so
/// a concurrent `renameTable` (or drop) can move a name between validation and
/// the token row's commit. This fails closed: the stale allowlist entry matches
/// no live table and `authorize` denies instead of over-granting. Accepted by
/// design — mint/PATCH stay pool-direct auth writes; re-PATCH after DDL
/// settles.
pub async fn validate_token_restrictions(
    pool: &PgPool,
    db: &str,
    name: Option<&str>,
    expires_at: Option<i64>,
    tables: Option<&[String]>,
    owner: Option<&str>,
) -> Result<(), RtDbError> {
    if let Some(name) = name {
        if name.trim().is_empty() {
            return Err(RtDbError::bad_request("token name must not be empty"));
        }
        if name.chars().count() > MAX_TOKEN_NAME_CHARS {
            return Err(RtDbError::bad_request(format!(
                "token name must be at most {MAX_TOKEN_NAME_CHARS} characters"
            )));
        }
        if name.chars().any(char::is_control) {
            return Err(RtDbError::bad_request(
                "token name must not contain control characters",
            ));
        }
    }
    if let Some(expires_at) = expires_at
        && expires_at <= now_ms()
    {
        return Err(RtDbError::bad_request("expiresAt must be in the future"));
    }
    if let Some(owner) = owner {
        if owner.trim().is_empty() {
            return Err(RtDbError::bad_request("token owner must not be empty"));
        }
        if owner.chars().count() > MAX_TOKEN_NAME_CHARS {
            return Err(RtDbError::bad_request(format!(
                "token owner must be at most {MAX_TOKEN_NAME_CHARS} characters"
            )));
        }
        if owner.chars().any(char::is_control) {
            return Err(RtDbError::bad_request(
                "token owner must not contain control characters",
            ));
        }
    }
    if let Some(tables) = tables
        && !tables.is_empty()
    {
        let schema = crate::db::load_schema(pool, db).await?;
        for table in tables {
            if !schema
                .as_ref()
                .is_some_and(|s| s.tables.contains_key(table))
            {
                return Err(RtDbError::bad_request(format!(
                    "unknown table {table:?}: not declared in the database schema"
                )));
            }
        }
    }
    Ok(())
}

/// The legacy mint, preserved byte-identically for existing callers: no
/// capability is attached, so the stored row and the resolved
/// `Principal::Machine` are exactly as before this feature.
pub async fn mint_token(
    pool: &PgPool,
    db: &str,
    name: &str,
    expires_at: Option<i64>,
    read_only: bool,
    tables: Option<&[String]>,
) -> Result<(String /* id */, String /* plaintext */), RtDbError> {
    mint_token_with_capability(pool, db, name, expires_at, read_only, tables, None).await
}

/// The token PATCH's liveness half (admin in-place scope updates): the
/// token row's CURRENT `tables` allowlist, read fresh so a PATCH applies to
/// principals already resolved on open connections — the same per-op
/// freshness `authorize` gives revocation/expiry. `Ok(None)` = the row is
/// gone (a racing revoke; `authorize` handles the denial), `Ok(Some(list))`
/// carries the row's value where an inner `None` is the unrestricted form.
pub async fn live_tables(
    pool: &PgPool,
    token_id: &str,
) -> Result<Option<Option<Vec<String>>>, RtDbError> {
    let row: Option<(Option<Vec<String>>,)> =
        sqlx::query_as("SELECT tables FROM rtdb_auth.machine_tokens WHERE id = $1 AND NOT revoked")
            .bind(token_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(tables,)| tables))
}

/// [`live_tables`] twin for the PA-008 owner scope: the token row's CURRENT
/// owner restriction, read fresh so a PATCH applies to principals already
/// resolved on open connections — the same per-op freshness `live_tables`
/// gives the allowlist. `Ok(None)` = the row is gone (a racing revoke;
/// `authorize` handles the denial), `Ok(Some(None))` = not owner-scoped,
/// `Ok(Some(Some(owner)))` = the live scope.
pub async fn live_owner(
    pool: &PgPool,
    token_id: &str,
) -> Result<Option<Option<String>>, RtDbError> {
    let row: Option<(Option<String>,)> =
        sqlx::query_as("SELECT owner FROM rtdb_auth.machine_tokens WHERE id = $1 AND NOT revoked")
            .bind(token_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(owner,)| owner))
}

/// [`live_tables`] for a batch of tokens in one round trip: the CURRENT
/// allowlist of every non-revoked token in `token_ids`. A token that is
/// revoked or gone is absent from the map.
pub async fn live_tables_many(
    pool: &PgPool,
    token_ids: &[String],
) -> Result<std::collections::HashMap<String, Option<Vec<String>>>, RtDbError> {
    let rows: Vec<(String, Option<Vec<String>>)> = sqlx::query_as(
        "SELECT id, tables FROM rtdb_auth.machine_tokens WHERE id = ANY($1) AND NOT revoked",
    )
    .bind(token_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// RT-420: the live owner scope of each token id, for the fan-out liveness
/// recheck (`subs::liveness::token_scope`). Mirrors [`live_tables_many`]: a
/// token absent from the map is revoked/deleted (the allowlist recheck handles
/// that denial); a present entry's `None` is a legacy/unscoped token, `Some` is
/// the current owner scope. Read fresh so a `PATCH /admin/token` owner change
/// ends the token's live subscriptions on the very next fan-out, on every
/// replica (the documented cross-replica revocation path).
pub async fn live_owner_many(
    pool: &PgPool,
    token_ids: &[String],
) -> Result<std::collections::HashMap<String, Option<String>>, RtDbError> {
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT id, owner FROM rtdb_auth.machine_tokens WHERE id = ANY($1) AND NOT revoked",
    )
    .bind(token_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// Revokes a machine token by id. `NotFound` if `token_id` doesn't exist.
pub async fn revoke_token(pool: &PgPool, token_id: &str) -> Result<(), RtDbError> {
    let result = sqlx::query("UPDATE rtdb_auth.machine_tokens SET revoked = true WHERE id = $1")
        .bind(token_id)
        .execute(pool)
        .await?;

    if result.rows_affected() == 0 {
        return Err(RtDbError::not_found(format!(
            "token '{token_id}' not found"
        )));
    }
    Ok(())
}
