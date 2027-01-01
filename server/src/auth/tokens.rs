//! Per-database machine tokens on `rtdb_auth.machine_tokens`: mint (with optional
//! scope/expiry and host capability), verify via sha256 hash, list, and revoke
//! — the `Principal::Machine` source that bypasses per-row rules but never the
//! db-level gate.

use sqlx::PgPool;
use sqlx::types::Json;

use par_rt_db_core::host_capability::HostCapability;
use par_rt_db_core::insert_values::InsertValues;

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
        pool, db, name, expires_at, read_only, tables, capability, false, None, None,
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
    insert_values: Option<&InsertValues>,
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
         (id, db_name, name, token_hash, revoked, created_at, expires_at, read_only, tables, capability, schema_read, owner, insert_values) \
         VALUES ($1, $2, $3, $4, false, $5, $6, $7, $8, $9, $10, $11, $12)",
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
    .bind(insert_values.map(Json))
    .execute(pool)
    .await?;

    Ok((id, token))
}

/// Longest accepted machine-token name, in characters.
const MAX_TOKEN_NAME_CHARS: usize = 128;

/// The one validator for token restrictions, shared by `POST /admin/mint-token`,
/// `PATCH /admin/token/{id}` and `POST /admin/enrollment-grants` (IMP-015):
/// `name` is 1..=128 characters with
/// no control characters (rejected, never truncated), `expires_at` must lie in
/// the future, and every `tables` entry must be declared in `db`'s pushed
/// schema. `None` skips the corresponding check, and an empty `tables` slice
/// means no restriction exactly like `None`. Every `insert_values` rule must name
/// a table that is also in `tables`, a declared field and at least one value.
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
    insert_values: Option<&InsertValues>,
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
    let tables = tables.unwrap_or_default();
    if tables.is_empty() && insert_values.is_none() {
        return Ok(());
    }
    let schema = crate::db::load_schema(pool, db).await?;
    let table_def = |table: &str| schema.as_ref().and_then(|s| s.tables.get(table));
    for table in tables {
        if table_def(table).is_none() {
            return Err(RtDbError::bad_request(format!(
                "unknown table {table:?}: not declared in the database schema"
            )));
        }
    }
    for (table, rule) in insert_values.into_iter().flatten() {
        // A rule keyed by a name that no longer exists would restrict nothing.
        // Migrate and schema restore move or remove a rule with its table. A
        // rule stranded anyway (by an older server, or a PATCH racing a rename
        // or another PATCH, since none of this is locked) fails closed at
        // authorization (`txn::authorize_txn_inserts`).
        if tables.is_empty() {
            return Err(RtDbError::bad_request(
                "insertValues needs an explicit tables list that names every ruled table: \
                 null or [] (no restriction) cannot carry rules",
            ));
        }
        if !tables.contains(table) {
            return Err(RtDbError::bad_request(format!(
                "insertValues table {table:?} must also be listed in tables"
            )));
        }
        // A computed or server-stamped field is overwritten after the check, so
        // the caller's value there proves nothing.
        if !table_def(table).is_some_and(|def| crate::txn::is_caller_written(def, &rule.field)) {
            return Err(RtDbError::bad_request(format!(
                "insertValues field {:?} is not a declared, caller-written field of table {table:?}",
                rule.field
            )));
        }
        if rule.values.is_empty() {
            return Err(RtDbError::bad_request(format!(
                "insertValues for table {table:?} must list at least one value"
            )));
        }
        // A rule matches strings only. Stored rules are not rechecked: an
        // unsatisfiable one refuses every insert.
        if let Some(ty) = table_def(table).and_then(|def| def.fields.get(&rule.field)) {
            if !crate::schema::admits_string(ty) {
                return Err(RtDbError::bad_request(format!(
                    "insertValues field {:?} of table {table:?} can never hold a string: \
                     its declared type is {}",
                    rule.field,
                    declared_type(ty)
                )));
            }
            if let Some(value) = rule.values.iter().find(|value| {
                !crate::schema::validate_value(ty, &serde_json::Value::String((*value).clone()))
            }) {
                return Err(RtDbError::bad_request(format!(
                    "insertValues value {value:?} can never be held by field {:?} of table \
                     {table:?}: its declared type is {}",
                    rule.field,
                    declared_type(ty)
                )));
            }
        }
    }
    Ok(())
}

/// `ty` as its schema JSON, for a refusal message.
fn declared_type(ty: &crate::schema::FieldType) -> String {
    serde_json::to_string(ty).unwrap_or_else(|error| {
        tracing::error!(%error, "serialize field type");
        "(unprintable)".to_string()
    })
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

/// The PATCH-able restrictions of a machine token.
#[derive(sqlx::FromRow)]
pub struct LiveScope {
    /// The table allowlist; `None` is the unrestricted form.
    pub tables: Option<Vec<String>>,
    /// The PA-008 owner scope.
    pub owner: Option<String>,
    /// The per-table insert rules.
    pub insert_values: Option<Json<InsertValues>>,
}

/// The token row's CURRENT restrictions, read fresh so a PATCH applies to
/// principals already resolved on open connections — the same per-op freshness
/// `authorize` gives revocation/expiry. `Ok(None)` = the row is gone (a racing
/// revoke; `authorize` handles the denial). A stored rule that does not decode
/// is an error, so the operation is refused.
pub async fn live_scope(pool: &PgPool, token_id: &str) -> Result<Option<LiveScope>, RtDbError> {
    Ok(sqlx::query_as(
        "SELECT tables, owner, insert_values FROM rtdb_auth.machine_tokens \
         WHERE id = $1 AND NOT revoked",
    )
    .bind(token_id)
    .fetch_optional(pool)
    .await?)
}

/// The table half of [`live_scope`] for a batch of tokens in one round trip: the
/// CURRENT allowlist of every non-revoked token in `token_ids`. A token that is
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
