//! Schema change history — captures a full `SchemaDef` snapshot on every
//! schema-CHANGING push, migrate, and restore, in a per-db `schema_history`
//! table co-located with `meta`. A push whose tables map already matches the
//! committed schema skips the capture (no DDL ran — see
//! `ddl::push_schema_gated`), so a re-push storm cannot spam the table.
//! Always on (no config flag): low-volume, and its value is being
//! present when a revert is needed. Best-effort like the audit tap — a capture
//! failure is warned, never propagated (the schema change already committed).

use sqlx::{AssertSqlSafe, PgPool};

use crate::db::now_ms;
use crate::ddl::{ensure_module_table, pg_schema};
use crate::error::RtDbError;
use crate::schema::SchemaDef;

/// Newest N snapshots kept per database. Cheap insurance against a schema
/// pushed in a loop; well above any realistic revert depth.
const MAX_VERSIONS: i64 = 100;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorySummary {
    pub version: i64,
    pub captured_at: i64,
    pub source: String,
    pub principal: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryEntry {
    pub version: i64,
    pub captured_at: i64,
    pub source: String,
    pub principal: Option<String>,
    pub schema: serde_json::Value,
}

/// Request-path cold guard: single-flight once per database and pool after success.
/// Startup paths keep using the uncached ensure for table self-healing.
pub async fn ensure_table_cached(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    crate::ddl::ensure_side_table(crate::ddl::SideTableGuard::SchemaHistory, pool, db).await
}

/// Idempotent. Self-heals databases created before this feature shipped.
/// Mirrors the per-db side tables created in `db::create_database`.
pub async fn ensure_table(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    let schema_name = pg_schema(db);
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE TABLE IF NOT EXISTS \"{schema_name}\".schema_history (\
            version     BIGSERIAL PRIMARY KEY,\
            captured_at BIGINT NOT NULL,\
            source      TEXT NOT NULL,\
            principal   TEXT,\
            schema      JSONB NOT NULL\
        )"
        ),
    )
    .await?;
    Ok(())
}

/// Insert a snapshot, then prune to the retention cap. Best-effort (callers
/// warn on `Err`). `source` is "push" | "migrate" | "restore".
pub async fn capture(
    pool: &PgPool,
    db: &str,
    source: &str,
    principal: Option<&str>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    ensure_table_cached(pool, db).await?;
    let mut conn = pool.acquire().await.map_err(|e| {
        tracing::error!(error = %e, db, "failed to acquire connection for schema_history");
        RtDbError::internal("failed to acquire connection")
    })?;
    capture_on(&mut conn, db, source, principal, schema).await
}

/// Capture inside a caller-owned transaction (restore's undo row rides the
/// restore's own transaction, so a rejected restore rolls the row back). The
/// caller guarantees the history table exists — the restore arm read a
/// version row out of it already.
pub async fn capture_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    source: &str,
    principal: Option<&str>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    capture_on(tx, db, source, principal, schema).await
}

async fn capture_on(
    conn: &mut sqlx::PgConnection,
    db: &str,
    source: &str,
    principal: Option<&str>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    let schema_name = pg_schema(db);
    let value = serde_json::to_value(schema).map_err(|e| {
        tracing::error!(error = %e, db, "failed to serialize schema for schema_history");
        RtDbError::internal("failed to serialize schema")
    })?;
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema_name}\".schema_history (captured_at, source, principal, schema) \
         VALUES ($1, $2, $3, $4)"
    )))
    .bind(now_ms())
    .bind(source)
    .bind(principal)
    .bind(value)
    .execute(&mut *conn)
    .await?;
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema_name}\".schema_history WHERE version NOT IN \
         (SELECT version FROM \"{schema_name}\".schema_history ORDER BY version DESC LIMIT $1)"
    )))
    .bind(MAX_VERSIONS)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn list(
    pool: &PgPool,
    db: &str,
    limit: i64,
    offset: i64,
) -> Result<Vec<HistorySummary>, RtDbError> {
    ensure_table_cached(pool, db).await?;
    let schema_name = pg_schema(db);
    let rows: Vec<(i64, i64, String, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT version, captured_at, source, principal \
         FROM \"{schema_name}\".schema_history ORDER BY version DESC LIMIT $1 OFFSET $2"
    )))
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(version, captured_at, source, principal)| HistorySummary {
            version,
            captured_at,
            source,
            principal,
        })
        .collect())
}

pub async fn get(pool: &PgPool, db: &str, version: i64) -> Result<Option<HistoryEntry>, RtDbError> {
    ensure_table_cached(pool, db).await?;
    let schema_name = pg_schema(db);
    let row: Option<(i64, i64, String, Option<String>, serde_json::Value)> =
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT version, captured_at, source, principal, schema \
             FROM \"{schema_name}\".schema_history WHERE version = $1"
        )))
        .bind(version)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(
        |(version, captured_at, source, principal, schema)| HistoryEntry {
            version,
            captured_at,
            source,
            principal,
            schema,
        },
    ))
}
