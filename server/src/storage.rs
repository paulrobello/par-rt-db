//! Per-database blob storage (file storage, FEATURE_MATRIX #16). Bytes live in
//! Postgres `bytea` (TOAST-managed) in a per-db `storage` table; a global
//! `rtdb.storage_index(id -> db_name)` resolves the unauthenticated public serve
//! URL to the owning database. See
//! docs/superpowers/specs/2026-07-23-file-storage-design.md. On-the-fly image
//! transforms on the serve routes (`?w=&h=&fit=&q=&format=`) live in
//! `image_transform.rs`.
//!
//! ENH-021: blobs written via the streaming upload path are stored as a row of
//! 1 MiB `bytea` chunks in a per-db `storage_chunks` table, keyed by
//! `(blob_id, seq)`, with the `storage` row's `bytes` column left NULL (it is
//! now nullable). Legacy blobs — written before this change, or via the
//! small-buffer admin path — keep their inline `bytes` and have no chunk rows.
//! The read path probes `storage_chunks` first and falls back to the inline
//! `bytes` column when no chunk rows exist, so both layouts are readable
//! without an eager migration (the ARC-102 anti-pattern).

use std::time::Duration;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, PgConnection, PgPool, Postgres, Transaction};

use crate::db::{new_random_id, now_ms, validate_db_name};
use crate::ddl::{ensure_module_table, pg_schema};
use crate::error::RtDbError;

/// Chunk size for the streaming upload path (ENH-021). 1 MiB: small enough to
/// bound per-upload memory, large enough that a 1 GiB upload is ~1k chunk rows
/// rather than ~1M.
pub const STORAGE_CHUNK_BYTES: usize = 1024 * 1024;

/// Request-path cold guard: single-flight once per database and pool after success.
/// Startup paths keep using the uncached ensure for table self-healing.
pub async fn ensure_table_cached(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    crate::ddl::ensure_side_table(crate::ddl::SideTableGuard::Storage, pool, db).await
}

/// `CREATE TABLE IF NOT EXISTS` for the per-db `storage` + `storage_chunks`
/// tables, for databases that predate this feature (and for fresh dbs so the
/// committer path that calls `ensure_table` is idempotent with
/// `create_database`). Mirrors `mutation_log::ensure_table`; called once at
/// committer startup and by the first upload/list cold guard, so it also
/// retrofits the content-addressed dedup index (`ENH-008`) onto tables created
/// before the index existed, the nullable `owner_id` column (SEC-118), and the
/// `storage_chunks` table (ENH-021) onto tables created before chunked storage
/// shipped. The legacy `bytes` column is made nullable in place so a chunked
/// blob (which keeps its bytes in `storage_chunks`) can store NULL there —
/// idempotent via `ALTER COLUMN ... DROP NOT NULL`.
pub async fn ensure_table(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    let schema = pg_schema(db);
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE TABLE IF NOT EXISTS \"{schema}\".storage (
            id           text PRIMARY KEY,
            sha256       text NOT NULL,
            size         bigint NOT NULL,
            content_type text,
            bytes        bytea NOT NULL,
            created_at   bigint NOT NULL,
            owner_id     text
        )"
        ),
    )
    .await?;
    // SEC-118: retrofit `owner_id` onto tables created before the column
    // existed. Idempotent — Postgres >= 9.6 supports ADD COLUMN IF NOT EXISTS.
    ensure_module_table(
        pool,
        db,
        format!("ALTER TABLE \"{schema}\".storage ADD COLUMN IF NOT EXISTS owner_id text"),
    )
    .await?;
    // ENH-021: chunked uploads keep their bytes in `storage_chunks` and leave
    // the inline column NULL, so the NOT NULL constraint on legacy schemas must
    // be dropped. Idempotent — re-running on an already-nullable column is a
    // no-op. A legacy row written via the buffer-accepting path still carries
    // inline bytes; the read path falls back to it when no chunk rows exist.
    ensure_module_table(
        pool,
        db,
        format!("ALTER TABLE \"{schema}\".storage ALTER COLUMN bytes DROP NOT NULL"),
    )
    .await?;
    // ENH-021: per-db chunk table. Additive — never alters the legacy `storage`
    // row shape. The composite PRIMARY KEY (blob_id, seq) gives the ordered
    // scan the read path streams over; there is no secondary index because
    // every chunk read is a point lookup on that PK.
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE TABLE IF NOT EXISTS \"{schema}\".storage_chunks (
            blob_id text NOT NULL,
            seq     int  NOT NULL,
            bytes   bytea NOT NULL,
            PRIMARY KEY (blob_id, seq)
        )"
        ),
    )
    .await?;
    // RT-614: chunks of an unfinished upload carry `staged_at`; finalize
    // clears it. Rows from earlier releases stay NULL and are never swept.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".storage_chunks ADD COLUMN IF NOT EXISTS staged_at bigint"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE INDEX IF NOT EXISTS storage_chunks_staged_idx
         ON \"{schema}\".storage_chunks (staged_at) WHERE staged_at IS NOT NULL"
        ),
    )
    .await?;
    // RT-007: dedup is scoped per OWNER (sha256, coalesce(owner_id::text, '')).
    // The index serves that lookup and is deliberately NOT unique (RT-616): an
    // account merge can leave two blobs with one (hash, owner) pair, and both
    // ids stay readable. Uploads dedup under the exclusive quiesce lock
    // instead. The unique indexes of earlier releases are dropped here.
    for legacy in ["storage_sha256_idx", "storage_sha_owner_idx"] {
        ensure_module_table(
            pool,
            db,
            format!("DROP INDEX IF EXISTS \"{schema}\".\"{schema}_{legacy}\""),
        )
        .await?;
    }
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE INDEX IF NOT EXISTS storage_sha_owner_lookup_idx
         ON \"{schema}\".storage (sha256, coalesce(owner_id::text, ''))"
        ),
    )
    .await?;
    // Chunks a crashed process left behind. Best-effort: never fails startup.
    if let Err(error) = sweep_staged(pool, db).await {
        tracing::warn!(db = %db, error = %error, "storage: staged chunk sweep failed");
    }
    Ok(())
}

/// The blob a same-owner upload of these bytes resolves to, with the content
/// type it stores. Oldest first, so the answer is stable when a merge left two.
async fn find_duplicate(
    conn: &mut PgConnection,
    schema: &str,
    sha256: &str,
    owner_id: Option<&str>,
) -> Result<Option<(String, Option<String>)>, RtDbError> {
    Ok(sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, content_type FROM \"{schema}\".storage WHERE sha256 = $1 \
         AND coalesce(owner_id::text, '') = coalesce($2::text, '') \
         ORDER BY created_at, id LIMIT 1"
    )))
    .bind(sha256)
    .bind(owner_id)
    .fetch_optional(conn)
    .await?)
}

/// Lowercase-hex sha256 over raw bytes (for content hashing on upload).
pub fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Wire metadata for a stored file. `contentType` is omitted on the wire when
/// `None` (the upload supplied no Content-Type header). `ownerId` is omitted
/// when the blob has no per-row owner (machine token / admin / pre-SEC-118
/// rows); the metadata route never exposes it to a caller who could not pass
/// the owner check anyway (the route 403s first), but it is also not part of
/// the public shape, so it stays server-side by default.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileMeta {
    pub id: String,
    pub sha256: String,
    pub size: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    pub creation_time: i64,
    /// Per-row owner (SEC-118). The `user_id` for OAuth uploads,
    /// `machine:{token_id}` for machine uploads; `None` for admin uploads and
    /// rows predating the column. Never serialized to the wire — the HTTP
    /// metadata route redacts it before responding.
    #[serde(skip)]
    pub owner_id: Option<String>,
}

/// Inserts a blob + metadata and records the global index row, returning the
/// id. Content-addressed dedup (`ENH-008`, RT-007 scope): if bytes with this
/// `sha256` from the SAME `owner_id` are already stored in the database, the
/// existing id is returned and no second copy is written — so re-uploading
/// identical bytes yields the same public URL. Identical bytes from a
/// DIFFERENT principal store a fresh row (their own id, their own content
/// type, deletable by them alone). Dedup does not depend on any index.
///
/// This is the legacy inline path: the full `bytes` are stored in the
/// `storage.bytes` column (NOT NULL on legacy schemas, but a chunked upload
/// via `put_stream` leaves it NULL). It is retained for the admin upload path
/// (small bodies, no need for streaming) and for tests that build rows
/// directly. New HTTP uploads route through `put_stream`.
///
/// SEC-118: `owner_id` carries the uploading principal's identity — the
/// `user_id` for `Principal::User`, `machine:{token_id}` for machine tokens
/// (HTTP uploads stamp it; admin/test `put` callers may pass `None`). DELETE
/// is principal-scoped against it; reads stay db-open for machine-owned rows.
/// Enforcement is at the authed serve / delete / metadata routes, not here —
/// a NULL owner is "anyone authorized for the db may touch it", matching how
/// `ownerField` treats system-initiated document writes.
pub async fn put(
    pool: &PgPool,
    db: &str,
    sha256: &str,
    size: i64,
    content_type: Option<&str>,
    owner_id: Option<&str>,
    bytes: &[u8],
) -> Result<String, RtDbError> {
    put_with_epoch(pool, db, sha256, size, content_type, owner_id, bytes, None).await
}

// QA-005: sha256/size/content_type/owner_id/bytes is the storage row payload
// (one bind per INSERT column) plus the admission-epoch override — not
// context threading.
#[allow(clippy::too_many_arguments)]
pub async fn put_with_epoch(
    pool: &PgPool,
    db: &str,
    sha256: &str,
    size: i64,
    content_type: Option<&str>,
    owner_id: Option<&str>,
    bytes: &[u8],
    admission_epoch: Option<i64>,
) -> Result<String, RtDbError> {
    validate_db_name(db)?;
    let admission_epoch = match admission_epoch {
        Some(epoch) => epoch,
        None => crate::db::admission_epoch(pool).await?,
    };
    let (quiesced_at_admission, admission_generation) =
        crate::db::quiesce_admission(pool, db).await?;
    if quiesced_at_admission {
        return Err(RtDbError::read_only());
    }
    let schema = pg_schema(db);
    let id = new_random_id();
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, admission_generation, false).await?;
    crate::db::ensure_admission_epoch(&mut tx, db, admission_epoch).await?;
    // Reuse a same-owner blob (dedup hit). RT-007: the scope includes the
    // uploader, so another principal's identical bytes never hand back their
    // row. The exclusive lock keeps two uploads from both missing.
    let id = match find_duplicate(&mut tx, &schema, sha256, owner_id).await? {
        Some((existing, _)) => existing,
        None => {
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO \"{schema}\".storage (id, sha256, size, content_type, bytes, created_at, owner_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)"
            )))
            .bind(&id)
            .bind(sha256)
            .bind(size)
            .bind(content_type)
            .bind(bytes)
            .bind(now_ms())
            .bind(owner_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query("INSERT INTO rtdb.storage_index (id, db_name) VALUES ($1, $2)")
                .bind(&id)
                .bind(db)
                .execute(&mut *tx)
                .await?;
            id
        }
    };
    tx.commit().await?;
    Ok(id)
}

/// How long an upload may go without receiving a body byte before it is
/// abandoned.
pub(crate) const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Age of its newest chunk past which an unfinished upload is presumed
/// abandoned. Its chunks count against the storage cap until then.
const STAGED_CHUNK_MAX_AGE_MS: i64 = 15 * 60 * 1000;

/// How long a live upload goes without staging before it refreshes its newest
/// chunk. Must stay below [`STAGED_CHUNK_MAX_AGE_MS`] by more than
/// [`UPLOAD_IDLE_TIMEOUT`].
const STAGED_CHUNK_REFRESH_MS: i64 = 5 * 60 * 1000;

/// The next body frame, or an error when none arrives within `idle`.
async fn next_within<S>(stream: &mut S, idle: Duration) -> Result<Option<S::Item>, RtDbError>
where
    S: futures::Stream + Unpin,
{
    use futures::StreamExt;
    tokio::time::timeout(idle, stream.next())
        .await
        .map_err(|_| RtDbError::bad_request("upload stalled: no data received"))
}

/// Removes the staged chunks of one abandoned upload. Under the exclusive
/// quiesce lock and only while no blob row claims the id, so it cannot undo a
/// commit whose reply was lost.
async fn discard_staged(pool: &PgPool, db: &str, blob_id: &str) -> Result<(), RtDbError> {
    let schema = pg_schema(db);
    let (_, generation) = crate::db::quiesce_admission(pool, db).await?;
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".storage_chunks c WHERE c.blob_id = $1 \
         AND NOT EXISTS (SELECT 1 FROM \"{schema}\".storage s WHERE s.id = c.blob_id)"
    )))
    .bind(blob_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Removes the staged chunks of uploads whose newest chunk is older than
/// [`STAGED_CHUNK_MAX_AGE_MS`]: what a crash, or a cleanup refused by quiesce,
/// left behind. A quiesced database is left
/// alone.
async fn sweep_staged(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    let schema = pg_schema(db);
    let cutoff = now_ms() - STAGED_CHUNK_MAX_AGE_MS;
    let abandoned = format!(
        "SELECT blob_id FROM \"{schema}\".storage_chunks WHERE staged_at IS NOT NULL \
         GROUP BY blob_id HAVING max(staged_at) < $1"
    );
    let stale: bool = sqlx::query_scalar(AssertSqlSafe(format!("SELECT EXISTS ({abandoned})")))
        .bind(cutoff)
        .fetch_one(pool)
        .await?;
    let (quiesced, generation) = crate::db::quiesce_admission(pool, db).await?;
    if !stale || quiesced {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".storage_chunks c WHERE c.staged_at IS NOT NULL \
         AND c.blob_id IN ({abandoned}) AND NOT EXISTS (SELECT 1 FROM \"{schema}\".storage s WHERE s.id = c.blob_id)"
    )))
    .bind(cutoff)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// The staged chunks of one upload in progress. Dropping it undiscarded (the
/// client disconnected and the handler was cancelled) cleans up in the
/// background.
struct StagedUpload {
    pool: PgPool,
    db: String,
    id: String,
    /// Admission the upload runs under.
    generation: i64,
    epoch: i64,
    /// Chunks committed so far.
    seq: i32,
    /// Whether uncommitted-to-a-blob chunks may exist.
    pending: bool,
    /// When a chunk was last staged or refreshed.
    touched_ms: i64,
}

impl StagedUpload {
    /// A transaction fenced against quiesce and the admission epoch.
    async fn fenced_tx(&self, shared: bool) -> Result<Transaction<'static, Postgres>, RtDbError> {
        let mut tx = self.pool.begin().await?;
        crate::txn::lock_quiesce_fenced(&mut tx, &self.db, self.generation, shared).await?;
        crate::db::ensure_admission_epoch(&mut tx, &self.db, self.epoch).await?;
        Ok(tx)
    }

    /// Commits one full chunk under the provisional id. `cap` (0 = none)
    /// bounds the bytes all unfinished uploads of the database may stage.
    async fn stage(&mut self, bytes: &[u8], cap: u64) -> Result<(), RtDbError> {
        let schema = pg_schema(&self.db);
        if self.seq == 0
            && let Err(error) = sweep_staged(&self.pool, &self.db).await
        {
            tracing::warn!(db = %self.db, error = %error, "storage: staged chunk sweep failed");
        }
        let mut tx = self.fenced_tx(true).await?;
        if cap > 0 {
            let staged: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT count(*) FROM \"{schema}\".storage_chunks WHERE staged_at IS NOT NULL"
            )))
            .fetch_one(&mut *tx)
            .await?;
            if (staged as u64 + 1) * STORAGE_CHUNK_BYTES as u64 > cap {
                return Err(RtDbError::quota_exceeded(format!(
                    "unfinished uploads for db '{}' would exceed the storage quota of {cap} bytes",
                    self.db
                )));
            }
        }
        self.pending = true;
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO \"{schema}\".storage_chunks (blob_id, seq, bytes, staged_at)
             VALUES ($1, $2, $3, $4)"
        )))
        .bind(&self.id)
        .bind(self.seq)
        .bind(bytes)
        .bind(now_ms())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.seq += 1;
        self.touched_ms = now_ms();
        Ok(())
    }

    /// Keeps the sweep off an upload that is slow to fill its next chunk.
    async fn keep_alive(&mut self) -> Result<(), RtDbError> {
        if self.seq == 0 || now_ms() - self.touched_ms < STAGED_CHUNK_REFRESH_MS {
            return Ok(());
        }
        let schema = pg_schema(&self.db);
        let mut tx = self.fenced_tx(true).await?;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{schema}\".storage_chunks SET staged_at = $1 WHERE blob_id = $2 AND seq = $3"
        )))
        .bind(now_ms())
        .bind(&self.id)
        .bind(self.seq - 1)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.touched_ms = now_ms();
        Ok(())
    }

    async fn discard(&mut self) {
        if !self.pending {
            return;
        }
        // `pending` clears only on success, so a cancellation during this await
        // (or a failure) still reaches the cleanup in `Drop`.
        match discard_staged(&self.pool, &self.db, &self.id).await {
            Ok(()) => self.pending = false,
            Err(error) => {
                tracing::warn!(db = %self.db, error = %error, "storage: staged chunks left for the sweep");
            }
        }
    }
}

impl Drop for StagedUpload {
    fn drop(&mut self) {
        if !self.pending {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (pool, db, id) = (self.pool.clone(), self.db.clone(), self.id.clone());
        runtime.spawn(async move {
            if let Err(error) = discard_staged(&pool, &db, &id).await {
                tracing::warn!(db = %db, error = %error, "storage: staged chunks left for the sweep");
            }
        });
    }
}

/// Streaming upload (ENH-021). Consumes `chunk_stream`, the request body's
/// byte segments, hashing as they arrive. Each full 1 MiB is committed as a
/// staged `storage_chunks` row in its own short transaction, so no connection
/// or lock is held while waiting for the client (RT-614); staged rows are
/// unreachable until a blob row names them. Finalize, under the exclusive
/// quiesce lock, rechecks quiesce, the admission epoch and the quota, then
/// writes the last chunk and the blob row. A same-owner content hit returns the
/// existing id instead. Any other outcome removes the staged rows.
///
/// `limit` is the upload size ceiling (already clamped to
/// `HARD_MAX_FILE_SIZE.min(hot.max_file_size)` by the caller), checked as
/// bytes arrive. `quota_check` is an early reject on the running total against
/// the caller's baseline; `cap` (0 = none) is the storage quota finalize
/// enforces against what is committed by then.
///
/// SEC-118: `owner_id` stamps the uploading principal's identity.
#[allow(clippy::too_many_arguments)]
pub async fn put_stream<F, Fut, S, E>(
    pool: &PgPool,
    db: &str,
    content_type: Option<&str>,
    owner_id: Option<&str>,
    limit: u64,
    cap: u64,
    quota_check: F,
    chunk_stream: S,
) -> Result<StreamPutResult, RtDbError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
    S: futures::Stream<Item = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    put_stream_with_epoch(
        pool,
        db,
        content_type,
        owner_id,
        limit,
        cap,
        quota_check,
        chunk_stream,
        None,
    )
    .await
}

// QA-005: the upload payload (content_type/owner_id/limit/cap/quota_check/
// chunk_stream — the last two generic) plus the epoch override — a payload
// with its own identity, not context threading.
#[allow(clippy::too_many_arguments)]
pub async fn put_stream_with_epoch<F, Fut, S, E>(
    pool: &PgPool,
    db: &str,
    content_type: Option<&str>,
    owner_id: Option<&str>,
    limit: u64,
    cap: u64,
    quota_check: F,
    chunk_stream: S,
    admission_epoch: Option<i64>,
) -> Result<StreamPutResult, RtDbError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
    S: futures::Stream<Item = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    validate_db_name(db)?;
    let epoch = match admission_epoch {
        Some(epoch) => epoch,
        None => crate::db::admission_epoch(pool).await?,
    };
    let (quiesced_at_admission, generation) = crate::db::quiesce_admission(pool, db).await?;
    if quiesced_at_admission {
        return Err(RtDbError::read_only());
    }
    let mut staged = StagedUpload {
        pool: pool.clone(),
        db: db.to_string(),
        id: new_random_id(),
        generation,
        epoch,
        seq: 0,
        pending: false,
        touched_ms: now_ms(),
    };
    let result = receive_and_finalize(
        &mut staged,
        content_type,
        owner_id,
        limit,
        cap,
        quota_check,
        chunk_stream,
    )
    .await;
    // Awaited, so a rejected upload has left nothing by the time it answers.
    staged.discard().await;
    result
}

#[allow(clippy::too_many_arguments)]
async fn receive_and_finalize<F, Fut, S, E>(
    staged: &mut StagedUpload,
    content_type: Option<&str>,
    owner_id: Option<&str>,
    limit: u64,
    cap: u64,
    mut quota_check: F,
    chunk_stream: S,
) -> Result<StreamPutResult, RtDbError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
    S: futures::Stream<Item = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    let schema = pg_schema(&staged.db);
    let mut hasher = Sha256::new();
    let mut buf: Vec<u8> = Vec::with_capacity(STORAGE_CHUNK_BYTES);
    let mut total: u64 = 0;
    let mut quota_denied: Option<(RtDbError, i64)> = None;
    let mut stream = Box::pin(chunk_stream);
    while let Some(chunk_res) = next_within(&mut stream, UPLOAD_IDLE_TIMEOUT).await? {
        let chunk = chunk_res.map_err(|e| {
            // A body read failure (client disconnect, network error).
            tracing::warn!(error = %e, "storage: upload body stream error");
            RtDbError::bad_request("upload body read failed")
        })?;
        staged.keep_alive().await?;
        // Incremental size + quota enforcement: reject the moment the running
        // total crosses the line, rather than buffering the whole body first.
        total = total
            .checked_add(chunk.len() as u64)
            .ok_or_else(|| RtDbError::bad_request("upload size overflow"))?;
        if total > limit {
            return Err(RtDbError::payload_too_large(format!(
                "upload exceeds max file size of {limit} bytes"
            )));
        }
        // RT-057: a quota denial is held until the hash is known, because a
        // same-owner dedup hit stores nothing and is never charged. Once
        // denied, the rest of the body is only hashed (bounded by `limit`),
        // never buffered or written.
        match &quota_denied {
            Some((denied, largest)) if total as i64 > *largest => return Err(denied.clone()),
            Some(_) => {}
            None => {
                if let Err(e) = quota_check(total).await {
                    if e.code != crate::error::ErrorCode::QuotaExceeded {
                        return Err(e);
                    }
                    // Only a same-owner row at least as large as the whole
                    // body can still turn out to be a dedup hit; without one,
                    // abort as before.
                    let largest: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "SELECT max(size) FROM \"{schema}\".storage \
                         WHERE coalesce(owner_id::text, '') = coalesce($1::text, '')"
                    )))
                    .bind(owner_id)
                    .fetch_one(&staged.pool)
                    .await?;
                    match largest {
                        Some(largest) if total as i64 <= largest => {
                            quota_denied = Some((e, largest));
                            buf.clear();
                        }
                        _ => return Err(e),
                    }
                }
            }
        }
        hasher.update(&chunk);
        if quota_denied.is_some() {
            continue;
        }
        buf.extend_from_slice(&chunk);
        // The last chunk stays in memory for finalize, so a small upload
        // stages nothing.
        while buf.len() > STORAGE_CHUNK_BYTES {
            let split: Vec<u8> = buf.drain(..STORAGE_CHUNK_BYTES).collect();
            staged.stage(&split, cap).await?;
        }
    }
    let sha256 = hex::encode(hasher.finalize());
    let size = total as i64;

    let mut tx = staged.fenced_tx(false).await?;
    if let Some((id, content_type)) = find_duplicate(&mut tx, &schema, &sha256, owner_id).await? {
        // Dedup hit (RT-007 per-owner scope), never charged. RT-055: report
        // the content type the stored row keeps and serves.
        return Ok(StreamPutResult {
            id,
            sha256,
            size,
            content_type,
            deduped: true,
        });
    }
    if let Some((denied, _)) = quota_denied {
        return Err(denied);
    }
    if cap > 0 {
        let used = crate::quota::UsageCache::measure_in(&mut tx, &staged.db).await?;
        if used + total > cap {
            return Err(RtDbError::quota_exceeded(format!(
                "upload would exceed storage quota for db '{}' ({used} used, \
                 +{total} in flight, limit {cap})",
                staged.db
            )));
        }
    }
    // A sweep may have taken the chunks of an upload slower than its cutoff;
    // committing then would publish a blob with a hole.
    let kept = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".storage_chunks SET staged_at = NULL WHERE blob_id = $1"
    )))
    .bind(&staged.id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if kept != staged.seq as u64 {
        return Err(RtDbError::conflict("upload took too long; retry"));
    }
    // An empty upload has zero chunk rows; the metadata row carries the size.
    if !buf.is_empty() {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO \"{schema}\".storage_chunks (blob_id, seq, bytes)
             VALUES ($1, $2, $3)"
        )))
        .bind(&staged.id)
        .bind(staged.seq)
        .bind(&buf)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".storage (id, sha256, size, content_type, bytes, created_at, owner_id)
         VALUES ($1, $2, $3, $4, NULL, $5, $6)"
    )))
    .bind(&staged.id)
    .bind(&sha256)
    .bind(size)
    .bind(content_type)
    .bind(now_ms())
    .bind(owner_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("INSERT INTO rtdb.storage_index (id, db_name) VALUES ($1, $2)")
        .bind(&staged.id)
        .bind(&staged.db)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    staged.pending = false;
    Ok(StreamPutResult {
        id: staged.id.clone(),
        sha256,
        size,
        content_type: content_type.map(str::to_string),
        deduped: false,
    })
}

/// Result of a streaming upload: the resolved id (existing on a dedup hit, new
/// otherwise), the computed sha256, the byte count, the content type the row
/// stores, and whether dedup fired.
#[derive(Debug, Clone)]
pub struct StreamPutResult {
    pub id: String,
    pub sha256: String,
    pub size: i64,
    pub content_type: Option<String>,
    pub deduped: bool,
}

/// Reads a blob and its content type for serving. `None` if the id is absent.
/// Returns `Bytes` so the serve path and transform cache can hand the buffer to
/// the HTTP body without cloning the (potentially large) payload.
///
/// ENH-021: chunked blobs (metadata row's `bytes` IS NULL) are reassembled by
/// concatenating `storage_chunks` rows ordered by `seq`; legacy inline blobs
/// read the `bytes` column directly. A non-chunked caller (image transform,
/// legacy test helper) wants one contiguous buffer, so this function pays the
/// materialization cost deliberately. For streaming HTTP serve, prefer
/// `get_chunk_stream` / `get_range`.
pub async fn get(
    pool: &PgPool,
    db: &str,
    id: &str,
) -> Result<Option<(Bytes, Option<String>)>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    // Read metadata + inline bytes in one round-trip. `bytes` is nullable now
    // (chunked uploads leave it NULL); a NULL inline bytea means "look in
    // storage_chunks".
    let row: Option<(Option<Vec<u8>>, Option<String>, i64)> = sqlx::query_as(AssertSqlSafe(
        format!("SELECT bytes, content_type, size FROM \"{schema}\".storage WHERE id = $1"),
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    let Some((inline, content_type, size)) = row else {
        return Ok(None);
    };
    match inline {
        // Legacy inline blob — bytes already in hand.
        Some(bytes) => Ok(Some((Bytes::from(bytes), content_type))),
        // Chunked blob — reassemble from storage_chunks ordered by seq.
        None => {
            let chunks: Vec<(Vec<u8>,)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT bytes FROM \"{schema}\".storage_chunks WHERE blob_id = $1 ORDER BY seq"
            )))
            .bind(id)
            .fetch_all(pool)
            .await?;
            // A chunked blob with zero chunk rows is an empty-body upload (size
            // 0). Fewer bytes than the metadata named means a delete landed
            // between the two statements, so the blob is gone.
            let total: usize = chunks.iter().map(|(c,)| c.len()).sum();
            let mut out = Vec::with_capacity(total);
            for (c,) in chunks {
                out.extend_from_slice(&c);
            }
            if out.len() as i64 != size {
                return Ok(None);
            }
            Ok(Some((Bytes::from(out), content_type)))
        }
    }
}

/// Reads just the total byte length of a blob — cheap (no bytea is shipped over
/// the wire), used by the Range path to resolve a `Range: bytes=...` header
/// against the resource size before fetching any slice. `None` if the id is
/// absent. SEC-123.
///
/// ENH-021: the metadata row's `size` column is authoritative and free (a
/// point read on the PK), so it is preferred over `octet_length(bytes)` for
/// both layouts. The legacy inline path also still works when `size` is somehow
/// stale (it is not — `put`/`put_stream` write it exactly) via `octet_length`.
pub async fn total_bytes(pool: &PgPool, db: &str, id: &str) -> Result<Option<u64>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<(i64,)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT size FROM \"{schema}\".storage WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(n,)| n as u64))
}

/// Outcome of `probe_layout`: how a blob's bytes are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobLayout {
    /// Bytes live in the inline `storage.bytes` column (legacy path, or the
    /// buffer-accepting `put` used by the admin route).
    Inline,
    /// Bytes live in `storage_chunks` (streaming upload path, ENH-021).
    Chunked,
}

/// Probe a blob's layout without fetching its bytes. `None` if the id is
/// absent. Cheap: a point read on the PK returning `bytes IS NULL`,
/// never the column itself (IMP-151): true means chunked. Used by the serve
/// path to decide between the inline serve and a chunk stream.
pub async fn probe_layout(
    pool: &PgPool,
    db: &str,
    id: &str,
) -> Result<Option<(BlobLayout, Option<String>)>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<(bool, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT bytes IS NULL, content_type FROM \"{schema}\".storage WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(chunked, content_type)| {
        let layout = if chunked {
            BlobLayout::Chunked
        } else {
            BlobLayout::Inline
        };
        (layout, content_type)
    }))
}

/// The longest `Content-Type` an upload may store: list and metadata return it
/// whole, and the storage cap counts only blob bytes.
const MAX_CONTENT_TYPE_BYTES: usize = 1024;

/// Refuses an over-long `Content-Type`; a cut one would name a wrong type.
pub(crate) fn check_content_type(content_type: Option<&str>) -> Result<(), RtDbError> {
    if content_type.is_some_and(|value| value.len() > MAX_CONTENT_TYPE_BYTES) {
        return Err(RtDbError::bad_request(format!(
            "Content-Type exceeds {MAX_CONTENT_TYPE_BYTES} bytes"
        )));
    }
    Ok(())
}

/// Streams the bytes `span` of a chunked blob. A chunk is read only when the
/// stream is polled for it, by one statement whose pool connection is returned
/// before the chunk is yielded: a download holds no connection while the client
/// is slow or has stopped reading (RT-615), and buffers no chunk ahead. Only the
/// chunks covering the span are read. The stream ends in an `Err` whenever it
/// cannot deliver the whole span (blob deleted mid-download, read failure), so
/// the HTTP response aborts instead of ending as a clean short body. A client
/// that stops reading is cut off by the server's write bound
/// ([`crate::serve::WRITE_STALL_TIMEOUT`]). The caller MUST have already
/// validated `db` (the serve path does via `resolve_db`).
///
/// This is the chunked-layout counterpart to the legacy inline `get`. For
/// transforms and other callers that need one contiguous buffer, use `get`.
pub fn stream_chunks(
    pool: PgPool,
    db: String,
    id: String,
    span: std::ops::Range<u64>,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send {
    let chunk_size = STORAGE_CHUNK_BYTES as u64;
    // `None` once the stream has failed.
    let next = Some(span.start);
    futures::stream::unfold((pool, db, id, next), move |(pool, db, id, next)| {
        let end = span.end;
        async move {
            let at = next?;
            if at >= end {
                return None;
            }
            let seq = (at / chunk_size) as i32;
            let Some(chunk) = read_chunk(&pool, &db, &id, seq).await else {
                return Some((Err(read_failed()), (pool, db, id, None)));
            };
            let chunk_start = (seq as u64) * chunk_size;
            let len = chunk.len() as u64;
            let from = (at - chunk_start).min(len);
            let to = (end - chunk_start).min(len);
            // Only the last chunk is short, so a span that reaches past a short
            // one cannot be delivered.
            if from == to {
                return Some((Err(read_failed()), (pool, db, id, None)));
            }
            let bytes = chunk.slice(from as usize..to as usize);
            Some((Ok(bytes), (pool, db, id, Some(chunk_start + to))))
        }
    })
}

fn read_failed() -> std::io::Error {
    std::io::Error::other("storage read failed")
}

/// One chunk of a blob. `None`, after a logged warning, when it cannot be read.
async fn read_chunk(pool: &PgPool, db: &str, id: &str, seq: i32) -> Option<Bytes> {
    if let Err(e) = validate_db_name(db) {
        tracing::warn!(error = ?e, "storage stream read failed");
        return None;
    }
    let schema = pg_schema(db);
    let row: Result<Option<(Vec<u8>,)>, sqlx::Error> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT bytes FROM \"{schema}\".storage_chunks WHERE blob_id = $1 AND seq = $2"
    )))
    .bind(id)
    .bind(seq)
    .fetch_optional(pool)
    .await;
    match row {
        Ok(Some((bytes,))) => Some(Bytes::from(bytes)),
        Ok(None) => {
            tracing::warn!(db = %db, id = %id, "storage stream: blob vanished mid-download");
            None
        }
        Err(e) => {
            tracing::warn!(error = ?e, "storage stream read failed");
            None
        }
    }
}

/// Reads just a `[start, end]` inclusive byte slice of a blob (SEC-123). For a
/// legacy inline blob, uses `substring(bytes FROM ... FOR ...)` so only the
/// requested slice crosses the wire. For a chunked blob, reads ONLY the chunk
/// span covering `[start, end]` and byte-trims first/last — a 1-byte range on a
/// 1 GiB file reads one 1 MiB chunk. Returns `None` if the id is absent. The
/// caller has already resolved the range against `total_bytes`, so `end` is
/// within bounds; a window past EOF returns an empty slice (safe either way).
pub async fn get_range(
    pool: &PgPool,
    db: &str,
    id: &str,
    start: u64,
    end: u64,
) -> Result<Option<(Bytes, Option<String>)>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    // Resolve layout without reading the column (IMP-151): a NULL inline
    // bytes column means chunked. The metadata row's content_type and size ride
    // along either way.
    let row: Option<(bool, Option<String>, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT bytes IS NULL, content_type, size FROM \"{schema}\".storage WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    let Some((chunked, content_type, size)) = row else {
        return Ok(None);
    };
    match chunked {
        // Legacy inline blob — `substring` reads only the requested slice,
        // keeping memory bounded on legacy blobs too (SEC-123).
        false => {
            let len = end.saturating_sub(start).saturating_add(1);
            let slice_row: Option<(Vec<u8>,)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT substring(bytes FROM $1::int FOR $2::int)
                 FROM \"{schema}\".storage WHERE id = $3"
            )))
            .bind((start as i64) + 1)
            .bind(len as i64)
            .bind(id)
            .fetch_optional(pool)
            .await?;
            Ok(slice_row.map(|(bytes,)| (Bytes::from(bytes), content_type)))
        }
        // Chunked blob — fetch only the covering chunk span.
        true => {
            let chunk_size = STORAGE_CHUNK_BYTES as u64;
            let seq_lo = (start / chunk_size) as i32;
            let seq_hi = (end / chunk_size) as i32;
            let rows: Vec<(i32, Vec<u8>)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT seq, bytes FROM \"{schema}\".storage_chunks
                 WHERE blob_id = $1 AND seq BETWEEN $2 AND $3
                 ORDER BY seq"
            )))
            .bind(id)
            .bind(seq_lo)
            .bind(seq_hi)
            .fetch_all(pool)
            .await?;
            // Byte-trim: drop bytes before `start` within the first chunk and
            // after `end` within the last. Each chunk's logical byte range is
            // [seq*CHUNK, seq*CHUNK + bytes.len()); clamp against [start, end].
            let mut out: Vec<u8> = Vec::new();
            for (idx, (seq, bytes)) in rows.into_iter().enumerate() {
                // Detect a gap (shouldn't happen — uploads write contiguous
                // seqs — but defend against a partial/corrupt blob by stopping
                // at the first missing seq rather than producing a silent
                // partial slice).
                if seq != seq_lo + idx as i32 {
                    break;
                }
                let chunk_start = (seq as u64) * chunk_size;
                let chunk_end_excl = chunk_start + bytes.len() as u64;
                let window_start = chunk_start.max(start);
                let window_end_excl = chunk_end_excl.min(end + 1);
                if window_start < window_end_excl {
                    let s = (window_start - chunk_start) as usize;
                    let e = (window_end_excl - chunk_start) as usize;
                    out.extend_from_slice(&bytes[s..e]);
                }
            }
            // A short slice means a delete landed between the two statements.
            let expected = (size as u64)
                .min(end.saturating_add(1))
                .saturating_sub(start);
            if out.len() as u64 != expected {
                return Ok(None);
            }
            Ok(Some((Bytes::from(out), content_type)))
        }
    }
}

/// Reads just the metadata. `None` if absent.
pub async fn get_meta(pool: &PgPool, db: &str, id: &str) -> Result<Option<FileMeta>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<StorageMetaRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, sha256, size, content_type, created_at, owner_id
         FROM \"{schema}\".storage WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(storage_meta_to_file_meta))
}

/// Which rows [`list`] returns: the SQL form of the serve route's
/// `enforce_blob_owner`, which must admit exactly the same rows.
#[derive(Debug, Clone, Copy)]
pub enum ListVisibility<'a> {
    All,
    /// Unowned, machine-owned and this user's own blobs.
    User(&'a str),
    /// Only blobs carrying one of these owners.
    Owners(&'a [String]),
}

/// Lists file metadata in a database, newest-first, `limit` rows starting at
/// `offset` (stable while no files are uploaded between pages). The `limit`
/// ceiling of 1000 keeps a huge store from OOMing the operator listing surface
/// (operator/consumer listing, not a data path). Same column set as
/// `get_meta`; identifiers are the validated schema + the fixed `storage`
/// table name, so double-quoting via `format!` is safe, and limit/offset are
/// bound values, never interpolated.
pub async fn list(
    pool: &PgPool,
    db: &str,
    visible: ListVisibility<'_>,
    limit: i64,
    offset: i64,
) -> Result<Vec<FileMeta>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    // Every arm names `$3`: Postgres cannot type a bound parameter no clause uses.
    let (condition, owners): (&str, Vec<&str>) = match visible {
        ListVisibility::All => ("$3::text[] IS NOT NULL", Vec::new()),
        ListVisibility::User(user_id) => (
            "owner_id IS NULL OR owner_id LIKE 'machine:%' OR owner_id = ANY($3)",
            vec![user_id],
        ),
        ListVisibility::Owners(owners) => (
            "owner_id = ANY($3)",
            owners.iter().map(String::as_str).collect(),
        ),
    };
    let rows: Vec<StorageMetaRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, sha256, size, content_type, created_at, owner_id
         FROM \"{schema}\".storage
         WHERE {condition}
         ORDER BY created_at DESC, id DESC
         LIMIT $1 OFFSET $2"
    )))
    .bind(limit)
    .bind(offset)
    .bind(owners)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(storage_meta_to_file_meta).collect())
}

/// Row shape shared by `get_meta` and `list` (one column per `FileMeta` field,
/// including the SEC-118 `owner_id`). Factored out so clippy's `type_complexity`
/// stays quiet on the 6-tuple; kept private — callers consume `FileMeta`, not
/// the raw row.
type StorageMetaRow = (String, String, i64, Option<String>, i64, Option<String>);

fn storage_meta_to_file_meta(
    (id, sha256, size, content_type, creation_time, owner_id): StorageMetaRow,
) -> FileMeta {
    FileMeta {
        id,
        sha256,
        size,
        content_type,
        creation_time,
        owner_id,
    }
}

/// Deletes a blob and its index row. Returns true if a blob row was removed.
/// ENH-021: also drops any `storage_chunks` rows for the blob (chunked layout).
pub async fn delete(pool: &PgPool, db: &str, id: &str) -> Result<bool, RtDbError> {
    delete_with_epoch(pool, db, id, None).await
}

pub async fn delete_with_epoch(
    pool: &PgPool,
    db: &str,
    id: &str,
    admission_epoch: Option<i64>,
) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let admission_epoch = match admission_epoch {
        Some(epoch) => epoch,
        None => crate::db::admission_epoch(pool).await?,
    };
    let (quiesced_at_admission, admission_generation) =
        crate::db::quiesce_admission(pool, db).await?;
    if quiesced_at_admission {
        return Err(RtDbError::read_only());
    }
    let schema = pg_schema(db);
    // Atomic with `put`: the per-db blob delete, the per-db chunk delete, and
    // the global index delete are one transaction, so a failure between them
    // can't leave orphan chunk rows or an index row pointing at a gone blob.
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, admission_generation, false).await?;
    crate::db::ensure_admission_epoch(&mut tx, db, admission_epoch).await?;
    let res = sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".storage WHERE id = $1"
    )))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let removed = res.rows_affected() > 0;
    if removed {
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM \"{schema}\".storage_chunks WHERE blob_id = $1"
        )))
        .bind(id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM rtdb.storage_index WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(removed)
}

/// Resolves an opaque public id to its owning database. `None` if unknown.
pub async fn resolve_db(pool: &PgPool, id: &str) -> Result<Option<String>, RtDbError> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT db_name FROM rtdb.storage_index WHERE id = $1")
            .bind(id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(db,)| db))
}

#[cfg(test)]
mod tests {
    use super::*;

    // RT-614: a body that stops arriving is abandoned.
    #[tokio::test]
    async fn an_idle_body_stream_times_out() {
        let mut idle = futures::stream::pending::<()>();
        let err = next_within(&mut idle, Duration::from_millis(20)).await;
        assert!(err.is_err());
    }

    // A slow upload stays clear of the sweep by refreshing its newest chunk.
    #[tokio::test]
    async fn a_slow_upload_keeps_its_newest_chunk_fresh() {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let pool = PgPool::connect(&url).await.expect("connect");
        crate::db::bootstrap(&pool).await.expect("bootstrap");
        let db = format!("t{}", uuid::Uuid::now_v7().simple());
        crate::db::create_database(&pool, &db)
            .await
            .expect("create database");
        let schema = pg_schema(&db);
        let (_, generation) = crate::db::quiesce_admission(&pool, &db)
            .await
            .expect("admission");
        let mut staged = StagedUpload {
            pool: pool.clone(),
            db: db.clone(),
            id: new_random_id(),
            generation,
            epoch: crate::db::admission_epoch(&pool).await.expect("epoch"),
            seq: 0,
            pending: false,
            touched_ms: now_ms(),
        };
        staged.stage(b"first", 0).await.expect("stage");
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{schema}\".storage_chunks SET staged_at = 1"
        )))
        .execute(&pool)
        .await
        .expect("age the chunk");
        staged.touched_ms -= STAGED_CHUNK_REFRESH_MS;

        // The second frame is asked for once the first has been handled.
        let newest = format!("SELECT max(staged_at) FROM \"{schema}\".storage_chunks");
        let started = now_ms();
        let seen = std::sync::Mutex::new(None::<i64>);
        let body = futures::stream::unfold(0, |frame| {
            let (pool, newest, seen) = (&pool, newest.clone(), &seen);
            async move {
                if frame == 1 {
                    let at = sqlx::query_scalar(AssertSqlSafe(newest))
                        .fetch_one(pool)
                        .await
                        .expect("read staged_at");
                    *seen.lock().expect("seen") = Some(at);
                }
                (frame < 2).then(|| (Ok::<_, std::io::Error>(Bytes::from("x")), frame + 1))
            }
        });
        let quota = |_| async { Ok::<_, RtDbError>(()) };
        receive_and_finalize(&mut staged, None, None, 100, 0, quota, body)
            .await
            .expect("finalize");

        let seen = seen.lock().expect("seen").expect("a second frame");
        crate::db::drop_database(&pool, &db).await.expect("drop");
        assert!(seen >= started, "staged_at was not refreshed: {seen}");
    }
}
