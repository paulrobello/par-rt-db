//! Database snapshot and restore over a JSONL wire format. A snapshot is a
//! leading `schema` line carrying the pushed `SchemaDef`, followed by one `doc`
//! line per stored document (raw `doc` jsonb plus its `id`/`createdAt`/`version`
//! columns). Restore replays a snapshot into a fresh database through the normal
//! `push_schema` + `insert_snapshot_row` path. Distinct from the `pg_dump`-based
//! backup/restore in `backup` / `admin/backups`.

use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use sqlx::{AssertSqlSafe, PgPool};

use crate::db::validate_db_name;
use crate::ddl::{ImportPush, pg_schema, pg_table, prepare_import_push, reposition_sequence};
use crate::error::RtDbError;
use crate::metrics::{Metrics, QuotaKind};
use crate::quota::UsageCache;
use crate::schema::{SchemaDef, SchemaDefExt};
use crate::schema_gate::SchemaGate;
use crate::storage::UPLOAD_IDLE_TIMEOUT;
use crate::txn::insert_snapshot_row;

/// What a snapshot import is held to, read by the handler from the live
/// `HotConfig`. `Default` is both caps off.
#[derive(Clone, Default)]
pub struct ImportQuotas {
    /// `HotConfig::max_tables_per_db`; `0` = unlimited.
    pub max_tables_per_db: usize,
    /// `HotConfig::max_storage_bytes_per_db`; `0` = unlimited.
    pub max_storage_bytes_per_db: u64,
    /// Per-db usage cache. When given, a storage-capped import seeds it with
    /// the imported db's size after commit, so the next write's cap check
    /// starts from the true figure rather than the pre-import reading.
    pub usage: Option<Arc<UsageCache>>,
    /// Registry a rejected import is counted on (`rtdb_quota_rejections_total`).
    pub metrics: Arc<Metrics>,
    /// Admits the import's DDL pass as a push's is: capped, and deferred while
    /// a backup runs. `None` skips admission.
    pub schema_gate: Option<Arc<SchemaGate>>,
}

impl ImportQuotas {
    /// The caps are read once, so a `PATCH /admin/config` mid-import cannot
    /// move a cap under an import that has already passed it.
    pub fn from_hot(
        hot: &crate::config::HotConfig,
        usage: Arc<UsageCache>,
        metrics: Arc<Metrics>,
        schema_gate: Arc<SchemaGate>,
    ) -> Self {
        Self {
            max_tables_per_db: hot.max_tables_per_db,
            max_storage_bytes_per_db: hot.max_storage_bytes_per_db,
            usage: Some(usage),
            metrics,
            schema_gate: Some(schema_gate),
        }
    }
}

/// Hard per-line memory bound for streamed imports ([`JsonlLineReader`]). A
/// line carries one document plus its envelope; anything larger is a corrupt
/// or hostile stream, rejected as `BAD_REQUEST` before it can balloon the
/// buffer. Generous above any legitimate document size, small enough that an
/// import's peak memory is bounded regardless of snapshot size.
pub const MAX_SNAPSHOT_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Change-feed stamp batching bounds for the shared import core: the
/// accumulated `WriteSet` is appended to the feed once EITHER bound trips.
/// `change_log::append` assigns seqs op-by-op in append order and every append
/// runs on the import's own transaction, so splitting the stamps across appends
/// leaves the observable feed (seq values, per-op order) identical to the old
/// single end-of-import append.
const STAMP_FLUSH_ROWS: usize = 1_000;
const STAMP_FLUSH_BYTES: usize = 8 * 1024 * 1024;

/// One line of a database snapshot's JSONL wire format: a leading `schema` line
/// carries the pushed `SchemaDef`, followed by one `doc` line per stored document
/// (raw `doc` jsonb plus its `id`/`createdAt`/`version` columns — see `query.rs`'s
/// `merge_doc` for how these become `_id`/`_creationTime`/`_version` on read).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum SnapshotLine {
    Schema {
        schema: SchemaDef,
    },
    Doc {
        table: String,
        id: String,
        doc: serde_json::Map<String, serde_json::Value>,
        #[serde(rename = "createdAt")]
        created_at: i64,
        version: i64,
        /// Soft-delete stamp in epoch millis. Absent on a live row, and in
        /// snapshots that predate the field.
        #[serde(rename = "deletedAt", default, skip_serializing_if = "Option::is_none")]
        deleted_at: Option<i64>,
    },
}

type ExportRow = (String, serde_json::Value, i64, i64, Option<i64>);

/// The row filters that make up one table's export, in emit order. Soft-deleted
/// rows go first: import inserts a row live before stamping it, so a live row
/// holding the same unique key must not be in yet. `$1` is the export's start
/// (epoch millis), which keeps the two sets disjoint while deletes keep landing.
fn export_filters(soft_delete: bool) -> &'static [&'static str] {
    if soft_delete {
        &[
            "\"deleted_at\" < to_timestamp($1::bigint / 1000.0::double precision)",
            "(\"deleted_at\" IS NULL OR \"deleted_at\" >= to_timestamp($1::bigint / 1000.0::double precision))",
        ]
    } else {
        &["$1::bigint IS NOT NULL"]
    }
}

/// The export SELECT for one table and filter; `after_cursor` adds the keyset
/// condition on `($2, $3)`.
fn export_select(
    pg_schema_name: &str,
    table_ident: &str,
    soft_delete: bool,
    filter: &str,
    after_cursor: bool,
) -> String {
    let deleted_at = if soft_delete {
        "(EXTRACT(EPOCH FROM \"deleted_at\") * 1000)::bigint"
    } else {
        "NULL::bigint"
    };
    let cursor = if after_cursor {
        " AND (\"created_at\", \"id\") > ($2, $3)"
    } else {
        ""
    };
    format!(
        "SELECT \"id\", \"doc\", \"created_at\", \"version\", {deleted_at} FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE {filter}{cursor} ORDER BY \"created_at\", \"id\""
    )
}

async fn export_started_ms(pool: &PgPool) -> Result<i64, RtDbError> {
    let (now,): (i64,) =
        sqlx::query_as("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(pool)
            .await?;
    Ok(now)
}

/// Serializes one snapshot wire line (plus its trailing `'\n'`) as JSONL text.
/// The single encoder shared by the buffered [`export_database`] and the
/// streaming [`export_stream`], so both paths emit byte-identical JSONL.
fn encode_snapshot_line(
    db: &str,
    table: Option<&str>,
    line: &SnapshotLine,
) -> Result<String, RtDbError> {
    let mut out = serde_json::to_string(line).map_err(|err| {
        tracing::error!(error = %err, db, table = ?table, "failed to serialize snapshot line");
        RtDbError::internal("failed to serialize snapshot line")
    })?;
    out.push('\n');
    Ok(out)
}

/// Renders `db`'s current schema and every row of every table as JSONL: a `schema`
/// line first, then `doc` lines in schema-table order (`SchemaDef::tables` is a
/// `BTreeMap`, so this is deterministic), rows within a table ordered by
/// `(created_at, id)` to match `query.rs`'s default sort.
///
/// Buffered variant that materializes the whole JSONL in memory. Kept for
/// in-process callers (`clone-db`, backup restore) whose call sites want a
/// `String`; the HTTP export endpoint streams via [`export_stream`]. Both share
/// `encode_snapshot_line`, so they are byte-identical by construction.
pub async fn export_database(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
) -> Result<String, RtDbError> {
    validate_db_name(db)?;
    let pg_schema_name = pg_schema(db);
    let mut out = String::new();

    let head = encode_snapshot_line(
        db,
        None,
        &SnapshotLine::Schema {
            schema: schema.clone(),
        },
    )?;
    out.push_str(&head);

    let started = export_started_ms(pool).await?;
    for (table_name, table_def) in &schema.tables {
        let table_ident = pg_table(table_name);
        for filter in export_filters(table_def.soft_delete) {
            let rows: Vec<ExportRow> = sqlx::query_as(AssertSqlSafe(export_select(
                &pg_schema_name,
                &table_ident,
                table_def.soft_delete,
                filter,
                false,
            )))
            .bind(started)
            .fetch_all(pool)
            .await?;

            for (id, doc_value, created_at, version, deleted_at) in rows {
                let doc = match doc_value {
                    serde_json::Value::Object(map) => map,
                    _ => return Err(RtDbError::internal("stored doc is not a JSON object")),
                };
                let line = SnapshotLine::Doc {
                    table: table_name.clone(),
                    id,
                    doc,
                    created_at,
                    version,
                    deleted_at,
                };
                out.push_str(&encode_snapshot_line(db, Some(table_name), &line)?);
            }
        }
    }

    Ok(out)
}

/// Rows per keyset-paginated `fetch_all` batch on the export cursor. Bounded
/// so a multi-GB table streams in batches instead of materializing per table.
const EXPORT_BATCH_ROWS: usize = 500;

/// Bounded-memory export: the schema line, then one `doc` line per row,
/// fetched per table in keyset-paginated batches (`WHERE (created_at, id) >`
/// the last emitted row, `LIMIT {EXPORT_BATCH_ROWS}`). Byte-format identical
/// to the buffered [`export_database`] via the shared `encode_snapshot_line`;
/// the HTTP export endpoint serves this stream directly.
///
/// Implemented as an `async-stream` generator: sqlx `fetch` streams cannot
/// carry an owned per-table SQL string at `'static`, while the generator
/// awaits each batched `fetch_all` inside its own body — per-batch SQL borrows
/// stay local and the returned stream stays `'static`, with memory bounded by
/// one batch plus one encoded line.
pub fn export_stream(
    pool: PgPool,
    db: String,
    schema: SchemaDef,
) -> Result<impl Stream<Item = Result<Bytes, RtDbError>> + Send + 'static, RtDbError> {
    validate_db_name(&db)?;
    let head = encode_snapshot_line(
        &db,
        None,
        &SnapshotLine::Schema {
            schema: schema.clone(),
        },
    )?;
    let pg_schema_name = pg_schema(&db);
    let tables: Vec<(String, bool)> = schema
        .tables
        .iter()
        .map(|(name, def)| (name.clone(), def.soft_delete))
        .collect();
    Ok(async_stream::try_stream! {
        yield Bytes::from(head);
        let started = export_started_ms(&pool).await?;
        for (table, soft_delete) in tables {
            let table_ident = pg_table(&table);
            for filter in export_filters(soft_delete) {
                let mut cursor: Option<(i64, String)> = None;
                loop {
                    let select = export_select(
                        &pg_schema_name,
                        &table_ident,
                        soft_delete,
                        filter,
                        cursor.is_some(),
                    );
                    let sql = format!("{select} LIMIT {EXPORT_BATCH_ROWS}");
                    let mut query =
                        sqlx::query_as::<_, ExportRow>(AssertSqlSafe(sql)).bind(started);
                    if let Some((created_at, id)) = &cursor {
                        query = query.bind(created_at).bind(id);
                    }
                    let rows: Vec<ExportRow> =
                        query.fetch_all(&pool).await.map_err(RtDbError::from)?;
                    if rows.is_empty() {
                        break;
                    }
                    let last = &rows[rows.len() - 1];
                    let next_cursor = (last.2, last.0.clone());
                    for (id, doc_value, created_at, version, deleted_at) in rows {
                        let doc = match doc_value {
                            serde_json::Value::Object(map) => map,
                            _ => Err(RtDbError::internal("stored doc is not a JSON object"))?,
                        };
                        let line = SnapshotLine::Doc {
                            table: table.clone(),
                            id,
                            doc,
                            created_at,
                            version,
                            deleted_at,
                        };
                        yield Bytes::from(encode_snapshot_line(&db, Some(&table), &line)?);
                    }
                    cursor = Some(next_cursor);
                }
            }
        }
    })
}

/// ARC-002 guard for [`import_database`]: rejects a target that already holds
/// documents. Import writes document tables directly (no committer), so a
/// populated target would race the single-writer invariant. Callers that
/// legitimately import guarantee an empty target: `admin/dbs.rs::import_db`
/// rejects non-empty up front; clone-db and backup restore create fresh
/// databases. An empty database with a pushed schema but zero rows passes.
pub async fn ensure_target_empty(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema_name = pg_schema(db);
    // Whatever schema has been pushed (if any), probe each of its tables for
    // at least one row. Schema-absent databases are trivially empty.
    if let Some(schema) = crate::db::load_schema(pool, db).await? {
        for table_name in schema.tables.keys() {
            let sql = format!(
                "SELECT EXISTS(SELECT 1 FROM \"{schema_name}\".\"{}\" LIMIT 1)",
                pg_table(table_name)
            );
            let (has_rows,): (bool,) = sqlx::query_as(AssertSqlSafe(sql)).fetch_one(pool).await?;
            if has_rows {
                return Err(RtDbError::conflict(
                    "import-db requires an empty database; create a fresh database or use clone-db",
                ));
            }
        }
    }
    Ok(())
}

/// Bounded JSONL line reader over any byte-chunk stream. Buffers at most one
/// line (plus the arriving chunk) at a time; a line longer than
/// [`MAX_SNAPSHOT_LINE_BYTES`] is a `BAD_REQUEST`. Line semantics match the
/// buffered path's `str::lines`: a `'\n'`-terminated line is yielded without
/// the terminator (a single trailing `'\r'` is stripped), blank lines are
/// passed through (the import core filters them), and a final unterminated
/// segment still counts as a line.
pub struct JsonlLineReader<S, B, E> {
    stream: S,
    buf: BytesMut,
    source_done: bool,
    idle: Duration,
    _types: std::marker::PhantomData<fn() -> (B, E)>,
}

/// Wraps a byte-chunk stream (`request.into_data_stream()`, a `Vec<u8>` chunk
/// iterator, ...) in a [`JsonlLineReader`].
pub fn jsonl_lines<S, B, E>(stream: S) -> JsonlLineReader<S, B, E>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Display,
{
    JsonlLineReader {
        stream,
        buf: BytesMut::new(),
        source_done: false,
        idle: UPLOAD_IDLE_TIMEOUT,
        _types: std::marker::PhantomData,
    }
}

impl<S, B, E> JsonlLineReader<S, B, E>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Display,
{
    /// Replaces the default 60 s limit on the wait for each next chunk.
    pub fn with_idle_timeout(mut self, idle: Duration) -> Self {
        self.idle = idle;
        self
    }

    /// Next JSONL line, or `None` at end of stream. Transport errors
    /// surface here as `RtDbError`s so the import aborts and rolls back.
    pub async fn next_line(&mut self) -> Result<Option<Vec<u8>>, RtDbError> {
        loop {
            if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
                let mut line = self.buf.split_to(pos + 1);
                line.truncate(line.len() - 1);
                if line.last() == Some(&b'\r') {
                    line.truncate(line.len() - 1);
                }
                if line.len() > MAX_SNAPSHOT_LINE_BYTES {
                    return Err(RtDbError::bad_request(
                        "snapshot line exceeds the maximum line length",
                    ));
                }
                return Ok(Some(line.to_vec()));
            }
            if self.buf.len() > MAX_SNAPSHOT_LINE_BYTES {
                return Err(RtDbError::bad_request(
                    "snapshot line exceeds the maximum line length",
                ));
            }
            if self.source_done {
                // A final unterminated segment counts, like `str::lines`.
                if self.buf.is_empty() {
                    return Ok(None);
                }
                return Ok(Some(self.buf.split().to_vec()));
            }
            // The import holds a transaction and a pool connection while it
            // waits here, so the gap between chunks is bounded. The import as
            // a whole is not.
            let next = tokio::time::timeout(self.idle, self.stream.next())
                .await
                .map_err(|_| RtDbError::bad_request("upload stalled: no data received"))?;
            match next {
                Some(Ok(chunk)) => {
                    self.buf.extend_from_slice(chunk.as_ref());
                }
                Some(Err(err)) => {
                    tracing::warn!(error = %err, "snapshot body read failed");
                    return Err(RtDbError::bad_request("snapshot body read failed"));
                }
                None => self.source_done = true,
            }
        }
    }
}

/// The parser's own text stays in the log (RT-628).
fn invalid_line(line: u64, error: &serde_json::Error) -> RtDbError {
    tracing::debug!(line, %error, "invalid snapshot line");
    RtDbError::bad_request(format!("invalid snapshot line {line}"))
}

/// Shared import core for both wire paths. The body is received first, its
/// `doc` lines checked and written to a temporary table; only after the last
/// line are the schema pushed and the documents replayed with
/// `txn::insert_snapshot_row` (id/createdAt/version preserved), so no table of
/// the target is locked while a client streams. The change feed is stamped in
/// bounded batches — flush once `STAMP_FLUSH_ROWS` rows or `STAMP_FLUSH_BYTES`
/// bytes of raw line input have accumulated, whichever comes first. Staging,
/// schema, documents and stamps share ONE transaction on one connection: any
/// error — malformed JSON, unknown table, oversized line, transport failure, a
/// quota rejection, a quiesce — leaves the database as it was.
///
/// # Errors
///
/// `READ_ONLY` when the database is quiesced, or was quiesced while the body
/// streamed. `CONFLICT` when the target's schema changed or one of its tables
/// gained rows while the body streamed.
pub async fn import_lines<S, B, E>(
    pool: &PgPool,
    db: &str,
    reader: &mut JsonlLineReader<S, B, E>,
    quotas: &ImportQuotas,
) -> Result<SchemaDef, RtDbError>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Display,
{
    validate_db_name(db)?;
    // Admission: the body streams without the quiesce key, so the generation
    // read here is rechecked before the commit.
    let (quiesced, generation) = crate::db::quiesce_admission(pool, db).await?;
    if quiesced {
        return Err(RtDbError::read_only());
    }

    // Skip leading blank lines before the schema line — the buffered path's
    // `lines().filter(!blank)` semantics.
    let mut line_no: u64 = 0;
    let first = loop {
        line_no += 1;
        match reader.next_line().await? {
            None => return Err(RtDbError::bad_request("snapshot is empty")),
            Some(line) if !is_blank(&line) => break line,
            Some(_) => continue,
        }
    };
    let schema = match serde_json::from_slice::<SnapshotLine>(&first) {
        Ok(SnapshotLine::Schema { schema }) => schema,
        Ok(SnapshotLine::Doc { .. }) => {
            return Err(RtDbError::bad_request(
                "snapshot must start with a schema line",
            ));
        }
        Err(err) => return Err(invalid_line(line_no, &err)),
    };

    // The snapshot's schema enters through `ddl::prepare_import_push`, which
    // checks no cap (the test harness relies on that), so import and clone
    // built databases that push-schema refuses. Checked here, before any DDL.
    // The target is guaranteed empty (see below), so the pre-change count is 0:
    // an over-cap import is a full add and stays rejected (RT-123 keeps the
    // two-condition rule a push-path rule, not an import loophole).
    schema
        .check_table_quota(quotas.max_tables_per_db, 0)
        .inspect_err(|_| {
            quotas.metrics.record_quota_rejection(db, QuotaKind::Tables);
        })?;

    // ARC-002 contract: the caller guarantees an EMPTY target — import_db
    // rejects a database that already holds documents; clone-db and backup
    // restore create fresh databases. Emptiness is checked again below,
    // because the body may have streamed for a long time.
    let pg_schema_name = pg_schema(db);
    // Both ensures below run before the import transaction opens.
    if !crate::db::database_exists(pool, db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }
    // A database created before RT-421 gains `changes.pre_owner` here, ahead
    // of the first append below.
    crate::change_log::ensure_table_cached(pool, db).await?;
    let push = prepare_import_push(pool, db, schema, quotas.schema_gate.as_deref()).await?;

    let mut tx = pool.begin().await?;
    stage_documents(&mut tx, db, reader, line_no, &push.schema, quotas).await?;
    check_target_unchanged(&mut tx, &pg_schema_name, &push).await?;
    push.apply(&mut tx, db, quotas.schema_gate.as_deref())
        .await?;
    let applied = push.schema;
    replay_documents(&mut tx, db, &applied, quotas).await?;

    // The complete import against the cap. A passing reading is the db's size
    // once it commits.
    let imported_usage = check_import_storage(&mut tx, db, quotas).await?;

    // Before the sequences: `setval` survives a rollback.
    lock_quiesce_for_commit(&mut tx, db, generation).await?;

    // Imported rows replay counter values verbatim; reposition each declared
    // table's sequence past the imported max (forward-only — see
    // `reposition_sequence`) so post-restore inserts continue the numbering
    // instead of restarting at 1.
    for (table_name, table_def) in &applied.tables {
        if let Some(field) = &table_def.auto_increment_field {
            reposition_sequence(&mut tx, &pg_schema_name, table_name, field).await?;
        }
    }

    tx.commit().await?;
    if let (Some(usage), Some(bytes)) = (&quotas.usage, imported_usage) {
        usage.store(db, bytes);
    }
    Ok(applied)
}

/// The staging table may grow to this multiple of the storage cap before an
/// import is cut off. The exact cap is checked during the replay.
const STAGING_CAP_FACTOR: u64 = 4;

/// Reads the rest of the body, checks every `doc` line against `schema` and
/// writes the raw lines, in batches, to a temporary table that lives as long
/// as the import's transaction.
async fn stage_documents<S, B, E>(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    reader: &mut JsonlLineReader<S, B, E>,
    mut line_no: u64,
    schema: &SchemaDef,
    quotas: &ImportQuotas,
) -> Result<(), RtDbError>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Display,
{
    sqlx::query(
        "CREATE TEMPORARY TABLE rtdb_import_staging \
         (line bigint PRIMARY KEY, body bytea NOT NULL) ON COMMIT DROP",
    )
    .execute(&mut **tx)
    .await?;
    let mut numbers: Vec<i64> = Vec::new();
    let mut bodies: Vec<Vec<u8>> = Vec::new();
    let mut bytes: usize = 0;
    loop {
        let line = reader.next_line().await?;
        let done = line.is_none();
        if let Some(line) = line {
            line_no += 1;
            if is_blank(&line) {
                continue;
            }
            parse_doc_line(&line, line_no, schema)?;
            bytes += line.len();
            numbers.push(line_no as i64);
            bodies.push(line);
        }
        if done || numbers.len() >= STAMP_FLUSH_ROWS || bytes >= STAMP_FLUSH_BYTES {
            sqlx::query(
                "INSERT INTO rtdb_import_staging (line, body) \
                 SELECT * FROM UNNEST($1::bigint[], $2::bytea[])",
            )
            .bind(&numbers)
            .bind(&bodies)
            .execute(&mut **tx)
            .await?;
            numbers.clear();
            bodies.clear();
            bytes = 0;
            check_staging_size(tx, db, quotas).await?;
        }
        if done {
            return Ok(());
        }
    }
}

async fn check_staging_size(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    quotas: &ImportQuotas,
) -> Result<(), RtDbError> {
    let cap = quotas.max_storage_bytes_per_db;
    if cap == 0 {
        return Ok(());
    }
    let staged: i64 =
        sqlx::query_scalar("SELECT pg_total_relation_size('pg_temp.rtdb_import_staging')")
            .fetch_one(&mut **tx)
            .await?;
    if staged as u64 > cap.saturating_mul(STAGING_CAP_FACTOR) {
        quotas
            .metrics
            .record_quota_rejection(db, QuotaKind::Storage);
        return Err(RtDbError::quota_exceeded(format!(
            "import would put db '{db}' over the limit of {cap} bytes"
        )));
    }
    Ok(())
}

/// The plan was made before the body streamed: refuse a target whose schema
/// changed or which gained rows since.
async fn check_target_unchanged(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    push: &ImportPush,
) -> Result<(), RtDbError> {
    let stored: Option<serde_json::Value> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT value FROM \"{pg_schema_name}\".meta WHERE key = 'schema'"
    )))
    .fetch_optional(&mut **tx)
    .await?;
    let stored: Option<SchemaDef> =
        stored
            .map(serde_json::from_value)
            .transpose()
            .map_err(|err| {
                tracing::error!(error = %err, "failed to deserialize stored schema");
                RtDbError::internal("failed to read stored schema")
            })?;
    if stored != push.previous {
        return Err(RtDbError::conflict(
            "the database's schema changed during the import; retry the import",
        ));
    }
    let Some(previous) = &push.previous else {
        return Ok(());
    };
    for table_name in previous.tables.keys() {
        let has_rows: bool = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT EXISTS(SELECT 1 FROM \"{pg_schema_name}\".\"{}\")",
            pg_table(table_name)
        )))
        .fetch_one(&mut **tx)
        .await?;
        if has_rows {
            return Err(RtDbError::conflict(
                "documents were written to the database during the import; \
                 import into an empty database",
            ));
        }
    }
    Ok(())
}

/// One `doc` line, checked against the snapshot's schema.
fn parse_doc_line(
    line: &[u8],
    line_no: u64,
    schema: &SchemaDef,
) -> Result<SnapshotLine, RtDbError> {
    let parsed: SnapshotLine =
        serde_json::from_slice(line).map_err(|err| invalid_line(line_no, &err))?;
    let SnapshotLine::Doc {
        table, deleted_at, ..
    } = &parsed
    else {
        return Err(RtDbError::bad_request("schema line must be the first line"));
    };
    if !schema.table(table)?.soft_delete && deleted_at.is_some() {
        return Err(RtDbError::bad_request(format!(
            "deletedAt on table '{table}', which is not softDelete"
        )));
    }
    Ok(parsed)
}

/// Inserts the staged documents in line order and stamps the change feed.
async fn replay_documents(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    applied: &SchemaDef,
    quotas: &ImportQuotas,
) -> Result<(), RtDbError> {
    let pg_schema_name = pg_schema(db);
    let mut stamps = crate::txn::WriteSet::default();
    let mut stamp_rows: usize = 0;
    let mut stamp_bytes: usize = 0;
    let mut after: i64 = 0;
    loop {
        // At most one batch of lines, cut short by size.
        let lines: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT line, body FROM ( \
                 SELECT line, body, \
                        sum(octet_length(body)) OVER (ORDER BY line) - octet_length(body) AS before \
                 FROM (SELECT line, body FROM rtdb_import_staging \
                       WHERE line > $1 ORDER BY line LIMIT $2) batch \
             ) sized WHERE before < $3 ORDER BY line",
        )
        .bind(after)
        .bind(STAMP_FLUSH_ROWS as i64)
        .bind(STAMP_FLUSH_BYTES as i64)
        .fetch_all(&mut **tx)
        .await?;
        let Some((last, _)) = lines.last() else {
            break;
        };
        after = *last;
        for (line_no, line) in lines {
            let SnapshotLine::Doc {
                table,
                id,
                doc,
                created_at,
                version,
                deleted_at,
            } = parse_doc_line(&line, line_no as u64, applied)?
            else {
                return Err(RtDbError::internal("staged line is not a document"));
            };
            let table_def = applied.table(&table)?;
            insert_snapshot_row(
                tx,
                &pg_schema_name,
                table_def,
                &table,
                &id,
                &doc,
                created_at,
                version,
            )
            .await?;
            if let Some(deleted_at) = deleted_at {
                // Restores the stamp without a version bump. A deleted row is
                // not announced as an insert on the change feed.
                let table_ident = pg_table(&table);
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE \"{pg_schema_name}\".\"{table_ident}\" SET \"deleted_at\" = to_timestamp($1::bigint / 1000.0::double precision) WHERE \"id\" = $2"
                )))
                .bind(deleted_at)
                .bind(&id)
                .execute(&mut **tx)
                .await?;
            } else {
                stamps.touch(&table, &id, crate::txn::OpKind::Insert);
                stamps.capture_doc(&table, &id, Some(None), Some(Some(&doc)), Some(created_at));
            }
            stamp_rows += 1;
            stamp_bytes += line.len();
            if stamp_rows >= STAMP_FLUSH_ROWS || stamp_bytes >= STAMP_FLUSH_BYTES {
                // Measured again at every stamp boundary, so an import headed
                // over the storage cap is cut off within one batch.
                check_import_storage(tx, db, quotas).await?;
                crate::change_log::append(tx, &pg_schema_name, applied, &stamps).await?;
                stamps = crate::txn::WriteSet::default();
                stamp_rows = 0;
                stamp_bytes = 0;
            }
        }
    }
    if stamp_rows > 0 {
        crate::change_log::append(tx, &pg_schema_name, applied, &stamps).await?;
    }
    Ok(())
}

/// Takes the quiesce key shared without ever queueing for it. The import
/// already holds row and table locks here, and a committer write takes the key
/// first and those locks second, so waiting would deadlock. The retries ride
/// out the short exclusive hold of a scheduler or workflow claim.
async fn lock_quiesce_for_commit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    generation: i64,
) -> Result<(), RtDbError> {
    for _ in 0..KEY_ATTEMPTS {
        crate::db::ensure_quiesce_generation(tx, db, generation).await?;
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared($1)")
            .bind(crate::db::quiesce_key(db))
            .fetch_one(&mut **tx)
            .await?;
        if locked {
            return crate::db::ensure_quiesce_generation(tx, db, generation).await;
        }
        tokio::time::sleep(KEY_RETRY).await;
    }
    Err(RtDbError::conflict("database is busy; retry the import"))
}

const KEY_ATTEMPTS: u32 = 40;
const KEY_RETRY: Duration = Duration::from_millis(50);

/// Storage half of an import's quotas: the target's measured size including
/// the rows written so far, taken on the open import transaction so it sees
/// them. `Ok(None)` when no storage cap is set, else the measured size; over
/// the cap is a `QUOTA_EXCEEDED` that rolls the import back.
async fn check_import_storage(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    quotas: &ImportQuotas,
) -> Result<Option<u64>, RtDbError> {
    let cap = quotas.max_storage_bytes_per_db;
    if cap == 0 {
        return Ok(None);
    }
    let usage = UsageCache::measure_in(tx, db).await?;
    if usage >= cap {
        quotas
            .metrics
            .record_quota_rejection(db, QuotaKind::Storage);
        return Err(RtDbError::quota_exceeded(format!(
            "import would put db '{db}' at {usage} bytes, over the limit of {cap}"
        )));
    }
    Ok(Some(usage))
}

/// `true` when a line is empty or all-ASCII-whitespace — the buffered path's
/// `line.trim().is_empty()` skip rule, applied in the shared core so both wire
/// paths filter identically.
fn is_blank(line: &[u8]) -> bool {
    line.iter().all(|b| b.is_ascii_whitespace())
}

/// Loads a snapshot produced by `export_database` into `db` through the shared
/// line-reader core ([`import_lines`]). The first non-blank line must be a
/// `schema` line, applied as a push is; every following `doc` line is
/// inserted with its original id, `doc`, `createdAt`, and `version` preserved
/// exactly via `txn::insert_snapshot_row`. Blank lines are skipped. Malformed
/// JSON or a doc line before the schema line is a `BadRequest`; a doc naming a
/// table absent from the schema is a `NotFound`. Returns the applied schema so
/// the caller can refresh its schema cache.
pub async fn import_database(
    pool: &PgPool,
    db: &str,
    jsonl: &str,
    quotas: &ImportQuotas,
) -> Result<SchemaDef, RtDbError> {
    validate_db_name(db)?;
    // Feed bounded byte chunks (NOT `str::lines()` items — the reader splits on
    // `'\n'` bytes, and terminator-less items would concatenate into one line).
    let mut reader = jsonl_lines(futures::stream::iter(
        jsonl
            .as_bytes()
            .chunks(64 * 1024)
            .map(Ok::<_, std::convert::Infallible>),
    ));
    import_lines(pool, db, &mut reader, quotas).await
}
