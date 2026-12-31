//! Transaction admission — every check `execute_txn_with_side` runs before
//! the step loop (QA-001). Three seams, in execution order:
//!
//! 1. [`validate_static_admission`] — pure, no I/O: db-name validation, the
//!    recursive step cap, the by-query step-count cap, and the aggregate
//!    affected-document budget (SEC-104). An over-cap txn never opens a
//!    transaction.
//! 2. [`check_quiesce_admission`] — the pre-transaction quiesce fence;
//!    captures the quiesce generation the write is admitted under.
//! 3. [`run_mutate_preamble`] — inside the write transaction: advisory-lock
//!    and admission-epoch acquisition, then the ENH-048 combined
//!    `set_config` preamble (statement timeout, read-only freeze, quiesce
//!    generation, idempotency-cache lookup — all in the BEGIN →
//!    first-statement round trip the turn already paid). Returns the
//!    [`TxnAdmission`] verdict.

use sqlx::{PgConnection, PgPool};

use crate::db::{now_ms, quiesce_key};
use crate::dsl::{Step, Transaction};
use crate::error::RtDbError;

use super::{
    MAX_AFFECTED_ROWS_PER_TXN, MAX_BY_QUERY_STEPS_PER_TXN, MAX_IDEMPOTENCY_KEY_BYTES, MAX_STEPS,
    MutatePreamble, STATEMENT_TIMEOUT_MS, count_steps, worst_case_affected,
};

/// The admission verdict for one write turn (QA-001). `execute_txn_with_side`
/// matches it right after [`run_mutate_preamble`]: `Replay` returns the
/// stored outcome, `ReadOnly` surfaces `READ_ONLY`, `Admitted` falls through
/// to the step loop. On both non-`Admitted` arms the caller must
/// `tx.rollback()` before returning — the caller owns the transaction, so the
/// rollback stays with the ownership; nothing commits on any rejected path.
pub(crate) enum TxnAdmission {
    /// Idempotency-cache hit: a previous execution already committed under
    /// this key. Replay these stored results verbatim instead of executing.
    Replay(Vec<serde_json::Value>),
    /// IMP-004: the key is live under a DIFFERENT payload fingerprint.
    /// Answering with the stored result would replay the wrong mutation.
    Mismatch,
    /// Fenced off: read-only freeze, quiesce, or a quiesce-generation change
    /// behind the admission's back. Surface `READ_ONLY`.
    ReadOnly,
    /// The guest's session now names another user. Surface `OVERLOADED`, so
    /// the client retries under the account it has now.
    SessionMoved,
    /// Every admission check passed; the transaction is live and the step
    /// loop may execute. Carries no payload: the quiesce generation the
    /// write was admitted under is consumed *inside*
    /// [`run_mutate_preamble`] (a mismatch converts to `ReadOnly`), so
    /// nothing downstream of admission reads it.
    Admitted,
}

/// RT-058: rejects a caller idempotency key longer than
/// [`MAX_IDEMPOTENCY_KEY_BYTES`] as a client error. Every transport reaches
/// the committer's mutate arm, which calls this before the key is scoped,
/// hashed, or bound into the dedup table.
pub(crate) fn validate_idempotency_key(key: &str) -> Result<(), RtDbError> {
    if key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        return Err(RtDbError::bad_request(format!(
            "idempotencyKey exceeds the maximum of {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
        )));
    }
    Ok(())
}

/// The pure pre-transaction admission guards: database-name validation, the
/// recursive step cap ([`MAX_STEPS`]), the by-query step-count cap, and the
/// aggregate affected-document budget (both SEC-104). No I/O — checked
/// before the transaction opens so an over-cap txn never begins, let alone
/// partially commits.
pub(crate) fn validate_static_admission(txn: &Transaction, db: &str) -> Result<(), RtDbError> {
    crate::db::validate_db_name(db)?;

    if count_steps(txn) > MAX_STEPS {
        return Err(RtDbError::bad_request(format!(
            "transaction exceeds maximum of {MAX_STEPS} steps  \
        (counted recursively, including scheduled txns)"
        )));
    }

    // SEC-104: compose the per-step caps into an aggregate affected-document
    // budget and a by-query step-count cap, both checked BEFORE any step
    // executes so an over-cap txn commits nothing. Commit 82650c2 introduced
    // by-query steps AND raised MAX_STEPS in the same change; without these
    // composite caps the worst-case committer turn was ~1,000,000 rows — a
    // single `/api/mutate` could stall the single-writer for a database and
    // starve every other writer/subscription on it. The by-query step cap is
    // the sharp bound; the affected-row budget is the blast-radius bound.
    let by_query_steps = txn
        .steps
        .iter()
        .filter(|s| {
            matches!(
                s,
                Step::PatchByQuery { .. } | Step::DeleteByQuery { .. } | Step::ExpectNoMatch { .. }
            )
        })
        .count();
    if by_query_steps > MAX_BY_QUERY_STEPS_PER_TXN {
        return Err(RtDbError::bad_request(format!(
            "transaction has {by_query_steps} by-query steps,  \
        exceeding the limit of {MAX_BY_QUERY_STEPS_PER_TXN}"
        )));
    }
    let worst = worst_case_affected(txn);
    if worst > MAX_AFFECTED_ROWS_PER_TXN {
        return Err(RtDbError::bad_request(format!(
            "transaction could affect up to {worst} documents,  \
        exceeding the limit of {MAX_AFFECTED_ROWS_PER_TXN}"
        )));
    }
    Ok(())
}

/// The pre-transaction quiesce admission fence (the cutover barrier). A
/// quiesced database rejects the write with `READ_ONLY` before a transaction
/// opens; an open one returns the quiesce generation the write is admitted
/// under — [`run_mutate_preamble`] re-checks that generation inside the
/// transaction and rejects if it moved behind the admission's back.
/// `check_quiesce = false` (no fence requested) yields `None`.
pub(crate) async fn check_quiesce_admission(
    pool: &PgPool,
    db: &str,
    check_quiesce: bool,
) -> Result<Option<i64>, RtDbError> {
    if !check_quiesce {
        return Ok(None);
    }
    let (quiesced, generation) = crate::db::quiesce_admission(pool, db).await?;
    if quiesced {
        return Err(RtDbError::read_only());
    }
    Ok(Some(generation))
}

/// Longest a write transaction may sit between statements.
const IDLE_IN_TXN_TIMEOUT_MS: u64 = 30_000;

/// How long a write outside the committer's mutate path waits for the
/// per-database quiesce key before answering `CONFLICT`.
const FENCE_LOCK_TIMEOUT: &str = "10s";

/// `READ_ONLY` when `db` is quiesced, otherwise the generation to fence at.
pub(crate) async fn admit_unquiesced(pool: &sqlx::PgPool, db: &str) -> Result<i64, RtDbError> {
    let (quiesced, generation) = crate::db::quiesce_admission(pool, db).await?;
    if quiesced {
        return Err(RtDbError::read_only());
    }
    Ok(generation)
}

/// A transaction that no quiesce can land inside. Take it before any row lock,
/// and run every statement of the change on it.
pub(crate) async fn begin_quiesce_fenced(
    pool: &sqlx::PgPool,
    db: &str,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, RtDbError> {
    let generation = admit_unquiesced(pool, db).await?;
    let mut tx = pool.begin().await?;
    lock_quiesce_fenced(&mut tx, db, generation, true).await?;
    Ok(tx)
}

/// Fences a transaction against quiesce: takes the per-database quiesce key
/// for the rest of the transaction (`shared` for writers that may overlap) and
/// rejects with `READ_ONLY` unless the database is open at `generation`.
///
/// A quiesce holds the key for as long as the database stays frozen, so the
/// flag is checked before the wait as well as after it, and the wait is
/// bounded for the window between the two.
pub(crate) async fn lock_quiesce_fenced(
    conn: &mut PgConnection,
    db: &str,
    generation: i64,
    shared: bool,
) -> Result<(), RtDbError> {
    crate::db::ensure_quiesce_generation(conn, db, generation).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET LOCAL lock_timeout = '{FENCE_LOCK_TIMEOUT}'"
    )))
    .execute(&mut *conn)
    .await?;
    let lock = if shared {
        "SELECT pg_advisory_xact_lock_shared($1)"
    } else {
        "SELECT pg_advisory_xact_lock($1)"
    };
    sqlx::query(lock)
        .bind(quiesce_key(db))
        .execute(&mut *conn)
        .await
        .map_err(|err| {
            let timed_out = err
                .as_database_error()
                .and_then(|d| d.code())
                .is_some_and(|c| c == "55P03");
            if timed_out {
                RtDbError::conflict("database is busy; retry")
            } else {
                RtDbError::from(err)
            }
        })?;
    sqlx::query("SET LOCAL lock_timeout = DEFAULT")
        .execute(&mut *conn)
        .await?;
    crate::db::ensure_quiesce_generation(conn, db, generation).await
}

/// The in-transaction preamble: takes the per-database advisory xact lock,
/// fences on the transport's admission epoch, and runs the first statement —
/// which (combined branch) answers the statement-timeout `set_config`, the
/// read-only freeze flag, the quiesce state, and the idempotency-cache
/// lookup in the single BEGIN → first-statement round trip the turn already
/// paid (ENH-048). See [`TxnAdmission`] for the verdict semantics.
pub(crate) async fn run_mutate_preamble(
    tx: &mut PgConnection,
    db: &str,
    pg_schema_name: &str,
    preamble: MutatePreamble<'_>,
    admission_generation: Option<i64>,
    payload_hash: Option<&str>,
) -> Result<TxnAdmission, RtDbError> {
    // The idle timeout ends a backend whose server stopped talking to it, which
    // otherwise keeps the quiesce key and blocks every later write.
    sqlx::query(
        "SELECT set_config('idle_in_transaction_session_timeout', $2, true), \
         pg_advisory_xact_lock($1)",
    )
    .bind(quiesce_key(db))
    .bind(IDLE_IN_TXN_TIMEOUT_MS.to_string())
    .execute(&mut *tx)
    .await?;
    if let Some(epoch) = preamble.admission_epoch {
        crate::db::ensure_admission_epoch(tx, db, epoch).await?;
    }
    // SEC-104: bound every statement in this committer turn. A pathological
    // scan (e.g. a filter over an unindexed field that escapes the row budget)
    // aborts this transaction rather than stalling the single-writer for the
    // whole database. `set_config(..., true)` has the same transaction scope as
    // `SET LOCAL` — it reverts on commit/rollback, never leaking to other pool
    // users. The value is a const, never user input.
    //
    // ENH-048: the freeze flag and the idempotency lookup ride this first
    // statement instead of costing separate pre-transaction round trips.
    // Ordering is the documented ruling: a cached result is an idempotent
    // replay (rollback, return the cached results) BEFORE the freeze check;
    // only a non-replayed write sees `READ_ONLY`. Both paths roll back —
    // nothing commits. System arms (`check_freeze = false`, no key) fall
    // back to the plain set_config so the combined query is not wasted on
    // subselects they would ignore.
    if preamble.idem_key.is_none() && !preamble.check_freeze && admission_generation.is_none() {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL statement_timeout = {STATEMENT_TIMEOUT_MS}"
        )))
        .execute(&mut *tx)
        .await?;
        return Ok(TxnAdmission::Admitted);
    }
    let combined = format!(
        "SELECT set_config('statement_timeout', $1, true), \
         COALESCE((SELECT read_only FROM rtdb_auth.databases WHERE name = $2), FALSE), \
         COALESCE((SELECT quiesced FROM rtdb_auth.databases WHERE name = $2), FALSE), \
         COALESCE((SELECT quiesce_generation FROM rtdb_auth.databases WHERE name = $2), 0), \
         (SELECT result FROM \"{pg_schema_name}\".mutation_cache_v2 \
          WHERE mut_id = $3 AND expires_at > $4), \
         (SELECT payload_hash FROM \"{pg_schema_name}\".mutation_cache_v2 \
          WHERE mut_id = $3 AND expires_at > $4), \
         (SELECT user_id FROM rtdb_auth.sessions WHERE token_hash = $5)"
    );
    let row: (
        String,
        bool,
        bool,
        i64,
        Option<serde_json::Value>,
        Option<String>,
        Option<String>,
    ) = sqlx::query_as(sqlx::AssertSqlSafe(combined))
        .bind(STATEMENT_TIMEOUT_MS.to_string())
        .bind(db)
        .bind(preamble.idem_key)
        .bind(now_ms())
        .bind(preamble.guest.map(|guest| guest.session_hash))
        .fetch_one(&mut *tx)
        .await?;
    if let Some(value) = row.4 {
        // IMP-004: a stored fingerprint that differs from this request's
        // means the key is live under a DIFFERENT payload — mismatch, never
        // replay. A stored NULL predates the fingerprint column and keeps
        // the pre-upgrade replay semantics.
        if let Some(expected) = payload_hash {
            let stored = row.5.as_deref();
            if stored.is_some() && stored != Some(expected) {
                return Ok(TxnAdmission::Mismatch);
            }
        }
        let results: Vec<serde_json::Value> = serde_json::from_value(value).map_err(|err| {
            tracing::error!(error = %err, db, "failed to deserialize cached mutation result");
            RtDbError::internal("failed to read cached mutation result")
        })?;
        return Ok(TxnAdmission::Replay(results));
    }
    // A missing session row is left to the transport's own liveness check.
    let session_moved = preamble
        .guest
        .zip(row.6)
        .is_some_and(|(guest, user_id)| user_id != guest.user_id);
    if session_moved {
        return Ok(TxnAdmission::SessionMoved);
    }
    // The freeze exemption is client-plane only (ENH-048): system
    // arms (`check_freeze = false`) ignore `read_only` exactly as
    // they did when this branch was reserved for client arms. The
    // quiesce fence is the cutover barrier and stops system writes
    // too, as does any generation change behind the admission's back.
    let frozen_client_write = row.1 && preamble.check_freeze;
    if frozen_client_write
        || row.2
        || admission_generation.is_some_and(|generation| row.3 != generation)
    {
        return Ok(TxnAdmission::ReadOnly);
    }
    Ok(TxnAdmission::Admitted)
}
