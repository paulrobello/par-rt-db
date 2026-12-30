//! Per-database durable workflow store (FM-29). A run is a row: a
//! `WorkflowSpec` snapshot plus the state machine counters (`current_step`,
//! `attempts`, `sleep_until`, `step_outcomes`). The scheduler claims due rows
//! and the COMMITTER advances them (`handle_workflow_advance`) — this module
//! never executes steps. Mirrors `scheduler.rs` structure.
//! Spec: docs/superpowers/specs/2026-08-15-workflows-design.md

use crate::db::{new_id, now_ms, validate_db_name};
use crate::ddl::{ensure_module_table, pg_schema};
use crate::error::RtDbError;
use crate::protocol::{
    StepOutcome, StepRetry, WorkflowInfo, WorkflowInfoFull, WorkflowSpec, WorkflowStatus,
};
use crate::txn::{MAX_STEPS, count_steps};
use sqlx::{AssertSqlSafe, PgConnection, PgPool};

/// Max steps in one workflow spec (spec: bounds).
pub const MAX_WORKFLOW_STEPS: usize = 64;

/// Submit-time validation: 1..=MAX_WORKFLOW_STEPS steps, retry fields in
/// bounds, and the recursive step count summed across every step's txn
/// within `txn::MAX_STEPS` (the FM-28 counter — bounds body size and the
/// nesting bomb).
pub fn validate_spec(spec: &WorkflowSpec) -> Result<(), RtDbError> {
    if spec.steps.is_empty() {
        return Err(RtDbError::bad_request(
            "workflow must have at least one step",
        ));
    }
    if spec.steps.len() > MAX_WORKFLOW_STEPS {
        return Err(RtDbError::bad_request(format!(
            "workflow exceeds {MAX_WORKFLOW_STEPS} steps"
        )));
    }
    for (i, step) in spec.steps.iter().enumerate() {
        match (&step.txn, &step.await_signal) {
            (Some(_), Some(_)) | (None, None) => {
                return Err(RtDbError::bad_request(format!(
                    "steps[{i}] must carry exactly one of txn or awaitSignal"
                )));
            }
            (Some(_), None) => {}
            (None, Some(sig)) => {
                if sig.name.is_empty() || sig.name.len() > 256 {
                    return Err(RtDbError::bad_request(format!(
                        "steps[{i}].awaitSignal.name must be 1..=256 chars"
                    )));
                }
                if sig.timeout_ms == Some(0) {
                    return Err(RtDbError::bad_request(format!(
                        "steps[{i}].awaitSignal.timeoutMs must be > 0"
                    )));
                }
            }
        }
        if let Some(r) = &step.retry {
            if r.max_attempts == 0 {
                return Err(RtDbError::bad_request(format!(
                    "steps[{i}].retry.maxAttempts must be >= 1"
                )));
            }
            if r.initial_retry_ms == 0 || r.max_retry_ms < r.initial_retry_ms {
                return Err(RtDbError::bad_request(format!(
                    "steps[{i}].retry requires initialRetryMs > 0 and maxRetryMs >= initialRetryMs"
                )));
            }
        }
    }
    let total: usize = spec
        .steps
        .iter()
        .map(|s| s.txn.as_ref().map_or(0, count_steps))
        .sum();
    if total > MAX_STEPS {
        return Err(RtDbError::bad_request(format!(
            "workflow recursive step count {total} exceeds MAX_STEPS {MAX_STEPS}"
        )));
    }
    Ok(())
}

/// Backoff before attempt `attempts + 1` (i.e. after `attempts` failures):
/// `min(initial * 2^(attempts-1), max)`, saturating. `attempts` is always
/// >= 1 at call sites; `saturating_sub` keeps a 0 from panicking in debug.
pub fn backoff_ms(retry: &StepRetry, attempts: u32) -> u64 {
    let shift = attempts.saturating_sub(1).min(32);
    retry
        .initial_retry_ms
        .saturating_mul(1u64 << shift)
        .min(retry.max_retry_ms)
}

/// A row claimed for advancement by `claim_due`. The scheduler hands the full
/// payload to the committer so the committer never has to re-read the row.
#[derive(Debug, Clone)]
pub struct WorkflowRow {
    pub id: String,
    pub name: String,
    pub status: WorkflowStatus,
    pub spec: WorkflowSpec,
    pub current_step: u32,
    pub attempts: u32,
    pub sleep_until: i64,
    /// awaitSignal side-table columns (`None` on rows never parked). Set on
    /// a claim = the wait timed out (delivery flips to `pending` first), so
    /// the advancer reads them to classify the wake.
    pub wait_name: Option<String>,
    pub waited_since: Option<i64>,
    pub signal_payload: Option<serde_json::Value>,
    /// SEC-001: the enqueuing user, when a `User` started the run; `None`
    /// (system/machine) advances with no user identity.
    pub enqueuer: Option<crate::auth::EnqueuerIdentity>,
    /// The machine token that started the run, re-checked before each step.
    /// `None` for user and admin starts, and for runs stored before the id was
    /// recorded.
    pub enqueuer_token: Option<String>,
}

/// Request-path cold guard: single-flight once per database and pool after success.
/// Startup paths keep using the uncached ensure for table self-healing.
pub async fn ensure_table_cached(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    crate::ddl::ensure_side_table(crate::ddl::SideTableGuard::Workflows, pool, db).await
}

/// `CREATE TABLE IF NOT EXISTS` for databases that predate this feature.
/// Mirrors `scheduler::ensure_table`; called once at scheduler startup
/// (`run_scheduler`), alongside the `scheduled_txns` ensure.
pub async fn ensure_table(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    let schema = pg_schema(db);
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE TABLE IF NOT EXISTS \"{schema}\".workflows (
            id            text PRIMARY KEY,
            name          text NOT NULL,
            status        text NOT NULL,
            spec          jsonb NOT NULL,
            current_step  int  NOT NULL DEFAULT 0,
            attempts      int  NOT NULL DEFAULT 0,
            sleep_until   bigint NOT NULL,
            step_outcomes jsonb NOT NULL DEFAULT '[]',
            last_error    text,
            created_at    bigint NOT NULL,
            updated_at    bigint NOT NULL,
            started_at    bigint,
            finished_at   bigint
        )"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE INDEX IF NOT EXISTS \"{schema}_workflows_due_idx\"
         ON \"{schema}\".workflows (status, sleep_until)"
        ),
    )
    .await?;
    // Lazy upgrade for databases that predate awaitSignal (CREATE TABLE IF
    // NOT EXISTS does not touch an existing table).
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".workflows
            ADD COLUMN IF NOT EXISTS wait_name text,
            ADD COLUMN IF NOT EXISTS waited_since bigint,
            ADD COLUMN IF NOT EXISTS signal_payload jsonb"
        ),
    )
    .await?;
    // SEC-001 (2026-10-01): the enqueuing user's durable identity. NULL = a
    // system or machine enqueue, which advances with no user identity.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".workflows
            ADD COLUMN IF NOT EXISTS enqueuer jsonb"
        ),
    )
    .await?;
    // The machine token that started the run, for the advance arm's live
    // re-check (IMP-050).
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".workflows
            ADD COLUMN IF NOT EXISTS enqueuer_token text"
        ),
    )
    .await?;
    Ok(())
}

/// Connection-bound variant of [`insert`] — runs on an OPEN sqlx transaction
/// so a `Step` that starts a workflow (FM-29) enqueues its row atomically
/// with the caller's document writes: the row becomes visible exactly at
/// `tx.commit()` and rolls back with it.
pub(crate) async fn insert_on(
    conn: &mut PgConnection,
    db: &str,
    spec: &WorkflowSpec,
    sleep_until: i64,
    enqueuer: Option<&crate::auth::EnqueuerIdentity>,
    enqueuer_token: Option<&str>,
) -> Result<String, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let id = new_id();
    let now = now_ms();
    let spec_json = serde_json::to_value(spec).map_err(|err| {
        tracing::error!(error = %err, db, "failed to serialize workflow spec");
        RtDbError::internal("failed to start workflow")
    })?;
    let enqueuer_json = match enqueuer {
        Some(e) => serde_json::to_value(e).map_err(|err| {
            tracing::error!(error = %err, db, "failed to serialize workflow enqueuer");
            RtDbError::internal("failed to start workflow")
        })?,
        None => serde_json::Value::Null,
    };
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".workflows
            (id, name, status, spec, sleep_until, created_at, updated_at, enqueuer,
             enqueuer_token)
         VALUES ($1, $2, 'pending', $3, $4, $5, $5, $6, $7)"
    )))
    .bind(&id)
    .bind(&spec.name)
    .bind(&spec_json)
    .bind(sleep_until)
    .bind(now)
    .bind(enqueuer_json)
    .bind(enqueuer_token)
    .execute(&mut *conn)
    .await?;
    Ok(id)
}

/// Start a run on the pool (WS/HTTP/admin surfaces). The first step's
/// `sleepBeforeMs` becomes the initial advance gate.
pub async fn insert(
    pool: &PgPool,
    db: &str,
    spec: &WorkflowSpec,
    enqueuer: Option<&crate::auth::EnqueuerIdentity>,
) -> Result<String, RtDbError> {
    insert_as(pool, db, spec, enqueuer, None).await
}

/// [`insert`] for a run a machine token started.
async fn insert_as(
    pool: &PgPool,
    db: &str,
    spec: &WorkflowSpec,
    enqueuer: Option<&crate::auth::EnqueuerIdentity>,
    enqueuer_token: Option<&str>,
) -> Result<String, RtDbError> {
    // Clamp before the u64→i64 cast: a serde-accepted u64 above i64::MAX
    // would wrap negative ⇒ an instantly-due gate.
    let sleep_ms = spec
        .steps
        .first()
        .and_then(|s| s.sleep_before_ms)
        .unwrap_or(0)
        .min(i64::MAX as u64) as i64;
    let gate = now_ms().saturating_add(sleep_ms);
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let id = insert_on(&mut tx, db, spec, gate, enqueuer, enqueuer_token).await?;
    tx.commit().await?;
    Ok(id)
}

/// Whether the start surface enforces the per-db read-only freeze. Mirrors
/// [`crate::scheduler::FreezePolicy`]; shared semantics, separate enums so
/// each store stays self-contained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreezePolicy {
    Enforce,
    Skip,
}

/// The ONE start path for workflow runs (ARC-006): every surface — HTTP, WS,
/// and admin — funnels through here so the gate ordering and the SEC-001
/// enqueuer capture cannot drift between transports. Gate-for-gate mirror of
/// [`crate::scheduler::enqueue`] (same ordering rationale documented there);
/// the spec validation and the recursive FM-29 table-allowlist check run
/// before the scheduler warm-up and the enqueuer-carrying insert.
pub async fn start(
    state: &crate::AppState,
    principal: Option<&crate::auth::Principal>,
    db: &str,
    spec: &WorkflowSpec,
    freeze: FreezePolicy,
) -> Result<String, RtDbError> {
    if principal.is_some_and(crate::auth::Principal::is_read_only) {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    // PA-008: workflow steps fire as bypass — starting a run would hand an
    // owner-scoped token a way out of its boundary. Refuse outright (the same
    // rule `scheduler::enqueue` applies to scheduled txns).
    // Read live: an open WebSocket's principal predates a token PATCH.
    let ctx = match principal {
        Some(principal) => crate::auth::principal_ctx_live(&state.pool, principal).await?,
        None => crate::auth::PrincipalCtx::bypass(),
    };
    crate::auth::refuse_owner_scope_control_flow(&ctx)?;
    if freeze == FreezePolicy::Enforce && crate::db::is_read_only(&state.pool, db).await? {
        return Err(RtDbError::read_only());
    }
    validate_spec(spec)?;
    crate::txn::authorize_spec_tables(&ctx, spec)?;
    crate::txn::authorize_deferred_spec_inserts(&ctx, &state.pool, &state.schemas, db, spec)
        .await?;
    reject_undeclared_tables(state, db, spec).await?;
    // Before the spawn, whose crash recovery rewrites claimed rows.
    crate::txn::admit_unquiesced(&state.pool, db).await?;
    // Steps fire from the per-db scheduler, which only exists once the per-db
    // tasks spawn — ensure that before insert or the run sits `pending`
    // forever on a cold db. The spawned scheduler's startup ensure is NOT
    // ordered against this insert, so ensure the table inline too or a
    // cold-db insert can lose the race and error once.
    state.realtime.committers.ensure_spawned(db).await?;
    ensure_table_cached(&state.pool, db).await?;
    insert_as(
        &state.pool,
        db,
        spec,
        principal
            .and_then(crate::auth::Principal::enqueuer)
            .as_ref(),
        ctx.token_id.as_deref(),
    )
    .await
}

/// Cancel guard chain shared by HTTP and WS (ARC-303): read-only-principal
/// rejection, the SEC-002 creator check ([`check_owner_of`]), the cold-db
/// table ensure, then [`cancel`]. Transport gates (bearer/`authorize`, the RPM
/// limiter) run before this at each surface. `false` for a missing or
/// already-terminal run (a no-op, not an error).
pub async fn cancel_guarded(
    state: &crate::AppState,
    principal: &crate::auth::Principal,
    db: &str,
    id: &str,
) -> Result<bool, RtDbError> {
    if principal.is_read_only() {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    // SEC-002: only the creator may cancel a run.
    check_owner_of(&state.pool, db, id, principal).await?;
    // Cold-db guard (the table is ensured only at scheduler startup): ensure
    // inline so cancel on a db with no spawned tasks is a clean `false`.
    ensure_table_cached(&state.pool, db).await?;
    cancel(&state.pool, db, id).await
}

/// Signal guard chain shared by HTTP and WS (ARC-303): read-only-principal
/// rejection, the SEC-002 creator check, the per-db freeze gate, the cold-db
/// table ensure, then [`deliver_signal`] with its [`SignalDelivery`]
/// classification mapped onto typed errors (404 unknown run, 409 not waiting
/// or wrong signal name). `Ok(())` means delivered.
///
/// A signal injects the trigger for a frozen database's next document write,
/// so delivery is rejected under the per-db read-only freeze: a waiting run
/// stays parked at the signal boundary until unfreeze (retry then). Runs not
/// waiting on anything keep advancing via the exempt system arm.
pub async fn signal_guarded(
    state: &crate::AppState,
    principal: &crate::auth::Principal,
    db: &str,
    id: &str,
    name: &str,
    payload: Option<serde_json::Value>,
) -> Result<(), RtDbError> {
    if principal.is_read_only() {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    // SEC-002: only the creator may signal a run.
    check_owner_of(&state.pool, db, id, principal).await?;
    // RT-018: a table-scoped machine token may not drive a run whose steps
    // target tables outside its allowlist — the signal would cause
    // out-of-scope writes through the run's own principal. Same gate a
    // scoped creator faced at start. Unknown
    // id falls through to deliver_signal's 404; a spec that no longer
    // parses fails closed.
    // Token PATCH: the allowlist is read live (same freshness the WS
    // executor boundary gets), so an in-place scope update governs the very
    // next signal without a reconnect.
    let live_ctx = crate::auth::principal_ctx_live(&state.pool, principal).await?;
    // PA-008 (RT-311): an owner-scoped token is refused on signal — delivering
    // a signal releases a waiting run whose steps commit as bypass, the same
    // hazard that refuses start and cancel. This is the shared chokepoint for
    // both the HTTP handler and the WS `SignalWorkflow` arm, so the refusal
    // lives here (not only in the HTTP handler) and fires regardless of the
    // token's tables allowlist (a scoped token has tables=None).
    crate::auth::refuse_owner_scope_control_flow(&live_ctx)?;
    if let Some(tables) = live_ctx.tables.as_ref()
        && !tables.is_empty()
    {
        let schema = crate::ddl::pg_schema(db);
        let row: Option<(serde_json::Value,)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT spec FROM \"{schema}\".workflows WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&state.pool)
        .await?;
        if let Some((spec_json,)) = row {
            let spec: crate::protocol::WorkflowSpec =
                serde_json::from_value(spec_json).map_err(|err| {
                    tracing::error!(error = %err, db, %id, "failed to deserialize workflow spec");
                    RtDbError::internal("failed to read workflow spec")
                })?;
            crate::txn::authorize_spec_tables(&live_ctx, &spec)?;
            crate::txn::authorize_deferred_spec_inserts(
                &live_ctx,
                &state.pool,
                &state.schemas,
                db,
                &spec,
            )
            .await?;
        }
    }
    if crate::db::is_read_only(&state.pool, db).await? {
        return Err(RtDbError::read_only());
    }
    // Cold-db guard: ensure inline so a signal on a db with no spawned tasks
    // is a typed 404, not a 500.
    ensure_table_cached(&state.pool, db).await?;
    match deliver_signal(&state.pool, db, id, name, payload).await? {
        SignalDelivery::Delivered => Ok(()),
        SignalDelivery::NotFound => Err(RtDbError::not_found("unknown workflow")),
        SignalDelivery::NotWaiting => {
            Err(RtDbError::conflict("workflow is not waiting for a signal"))
        }
        SignalDelivery::NameMismatch { waiting_on } => Err(RtDbError::conflict(format!(
            "workflow waiting on '{waiting_on}', got '{name}'"
        ))),
    }
}

/// The shared list guard (ARC-303): cold-db table ensure, then the db's runs
/// (optional status filter, newest first, capped at 100), so a db with no
/// spawned tasks lists empty instead of erroring. Transport gates run before
/// this at each surface.
pub async fn list_guarded(
    state: &crate::AppState,
    db: &str,
    status: Option<&WorkflowStatus>,
) -> Result<Vec<WorkflowInfo>, RtDbError> {
    ensure_table_cached(&state.pool, db).await?;
    list(&state.pool, db, status, 100).await
}

/// Rejects at submit what `execute_txn` would only reject when the step fires,
/// with the same error `mutate` gives. A database with no schema pushed has no
/// tables to check against.
async fn reject_undeclared_tables(
    state: &crate::AppState,
    db: &str,
    spec: &WorkflowSpec,
) -> Result<(), RtDbError> {
    let schema = match state.schemas.get(&state.pool, db).await {
        Ok(schema) => schema,
        Err(err) if err.code == crate::error::ErrorCode::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    match spec
        .steps
        .iter()
        .filter_map(|step| step.txn.as_ref())
        .find_map(|txn| crate::scheduler::undeclared_table(&schema, txn))
    {
        Some(table) => Err(RtDbError::not_found(format!("table '{table}' not found"))),
        None => Ok(()),
    }
}

// Column order matches the RETURNING list in `claim_due`.
type ClaimRow = (
    String,
    String,
    serde_json::Value,
    i32,
    i32,
    i64,
    Option<String>,
    Option<i64>,
    Option<serde_json::Value>,
    Option<serde_json::Value>,
    Option<String>,
);

/// Atomically claims up to `batch` due rows: `pending`/`waiting` rows whose
/// `sleep_until <= now` → `running` (a claimed `waiting` row = the wait timed
/// out — a delivery flips the row to `pending` before it can be due).
/// `FOR UPDATE SKIP LOCKED` makes the claim safe even if a second claimer
/// ever exists (today there is exactly one scheduler poller per db).
pub async fn claim_due(
    pool: &PgPool,
    db: &str,
    now: i64,
    batch: i64,
) -> Result<Vec<WorkflowRow>, RtDbError> {
    let admission_epoch = crate::db::admission_epoch(pool).await?;
    claim_due_with_epoch(pool, db, now, batch, admission_epoch).await
}

pub async fn claim_due_with_epoch(
    pool: &PgPool,
    db: &str,
    now: i64,
    batch: i64,
    admission_epoch: i64,
) -> Result<Vec<WorkflowRow>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    // A quiesce holds the key until release, so refuse before waiting on it.
    let generation = crate::txn::admit_unquiesced(pool, db).await?;
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    crate::db::ensure_admission_epoch(&mut tx, db, admission_epoch).await?;
    let rows: Vec<ClaimRow> = sqlx::query_as(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
             SET status = 'running', started_at = COALESCE(started_at, $2), updated_at = $2
             WHERE id IN (
                 SELECT id FROM \"{schema}\".workflows
                 WHERE status IN ('pending', 'waiting') AND sleep_until <= $1
                 ORDER BY sleep_until LIMIT $3
                 FOR UPDATE SKIP LOCKED
             )
             RETURNING id, name, spec, current_step, attempts, sleep_until,
                       wait_name, waited_since, signal_payload, enqueuer, enqueuer_token"
    )))
    .bind(now)
    .bind(now)
    .bind(batch)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    rows.into_iter()
        .map(
            |(
                id,
                name,
                spec,
                current_step,
                attempts,
                sleep_until,
                wait_name,
                waited_since,
                signal_payload,
                enqueuer,
                enqueuer_token,
            )| {
                Ok(WorkflowRow {
                    id: id.clone(),
                    name,
                    status: WorkflowStatus::Running,
                    spec: serde_json::from_value(spec).map_err(deser_err(db, &id))?,
                    current_step: current_step.max(0) as u32,
                    attempts: attempts.max(0) as u32,
                    sleep_until,
                    wait_name,
                    waited_since,
                    signal_payload,
                    enqueuer: enqueuer
                        .filter(|v| !v.is_null())
                        .map(serde_json::from_value)
                        .transpose()
                        .map_err(deser_err(db, &id))?,
                    enqueuer_token,
                })
            },
        )
        .collect()
}

fn deser_err<'a>(db: &'a str, id: &'a str) -> impl Fn(serde_json::Error) -> RtDbError + 'a {
    move |err| {
        tracing::error!(error = %err, db, %id, "failed to deserialize workflow row");
        RtDbError::internal("failed to read workflow")
    }
}

/// Crash recovery: a `running` row was orphaned mid-advance — return it to
/// `pending` so the run re-advances (at-least-once, like the scheduler).
pub async fn reset_running(pool: &PgPool, db: &str) -> Result<u64, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let res = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows SET status = 'pending', updated_at = $1
         WHERE status = 'running'"
    )))
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Min `sleep_until` among `pending`/`waiting` rows, or `None` if nothing is
/// queued. `MIN` is SQL `NULL` when no rows match, which sqlx deserializes
/// as `None`.
pub async fn next_due(pool: &PgPool, db: &str) -> Result<Option<i64>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<(Option<i64>,)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT MIN(sleep_until) FROM \"{schema}\".workflows
         WHERE status IN ('pending', 'waiting')"
    )))
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(m,)| m))
}

/// Per-step-boundary write while the row stays `running` (the scheduler only
/// claims `pending`, so the committer's in-turn loop cannot be double-claimed).
/// The `status = 'running'` guard makes a cancel that lands mid-advance win
/// the race — the boundary write silently misses.
pub async fn record_step_success(
    pool: &PgPool,
    db: &str,
    id: &str,
    current_step: u32,
    outcome: &StepOutcome,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let outcome_json =
        serde_json::to_value(outcome).map_err(|_| RtDbError::internal("serialize outcome"))?;
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET current_step = $2, attempts = 0,
             step_outcomes = step_outcomes || $3::jsonb, updated_at = $4
         WHERE id = $1 AND status = 'running' AND current_step < $2"
    )))
    .bind(id)
    .bind(current_step as i32)
    .bind(&outcome_json)
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(())
}

/// Release a `running` row back to claimable with a future gate. The
/// `status = 'running'` guard makes a cancel that lands mid-advance win the
/// race — a cancelled row never resurrects as `pending`.
pub async fn set_pending(
    pool: &PgPool,
    db: &str,
    id: &str,
    sleep_until: i64,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET status = 'pending', sleep_until = $2, updated_at = $3
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(sleep_until)
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(())
}

/// Returns a claimed run to `pending` with its gate, step and attempts
/// untouched, for a step the quiesce fence refused.
pub(crate) async fn release_claimed(pool: &PgPool, db: &str, id: &str) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows SET status = 'pending', updated_at = $2 \
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(())
}

/// A failed attempt that has retries left: bump attempts, schedule the
/// backoff gate, release to `pending`. Does NOT append an outcome (retries
/// are carried by the attempts counters). The `status = 'running'` guard
/// makes a cancel that lands mid-advance win the race — a cancelled row
/// never resurrects as `pending`.
pub async fn schedule_retry(
    pool: &PgPool,
    db: &str,
    id: &str,
    attempts: u32,
    sleep_until: i64,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET status = 'pending', attempts = $2, sleep_until = $3, updated_at = $4
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(attempts as i32)
    .bind(sleep_until)
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(())
}

/// Serialized-size cap on a signal payload, enforced in `deliver_signal`
/// so every surface (HTTP body limit, WS frame, admin) gets the same bound.
pub const MAX_SIGNAL_PAYLOAD_BYTES: usize = 64 * 1024;

/// Nesting cap on a signal payload (arrays and objects). The outcome trail
/// stores the payload deeper than it arrives, so a payload near the JSON
/// decoder's recursion limit would leave the run unreadable.
pub const MAX_SIGNAL_PAYLOAD_DEPTH: usize = 100;

fn nests_deeper_than(value: &serde_json::Value, limit: usize) -> bool {
    let inner = |v| limit == 0 || nests_deeper_than(v, limit - 1);
    match value {
        serde_json::Value::Array(items) => limit == 0 || items.iter().any(inner),
        serde_json::Value::Object(map) => limit == 0 || map.values().any(inner),
        _ => false,
    }
}

/// Outcome of a delivery attempt — the classification the three surfaces
/// map onto typed errors (spec §Delivery).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalDelivery {
    Delivered,
    NotFound,
    NotWaiting,
    NameMismatch { waiting_on: String },
}

/// Park the run at an `awaitSignal` step: `waiting` + the signal name +
/// the timeout gate. `gate` is `i64::MAX` when the step omits `timeoutMs`
/// (never due — only a delivery or cancel wakes the run). `attempts` is
/// persisted so a timeout retry that re-parks keeps its count. The
/// `status = 'running'` guard makes a cancel that lands mid-advance win the
/// race: the UPDATE silently misses, and a cancelled row never resurrects
/// as `waiting`.
pub async fn park_waiting(
    pool: &PgPool,
    db: &str,
    id: &str,
    attempts: u32,
    name: &str,
    gate: i64,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
            SET status = 'waiting', attempts = $2, wait_name = $3,
                waited_since = $4, sleep_until = $5, signal_payload = NULL,
                updated_at = $4
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(attempts as i32)
    .bind(name)
    .bind(now_ms())
    .bind(gate)
    .execute(pool)
    .await?;
    Ok(())
}

/// Consume a delivered signal and write the step boundary in one UPDATE
/// (atomic consume + bookkeeping — spec §Semantics). Row stays `running`;
/// the `status = 'running'` guard keeps a mid-advance cancel final (the
/// boundary silently misses rather than outranking the cancel).
pub async fn record_signal_success(
    pool: &PgPool,
    db: &str,
    id: &str,
    next_step: u32,
    outcome: &StepOutcome,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let outcome_json = serde_json::to_value(outcome).map_err(|err| {
        tracing::error!(error = %err, db, "failed to serialize workflow step outcome");
        RtDbError::internal("failed to record workflow step")
    })?;
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
            SET current_step = $2, attempts = 0,
                step_outcomes = step_outcomes || $3::jsonb,
                wait_name = NULL, waited_since = NULL, signal_payload = NULL,
                updated_at = $4
         WHERE id = $1 AND status = 'running' AND current_step < $2"
    )))
    .bind(id)
    .bind(next_step as i32)
    .bind(&outcome_json)
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(())
}

/// Deliver a signal: latest-wins slot write + wake flip in one conditional
/// UPDATE. Matches a `waiting` row AND a `pending` row whose `wait_name`
/// survived an earlier delivery (latest-wins: every delivery while the wait
/// is unconsumed ACKs and overwrites the slot; an ordinary `pending` row has
/// `wait_name` NULL and never matches). Zero rows ⇒ re-read to classify
/// (spec §Delivery). Side-table only — the `workflows::cancel`-from-handlers
/// precedent. An omitted payload is delivered as JSON null so the slot is
/// always SET on a delivery — SQL NULL stays exclusively the no-signal state
/// (the committer's wake discriminator) — and the step outcome records
/// `signal: null`.
pub async fn deliver_signal(
    pool: &PgPool,
    db: &str,
    id: &str,
    name: &str,
    payload: Option<serde_json::Value>,
) -> Result<SignalDelivery, RtDbError> {
    validate_db_name(db)?;
    if let Some(p) = &payload {
        if nests_deeper_than(p, MAX_SIGNAL_PAYLOAD_DEPTH) {
            return Err(RtDbError::bad_request(format!(
                "signal payload is nested deeper than {MAX_SIGNAL_PAYLOAD_DEPTH} levels"
            )));
        }
        let size = serde_json::to_vec(p)
            .map_err(|err| {
                tracing::error!(error = %err, db, "failed to serialize signal payload");
                RtDbError::internal("failed to deliver signal")
            })?
            .len();
        if size > MAX_SIGNAL_PAYLOAD_BYTES {
            return Err(RtDbError::bad_request(format!(
                "signal payload exceeds {MAX_SIGNAL_PAYLOAD_BYTES} bytes"
            )));
        }
    }
    let schema = pg_schema(db);
    let now = now_ms();
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let res = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
            SET status = 'pending', sleep_until = $2, signal_payload = $3,
                updated_at = $2
         WHERE id = $1 AND status IN ('waiting', 'pending') AND wait_name = $4"
    )))
    .bind(id)
    .bind(now)
    .bind(payload.unwrap_or(serde_json::Value::Null))
    .bind(name)
    .execute(&mut *tx)
    .await?;
    if res.rows_affected() > 0 {
        tx.commit().await?;
        return Ok(SignalDelivery::Delivered);
    }
    let row: Option<(Option<String>, String)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT wait_name, status FROM \"{schema}\".workflows WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    match row {
        None => Ok(SignalDelivery::NotFound),
        Some((waiting_on, status)) if status == "waiting" => Ok(SignalDelivery::NameMismatch {
            waiting_on: waiting_on.unwrap_or_default(),
        }),
        Some(_) => Ok(SignalDelivery::NotWaiting),
    }
}

/// Terminal success. The `status = 'running'` guard makes a cancel that
/// lands mid-advance win the race — a cancelled row never flips to `success`.
pub async fn finalize_success(
    pool: &PgPool,
    db: &str,
    id: &str,
    outcome: &StepOutcome,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let outcome_json =
        serde_json::to_value(outcome).map_err(|_| RtDbError::internal("serialize outcome"))?;
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET status = 'success', attempts = 0, last_error = NULL,
             step_outcomes = step_outcomes || $2::jsonb, finished_at = $3, updated_at = $3,
             wait_name = NULL, waited_since = NULL, signal_payload = NULL
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(&outcome_json)
    .bind(now_ms())
    .execute(pool)
    .await?;
    Ok(())
}

/// Terminal failure: `status = failed` with the final attempt count (bound
/// from `outcome.attempts`, so `WorkflowInfo.attempts` matches the trail's
/// last entry — `schedule_retry` carried the pre-terminal value). The
/// `status = 'running'` guard makes a cancel that lands mid-advance win the
/// race — a cancelled row never flips to `failed`.
pub async fn mark_failed(
    pool: &PgPool,
    db: &str,
    id: &str,
    outcome: &StepOutcome,
    error: &str,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let outcome_json =
        serde_json::to_value(outcome).map_err(|_| RtDbError::internal("serialize outcome"))?;
    if let Err(e) = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET status = 'failed', last_error = $2, attempts = $5,
             step_outcomes = step_outcomes || $3::jsonb, finished_at = $4, updated_at = $4,
             wait_name = NULL, waited_since = NULL, signal_payload = NULL
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(error)
    .bind(&outcome_json)
    .bind(now_ms())
    .bind(outcome.attempts as i32)
    .execute(pool)
    .await
    {
        tracing::warn!(db = %db, id = %id, error = %e, "workflows mark_failed write failed");
        return Err(e.into());
    }
    Ok(())
}

/// SEC-002 ownership gate for workflow cancel and signal: only workers
/// (machine tokens), admins (who bypass this gate at the transport), or the
/// CREATOR may operate on a run. A `User` principal must match the row's
/// stored `enqueuer.user_id`; a `NULL` enqueuer (system or machine start) is
/// forbidden for users. Machine tokens keep today's behavior (no gate). A
/// missing row is `NOT_FOUND` (so a signal still gets its typed 404).
pub async fn check_owner_of(
    pool: &PgPool,
    db: &str,
    id: &str,
    principal: &crate::auth::Principal,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    match principal {
        crate::auth::Principal::Machine { .. } => Ok(()),
        crate::auth::Principal::User { user_id, .. } => {
            let schema = pg_schema(db);
            let row: Option<(Option<String>,)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT enqueuer->>'user_id' FROM \"{schema}\".workflows WHERE id = $1"
            )))
            .bind(id)
            .fetch_optional(pool)
            .await?;
            match row {
                None => Err(RtDbError::not_found(format!("workflow {id} not found"))),
                Some(enqueuer_uid) if enqueuer_uid.0.as_deref() == Some(user_id.as_str()) => Ok(()),
                Some(_) => Err(RtDbError::forbidden(
                    "only the run's creator may operate on it",
                )),
            }
        }
    }
}

/// Cancel: flip a non-terminal row to `cancelled`. Returns false for a
/// missing or already-terminal run. An in-flight `running` arm notices at
/// its next step boundary (`status_of`). Waiting rows are cancellable —
/// the wait columns drop with the flip (leave-`waiting` rule).
pub async fn cancel(pool: &PgPool, db: &str, id: &str) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let res = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET status = 'cancelled', finished_at = $2, updated_at = $2,
             wait_name = NULL, waited_since = NULL, signal_payload = NULL
         WHERE id = $1 AND status IN ('pending', 'running', 'waiting')"
    )))
    .bind(id)
    .bind(now_ms())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(res.rows_affected() > 0)
}

/// Connection-bound variant of [`cancel`] for `Step::CancelWorkflow` — the
/// UPDATE rides the caller's open sqlx transaction. Covers `waiting` rows
/// like [`cancel`] and clears the wait columns with the flip (the
/// leave-`waiting` rule).
pub(crate) async fn cancel_on(
    conn: &mut PgConnection,
    db: &str,
    id: &str,
) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let res = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".workflows
         SET status = 'cancelled', finished_at = $2, updated_at = $2,
             wait_name = NULL, waited_since = NULL, signal_payload = NULL
         WHERE id = $1 AND status IN ('pending', 'running', 'waiting')"
    )))
    .bind(id)
    .bind(now_ms())
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn status_of(
    pool: &PgPool,
    db: &str,
    id: &str,
) -> Result<Option<WorkflowStatus>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<(String,)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT status FROM \"{schema}\".workflows WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.map(|(s,)| parse_status(&s)).transpose()
}

fn parse_status(s: &str) -> Result<WorkflowStatus, RtDbError> {
    s.parse().map_err(|e| {
        tracing::error!(error = %e, status = s, "workflow status parse failed");
        RtDbError::internal("internal error")
    })
}

// Column order matches the SELECT lists in `list` and `get`.
type InfoRow = (
    String,         // id
    String,         // name
    String,         // status
    i32,            // current_step
    i32,            // step_count = jsonb_array_length(spec->'steps')
    i32,            // attempts
    Option<i64>,    // sleep_until
    Option<String>, // last_error
    Option<String>, // wait_name
    Option<i64>,    // waited_since
    i64,            // created_at
    i64,            // updated_at
    Option<i64>,    // started_at
    Option<i64>,    // finished_at
);

fn info_from_row(row: InfoRow) -> Result<WorkflowInfo, RtDbError> {
    let (
        id,
        name,
        status,
        current_step,
        step_count,
        attempts,
        sleep_until,
        last_error,
        wait_name,
        waited_since,
        created_at,
        updated_at,
        started_at,
        finished_at,
    ) = row;
    let status = parse_status(&status)?;
    // Projected only while `waiting` — terminal rows never leak stale wait
    // columns even if a leave-waiting op somehow missed (they NULL them).
    let waiting = status == WorkflowStatus::Waiting;
    Ok(WorkflowInfo {
        id,
        name,
        status,
        current_step: current_step.max(0) as u32,
        step_count: step_count.max(0) as u32,
        attempts: attempts.max(0) as u32,
        sleep_until,
        last_error,
        waiting_for: waiting.then_some(wait_name).flatten(),
        waited_since: waiting.then_some(waited_since).flatten(),
        created_at,
        updated_at,
        started_at,
        finished_at,
    })
}

pub async fn list(
    pool: &PgPool,
    db: &str,
    status: Option<&WorkflowStatus>,
    limit: u32,
) -> Result<Vec<WorkflowInfo>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let rows: Vec<InfoRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, name, status, current_step, jsonb_array_length(spec->'steps'), attempts,
                sleep_until, last_error, wait_name, waited_since,
                created_at, updated_at, started_at, finished_at
         FROM \"{schema}\".workflows
         WHERE ($1::text IS NULL OR status = $1)
         ORDER BY created_at DESC LIMIT $2"
    )))
    .bind(status.map(WorkflowStatus::as_wire_str))
    .bind(limit as i64)
    .fetch_all(pool)
    .await?;
    rows.into_iter().map(info_from_row).collect()
}

// Column order matches the SELECT list in `get`: `InfoRow`'s columns plus
// the trailing `step_outcomes`.
type FullRow = (
    String,
    String,
    String,
    i32,
    i32,
    i32,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<i64>,
    i64,
    i64,
    Option<i64>,
    Option<i64>,
    serde_json::Value,
);

/// Full row for `GET .../{id}` — the same columns as [`list`] plus the
/// outcome trail.
pub async fn get(pool: &PgPool, db: &str, id: &str) -> Result<Option<WorkflowInfoFull>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<FullRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, name, status, current_step, jsonb_array_length(spec->'steps'), attempts,
                sleep_until, last_error, wait_name, waited_since,
                created_at, updated_at, started_at, finished_at,
                step_outcomes
         FROM \"{schema}\".workflows WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.map(
        |(
            id,
            name,
            status,
            current_step,
            step_count,
            attempts,
            sleep_until,
            last_error,
            wait_name,
            waited_since,
            created_at,
            updated_at,
            started_at,
            finished_at,
            outcomes,
        )| {
            let step_outcomes =
                serde_json::from_value::<Vec<StepOutcome>>(outcomes).map_err(deser_err(db, &id))?;
            let info = info_from_row((
                id,
                name,
                status,
                current_step,
                step_count,
                attempts,
                sleep_until,
                last_error,
                wait_name,
                waited_since,
                created_at,
                updated_at,
                started_at,
                finished_at,
            ))?;
            Ok(WorkflowInfoFull {
                info,
                step_outcomes,
            })
        },
    )
    .transpose()
}

pub async fn delete(pool: &PgPool, db: &str, id: &str) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let res = sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".workflows WHERE id = $1"
    )))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(res.rows_affected() > 0)
}

/// Per-status counts for the admin metrics JSON (spec: per-db breakdown,
/// admin JSON only — never the Prometheus scrape).
pub async fn count_by_status(
    pool: &PgPool,
    db: &str,
) -> Result<Vec<(WorkflowStatus, i64)>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let rows: Vec<(String, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT status, COUNT(*) FROM \"{schema}\".workflows GROUP BY status"
    )))
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|(s, n)| Ok((parse_status(&s)?, n)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{StepRetry, WorkflowSpec, WorkflowStepSpec};
    use crate::txn::{Step, Transaction};

    fn spec_with(steps: Vec<WorkflowStepSpec>) -> WorkflowSpec {
        WorkflowSpec {
            name: "t".into(),
            steps,
        }
    }
    fn step_txn() -> WorkflowStepSpec {
        WorkflowStepSpec {
            txn: Some(Transaction {
                steps: vec![Step::Insert {
                    table: "t".into(),
                    doc: serde_json::Map::new(),
                }],
            }),
            await_signal: None,
            retry: None,
            sleep_before_ms: None,
        }
    }

    #[test]
    fn validate_rejects_empty_and_oversized() {
        assert!(validate_spec(&spec_with(vec![])).is_err());
        assert!(validate_spec(&spec_with((0..65).map(|_| step_txn()).collect())).is_err());
        assert!(validate_spec(&spec_with(vec![step_txn()])).is_ok());
    }

    #[test]
    fn validate_rejects_bad_retry_fields() {
        let mut s = step_txn();
        s.retry = Some(StepRetry {
            max_attempts: 0,
            initial_retry_ms: 100,
            max_retry_ms: 200,
        });
        assert!(validate_spec(&spec_with(vec![s])).is_err());
        let mut s = step_txn();
        s.retry = Some(StepRetry {
            max_attempts: 2,
            initial_retry_ms: 0,
            max_retry_ms: 200,
        });
        assert!(validate_spec(&spec_with(vec![s])).is_err());
        let mut s = step_txn();
        s.retry = Some(StepRetry {
            max_attempts: 2,
            initial_retry_ms: 500,
            max_retry_ms: 100,
        });
        assert!(validate_spec(&spec_with(vec![s])).is_err()); // max < initial
    }

    #[test]
    fn validate_enforces_recursive_step_budget() {
        let big = Transaction {
            steps: (0..600)
                .map(|_| Step::Insert {
                    table: "t".into(),
                    doc: serde_json::Map::new(),
                })
                .collect(),
        };
        let s1 = WorkflowStepSpec {
            txn: Some(big.clone()),
            await_signal: None,
            retry: None,
            sleep_before_ms: None,
        };
        let s2 = WorkflowStepSpec {
            txn: Some(big),
            await_signal: None,
            retry: None,
            sleep_before_ms: None,
        };
        assert!(validate_spec(&spec_with(vec![s1, s2])).is_err()); // 1200 > MAX_STEPS(1024)
    }

    #[test]
    fn validate_rejects_await_signal_abuse() {
        let mk = |steps: Vec<serde_json::Value>| {
            serde_json::from_value::<WorkflowSpec>(serde_json::json!({"name": "v", "steps": steps}))
                .unwrap()
        };
        // neither txn nor awaitSignal:
        assert!(validate_spec(&mk(vec![serde_json::json!({ "sleepBeforeMs": 5 })])).is_err());
        // both:
        assert!(
            validate_spec(&mk(vec![serde_json::json!({
            "txn": { "steps": [] }, "awaitSignal": { "name": "a" } })]))
            .is_err()
        );
        // empty + oversize name:
        assert!(
            validate_spec(&mk(vec![
                serde_json::json!({ "awaitSignal": { "name": "" } })
            ]))
            .is_err()
        );
        assert!(
            validate_spec(&mk(vec![
                serde_json::json!({ "awaitSignal": { "name": "x".repeat(257) } })
            ]))
            .is_err()
        );
        // timeoutMs 0:
        assert!(
            validate_spec(&mk(vec![
                serde_json::json!({ "awaitSignal": { "name": "a", "timeoutMs": 0 } })
            ]))
            .is_err()
        );
        // valid minimal:
        assert!(
            validate_spec(&mk(vec![
                serde_json::json!({ "awaitSignal": { "name": "a" } })
            ]))
            .is_ok()
        );
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let r = StepRetry {
            max_attempts: 9,
            initial_retry_ms: 1_000,
            max_retry_ms: 6_000,
        };
        assert_eq!(backoff_ms(&r, 1), 1_000);
        assert_eq!(backoff_ms(&r, 2), 2_000);
        assert_eq!(backoff_ms(&r, 3), 4_000);
        assert_eq!(backoff_ms(&r, 4), 6_000); // capped
        assert_eq!(backoff_ms(&r, 8), 6_000); // saturating shift, no overflow
    }
}
