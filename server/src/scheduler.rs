//! Per-database scheduled/cron transaction store + timer. Jobs are *data*
//! (a declarative `Transaction` plus a `due_at`), not code — the scheduler
//! drains due rows through the single-writer committer, which executes them
//! via the normal `execute_txn` path. Since FM-29 the same timer also polls
//! the `workflows` side table (`crate::workflows`) and enqueues claimed runs
//! as `RunWorkflowAdvance`; the committer alone advances them. See
//! `docs/superpowers/specs/2026-07-23-scheduled-cron-transactions-design.md`.

use crate::auth::{EnqueuerIdentity, Principal, PrincipalCtx};
use crate::db::{new_id, now_ms, validate_db_name};
use crate::dsl::StepTableExt;
use crate::error::RtDbError;
use crate::protocol::{ScheduleKind, ScheduleStatus, ScheduleWhen};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

/// Parses a cron expression with a superset of the grammar croner 2.x accepted
/// by default: exactly 5 fields (croner 4's default would also accept 6-field
/// seconds and 7-field year patterns) and single-number steps like `5/5`
/// (croner 4 rejects them unless `sloppy_ranges`, which additionally accepts a
/// bare `/10` as `*/10`). Tightening either would reject stored schedules.
fn parse_cron(expr: &str) -> Result<croner::Cron, croner::errors::CronError> {
    use croner::parser::{CronParser, Seconds, Year};
    CronParser::builder()
        .seconds(Seconds::Disallowed)
        .year(Year::Disallowed)
        .sloppy_ranges(true)
        .build()
        .parse(expr)
}

/// Computes the next fire time (UTC epoch ms) for a 5-field cron expression,
/// strictly after `now_ms`. With `tz`, cron fields are evaluated against that
/// IANA zone's local wall clock and the result is converted back to UTC. A
/// parse failure, unknown timezone, or expression with no future fire times is
/// `BadRequest`.
pub fn next_fire(expr: &str, now_ms: i64, tz: Option<&str>) -> Result<i64, RtDbError> {
    use chrono::{DateTime, Utc};
    use chrono_tz::Tz;
    let cron = parse_cron(expr).map_err(|_| RtDbError::bad_request("invalid cron expression"))?;
    let now = DateTime::<Utc>::from_timestamp_millis(now_ms)
        .ok_or_else(|| RtDbError::internal("invalid timestamp"))?;
    let next = match tz {
        Some(name) => {
            let zone: Tz = name
                .parse()
                .map_err(|_| RtDbError::bad_request("unknown timezone"))?;
            cron.find_next_occurrence(&now.with_timezone(&zone), false)
                .map_err(|_| RtDbError::bad_request("cron expression has no future fire times"))?
                .with_timezone(&Utc)
        }
        None => cron
            .find_next_occurrence(&now, false)
            .map_err(|_| RtDbError::bad_request("cron expression has no future fire times"))?,
    };
    Ok(next.timestamp_millis())
}

/// Upper bound on an interval job's `everyMs`: one year in ms. Guards
/// `now + every_ms` against i64 overflow and bounds the horizon a recurring
/// job can occupy a row for. Mirrored as a constant in all four clients.
pub const MAX_EVERY_MS: i64 = 365 * 24 * 60 * 60 * 1000;

/// Cap on how many missed cron occurrences [`missed_windows_cron`] will count
/// in one call. Bounds the work `iter_after` does inside the single
/// serialized committer turn (the scan runs synchronously on every recurring
/// fire, so an unbounded scan against a very stale `due_at` — e.g. a database
/// restored from an old backup — would stall every write to this database
/// behind it). When the true count exceeds this cap, the returned count IS
/// the cap (a warn is logged): the reported `missed_count` reads as "at
/// least N", not an exact figure, past this bound.
const MAX_COUNTED_MISSED_WINDOWS: usize = 100_000;

/// Counts recurring-job windows that elapsed between `prev_due_at` (the fire
/// currently in progress, itself late but not "missed") and `now_ms`
/// (exclusive) for an interval job. `delta <= 0` (a fire that is not
/// actually late) returns 0. Missed-window counting is best-effort
/// observability layered on the fire itself — this never fails, only
/// returns 0 on a nonsensical input.
pub(crate) fn missed_windows_interval(prev_due_at: i64, now_ms: i64, every_ms: i64) -> i64 {
    if every_ms <= 0 {
        return 0;
    }
    let delta = now_ms - prev_due_at;
    if delta <= 0 {
        return 0;
    }
    (delta - 1) / every_ms
}

/// Counts cron occurrences strictly between `prev_due_at` (exclusive — the
/// fire currently in progress, itself late but not "missed") and `now_ms`
/// (exclusive), i.e. windows that elapsed without ever firing. Bounded by
/// [`MAX_COUNTED_MISSED_WINDOWS`]; see its doc for the saturation behavior.
/// Returns 0 on any parse/timezone/timestamp error rather than propagating —
/// this is best-effort observability, never a reason to fail the fire it
/// accompanies.
pub(crate) fn missed_windows_cron(
    expr: &str,
    prev_due_at: i64,
    now_ms: i64,
    tz: Option<&str>,
) -> i64 {
    use chrono::{DateTime, Utc};
    use chrono_tz::Tz;
    let Ok(cron) = parse_cron(expr) else {
        return 0;
    };
    let Some(prev) = DateTime::<Utc>::from_timestamp_millis(prev_due_at) else {
        return 0;
    };
    let Some(now) = DateTime::<Utc>::from_timestamp_millis(now_ms) else {
        return 0;
    };
    let count = match tz {
        Some(name) => {
            let Ok(zone) = name.parse::<Tz>() else {
                return 0;
            };
            cron.iter_after(prev.with_timezone(&zone))
                .take(MAX_COUNTED_MISSED_WINDOWS + 1)
                .take_while(|t| t.with_timezone(&Utc) < now)
                .count()
        }
        None => cron
            .iter_after(prev)
            .take(MAX_COUNTED_MISSED_WINDOWS + 1)
            .take_while(|t| *t < now)
            .count(),
    };
    if count > MAX_COUNTED_MISSED_WINDOWS {
        tracing::warn!(
            expr,
            cap = MAX_COUNTED_MISSED_WINDOWS,
            "missed cron window count saturated at cap; actual count is higher"
        );
        return MAX_COUNTED_MISSED_WINDOWS as i64;
    }
    count as i64
}

/// Row fields `resolve_when` produces: `(kind, due_at, cron, every_ms)`.
pub(crate) type ResolvedWhen = (
    &'static str,
    i64,
    Option<String>,
    Option<i64>,
    Option<String>,
);

/// Resolves a `ScheduleWhen` to `(kind, due_at, cron, every_ms)` row fields.
/// Validates the cron expression, rejects negative `afterMs`, and rejects a
/// non-positive or over-cap `everyMs`. A past `runAt` is allowed — it fires
/// immediately (the catch-up path). Shared by WS, HTTP, the `Schedule` txn
/// step, and the admin CRUD.
pub(crate) fn resolve_when(when: ScheduleWhen, now: i64) -> Result<ResolvedWhen, RtDbError> {
    match when {
        ScheduleWhen::AfterMs { ms } => {
            if ms < 0 {
                return Err(RtDbError::bad_request("afterMs must be non-negative"));
            }
            Ok(("oneshot", now.saturating_add(ms), None, None, None))
        }
        ScheduleWhen::RunAt { ms } => Ok(("oneshot", ms, None, None, None)),
        ScheduleWhen::Cron { expr, tz } => {
            let due = next_fire(&expr, now, tz.as_deref())?;
            Ok(("cron", due, Some(expr), None, tz))
        }
        ScheduleWhen::Interval { every_ms } => {
            if every_ms <= 0 {
                return Err(RtDbError::bad_request("everyMs must be positive"));
            }
            if every_ms > MAX_EVERY_MS {
                return Err(RtDbError::bad_request(format!(
                    "everyMs must be at most {MAX_EVERY_MS}"
                )));
            }
            Ok(("interval", now + every_ms, None, Some(every_ms), None))
        }
    }
}

use sqlx::{AssertSqlSafe, PgConnection, PgPool};

use crate::ddl::{ensure_module_table, pg_schema};
use crate::txn::Transaction;

/// `(kind, cron, tz, every_ms)` of a stored recurring job, as read back by the
/// resume and external-finalize recompute paths.
type RecurringRow = (String, Option<String>, Option<String>, Option<i64>);

/// Cap on how many due jobs one claim sweep takes. Bounded so a flood of
/// past-due one-shots can't pin the committer channel indefinitely.
pub const CLAIM_BATCH: i64 = 64;

/// [`missed_windows_cron`] or [`missed_windows_interval`] by job kind; 0 for a
/// one-shot.
pub(crate) fn missed_windows(
    kind: &str,
    cron: Option<&str>,
    every_ms: Option<i64>,
    tz: Option<&str>,
    prev_due_at: i64,
    until_ms: i64,
) -> i64 {
    match (kind, cron, every_ms) {
        ("cron", Some(expr), _) => missed_windows_cron(expr, prev_due_at, until_ms, tz),
        ("interval", _, Some(every_ms)) => missed_windows_interval(prev_due_at, until_ms, every_ms),
        _ => 0,
    }
}

/// A row claimed for execution by `claim_due`. The scheduler hands the full
/// payload to the committer so the committer never has to re-read the row to
/// execute or finalize it.
#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub id: String,
    pub kind: String, // "oneshot" | "cron" | "interval"
    pub txn: Transaction,
    pub cron: Option<String>,
    pub tz: Option<String>,
    pub every_ms: Option<i64>,
    /// The row's `due_at` at the moment of claim — the window this fire was
    /// due for. Used at finalize to detect and count windows that elapsed
    /// before this fire (missed-window observability); untouched by the
    /// claim UPDATE itself, so this is genuinely the pre-fire due time.
    pub due_at: i64,
    /// SEC-001: the enqueuing user, when the job was enqueued by a `User`
    /// principal; `None` (system or machine token) fires with no user
    /// identity.
    pub enqueuer: Option<EnqueuerIdentity>,
    /// IMP-050: the minting machine token's id, when a machine token enqueued
    /// the job; `None` for a system/user/admin enqueue. The RunScheduled arm
    /// re-checks this token live at fire time (revoked/expired/narrowed ⇒
    /// terminal error) instead of letting the job keep firing under a dead
    /// credential.
    pub enqueuer_token: Option<String>,
}

/// Canonical scheduled-job view. Promoted to the wire type in Task 4 and
/// re-exported here so `list` and existing call sites resolve one struct.
pub use crate::protocol::ScheduleInfo;

/// Cold-guard ensure for request paths (claim/finalize/manage/list/enqueue):
/// single-flight full DDL on the first call per db and pool, then a memo hit
/// ([`crate::ddl::ensure_side_table`], the same registry the workflows,
/// storage, change-log and schema-history guards use). Each [`ensure_table`]
/// runs eleven ACCESS EXCLUSIVE DDL statements, and external claim pollers hit
/// this guard every poll (measured prod, 2026-11-12: ~2.2 ensures/s
/// continuously for 10 hours — the DDL churn took ACCESS EXCLUSIVE locks on
/// `scheduled_txns` thousands of times per hour and starved per-db scheduler
/// queries for up to 604s, the 2026-11-12 prod livelock). Never use on a
/// boot/spawn path — those keep the uncached [`ensure_table`] so a table
/// dropped out-of-band self-heals on the next scheduler respawn.
pub async fn ensure_table_cached(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    crate::ddl::ensure_side_table(crate::ddl::SideTableGuard::Scheduler, pool, db).await
}

/// `CREATE TABLE IF NOT EXISTS` for databases that predate this feature.
/// Mirrors `mutation_log::ensure_table`. Request paths must call
/// [`ensure_table_cached`] instead — this uncached form is for boot/spawn
/// paths, where re-running the DDL is what lets a dropped table self-heal.
pub async fn ensure_table(pool: &PgPool, db: &str) -> Result<(), RtDbError> {
    let schema = pg_schema(db);
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE TABLE IF NOT EXISTS \"{schema}\".scheduled_txns (
            id          text PRIMARY KEY,
            kind        text NOT NULL,
            due_at      bigint NOT NULL,
            txn         jsonb NOT NULL,
            cron        text,
            tz          text,
            every_ms    bigint,
            status      text NOT NULL,
            last_error  text,
            created_at  bigint NOT NULL,
            fired_count bigint NOT NULL DEFAULT 0,
            external    boolean NOT NULL DEFAULT false,
            claim_generation bigint NOT NULL DEFAULT 0,
            lease_deadline_ms bigint,
            missed_count bigint NOT NULL DEFAULT 0,
            last_missed_at bigint,
            enqueuer_token text,
            timeouts integer NOT NULL DEFAULT 0
        )"
        ),
    )
    .await?;
    // Databases created before interval jobs lack the column; additive-only,
    // same IF NOT EXISTS discipline as the schema DDL path.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS tz text"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS every_ms bigint"
        ),
    )
    .await?;
    // External-claim fencing columns (2026-09-09): pre-existing databases gain
    // them via the same additive ALTER discipline.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS external boolean NOT NULL DEFAULT false"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS claim_generation bigint NOT NULL DEFAULT 0"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS lease_deadline_ms bigint"
        ),
    )
    .await?;
    // Missed-window observability columns: pre-existing databases gain them
    // via the same additive ALTER discipline.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS missed_count bigint NOT NULL DEFAULT 0"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS last_missed_at bigint"
        ),
    )
    .await?;
    // SEC-001 (2026-10-01): the enqueuing user's durable identity. NULL = a
    // system or machine enqueue, which fires with no user identity.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS enqueuer jsonb"
        ),
    )
    .await?;
    // IMP-050: the minting machine token's id. NULL = a system/user/admin
    // enqueue; the RunScheduled arm re-checks a non-NULL token live at fire
    // time so a revoked, expired, or narrowed token stops its jobs.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS enqueuer_token text"
        ),
    )
    .await?;
    // Expiries of the write bound in a row; see `has_timed_out`.
    ensure_module_table(
        pool,
        db,
        format!(
            "ALTER TABLE \"{schema}\".scheduled_txns
         ADD COLUMN IF NOT EXISTS timeouts integer NOT NULL DEFAULT 0"
        ),
    )
    .await?;
    ensure_module_table(
        pool,
        db,
        format!(
            "CREATE INDEX IF NOT EXISTS \"{schema}_scheduled_due_idx\"
         ON \"{schema}\".scheduled_txns (status, due_at)"
        ),
    )
    .await?;
    Ok(())
}

/// Connection-bound variant of [`insert`] — runs on an OPEN sqlx transaction
/// so a `Step::Schedule` inside `execute_txn` enqueues its row atomically with
/// the txn's document writes (FM-28): the row becomes visible exactly at the
/// caller's `tx.commit()` and rolls back with it. Identical SQL to `insert`.
// QA-005: kind/due_at/txn/cron/every_ms/tz/external/enqueuer/enqueuer_token
// is the scheduled_txns row payload (one bind per INSERT column), not context
// threading.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_on(
    conn: &mut PgConnection,
    db: &str,
    kind: &str,
    due_at: i64,
    txn: &Transaction,
    cron: Option<&str>,
    every_ms: Option<i64>,
    tz: Option<&str>,
    external: bool,
    enqueuer: Option<&EnqueuerIdentity>,
    enqueuer_token: Option<&str>,
) -> Result<String, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let id = new_id();
    let txn_json = serde_json::to_value(txn).map_err(|err| {
        tracing::error!(error = %err, db, "failed to serialize scheduled txn");
        RtDbError::internal("failed to schedule txn")
    })?;
    let enqueuer_json = match enqueuer {
        Some(e) => serde_json::to_value(e).map_err(|err| {
            tracing::error!(error = %err, db, "failed to serialize schedule enqueuer");
            RtDbError::internal("failed to schedule txn")
        })?,
        None => serde_json::Value::Null,
    };
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".scheduled_txns
            (id, kind, due_at, txn, cron, tz, every_ms, status, created_at, external, enqueuer, enqueuer_token)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8, $9, $10, $11)"
    )))
    .bind(&id)
    .bind(kind)
    .bind(due_at)
    .bind(txn_json)
    .bind(cron)
    .bind(tz)
    .bind(every_ms)
    .bind(now_ms())
    .bind(external)
    .bind(enqueuer_json)
    .bind(enqueuer_token)
    .execute(&mut *conn)
    .await?;
    Ok(id)
}

// QA-005: pool-vs-conn aside, the same scheduled_txns row payload as
// `insert_on` (each field one bind); forwarding keeps the two lists aligned.
#[allow(clippy::too_many_arguments)]
pub async fn insert(
    pool: &PgPool,
    db: &str,
    kind: &str,
    due_at: i64,
    txn: &Transaction,
    cron: Option<&str>,
    every_ms: Option<i64>,
    tz: Option<&str>,
    external: bool,
    enqueuer: Option<&EnqueuerIdentity>,
    enqueuer_token: Option<&str>,
) -> Result<String, RtDbError> {
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let id = insert_on(
        &mut tx,
        db,
        kind,
        due_at,
        txn,
        cron,
        every_ms,
        tz,
        external,
        enqueuer,
        enqueuer_token,
    )
    .await?;
    tx.commit().await?;
    Ok(id)
}

/// Whether the enqueue surface enforces the per-db read-only freeze. Interactive
/// surfaces (`POST /api/schedule`, the WS `Schedule` frame) enforce — a schedule
/// is a future document write. The admin CRUD preserves its documented freeze
/// exemption with [`FreezePolicy::Skip`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreezePolicy {
    Enforce,
    Skip,
}

/// The ONE enqueue path for scheduled jobs (ARC-006): every surface — HTTP,
/// WS, and admin — funnels through here so the gate ordering and the SEC-001
/// enqueuer capture cannot drift between transports. Performs, in order:
/// read-only-principal rejection, the optional read-only-freeze gate,
/// the FM-28 recursive table-allowlist check, committer + table warm-up
/// (a cold-db insert would otherwise sit pending forever), the
/// declared-table check, `resolve_when`,
/// and the insert carrying the captured [`Principal::enqueuer`] identity.
/// Transport-specific gates (bearer/`authorize`, rate limits) stay at each
/// surface; admin passes `principal: None` (its bypass exemption) and
/// [`FreezePolicy::Skip`].
pub async fn enqueue(
    state: &crate::AppState,
    principal: Option<&Principal>,
    db: &str,
    when: ScheduleWhen,
    txn: &Transaction,
    external: bool,
    freeze: FreezePolicy,
) -> Result<String, RtDbError> {
    if principal.is_some_and(Principal::is_read_only) {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    if freeze == FreezePolicy::Enforce && crate::db::is_read_only(&state.pool, db).await? {
        return Err(RtDbError::read_only());
    }
    // FM-28 tightening: a scoped machine token cannot smuggle a future write
    // into a table outside its allowlist via a scheduled job (matches the
    // per-step gate `execute_txn` applies at fire time — but fire time runs
    // as the enqueuer, or for a machine token under its allowlist and insert
    // rules).
    // Read live: an open WebSocket's principal predates a token PATCH.
    let ctx = match principal {
        Some(principal) => crate::auth::principal_ctx_live(&state.pool, principal).await?,
        None => PrincipalCtx::bypass(),
    };
    // PA-008: the scheduled job fires as bypass (machine enqueues carry no
    // enqueuer identity), which would hand the owner-scoped token a way out of
    // its boundary — refuse outright (see `refuse_owner_scope_control_flow`).
    crate::auth::refuse_owner_scope_control_flow(&ctx)?;
    crate::txn::authorize_txn_tables(&ctx, txn)?;
    crate::txn::authorize_deferred_inserts(&ctx, &state.pool, &state.schemas, db, txn).await?;
    // Before the spawn, whose crash recovery rewrites claimed rows.
    crate::txn::admit_unquiesced(&state.pool, db).await?;
    // Fire time runs on the per-db scheduler, which only exists once the
    // per-db tasks spawn — ensure that before insert or the job sits pending
    // forever on a cold db (no Mutate/Subscribe since creation). The spawned
    // scheduler's startup ensure is NOT ordered against this insert, so
    // ensure the table inline too or a cold-db insert can lose the race and
    // error once.
    state.realtime.committers.ensure_spawned(db).await?;
    ensure_table_cached(&state.pool, db).await?;
    // A database with no schema pushed has no tables to check against.
    match state.schemas.get(&state.pool, db).await {
        Ok(schema) => {
            if let Some(table) = undeclared_table(&schema, txn) {
                return Err(RtDbError::not_found(format!("table '{table}' not found")));
            }
        }
        Err(err) if err.code == crate::error::ErrorCode::NotFound => {}
        Err(err) => return Err(err),
    }
    let (kind, due_at, cron, every_ms, tz) = resolve_when(when, now_ms())?;
    // IMP-050: capture the minting machine token's id so the job row carries
    // its enqueuer credential and the fire-time re-check (RunScheduled arm)
    // can stop the job when that token is later revoked, expires, or is
    // narrowed out of the job's tables. Admin (`principal: None`) stores NULL.
    let enqueuer_token = principal.and_then(|p| match p {
        Principal::Machine { token_id, .. } => Some(token_id.as_str()),
        _ => None,
    });
    insert(
        &state.pool,
        db,
        kind,
        due_at,
        txn,
        cron.as_deref(),
        every_ms,
        tz.as_deref(),
        external,
        principal.and_then(Principal::enqueuer).as_ref(),
        enqueuer_token,
    )
    .await
}

/// The first table `txn` names, nested schedules and workflows included, that
/// `schema` does not declare.
pub(crate) fn undeclared_table<'a>(
    schema: &crate::schema::SchemaDef,
    txn: &'a Transaction,
) -> Option<&'a str> {
    txn.steps.iter().find_map(|step| {
        if let Some(table) = step.table()
            && !schema.tables.contains_key(table)
        {
            return Some(table);
        }
        match step {
            crate::txn::Step::Schedule { txn, .. } => undeclared_table(schema, txn),
            crate::txn::Step::StartWorkflow { spec } => spec
                .steps
                .iter()
                .filter_map(|s| s.txn.as_ref())
                .find_map(|t| undeclared_table(schema, t)),
            _ => None,
        }
    })
}

/// A scheduled job's admin read view: the public wire `ScheduleInfo` plus the
/// enqueuing machine token's id (IMP-050), so an operator can find the jobs a
/// token created — including jobs the fire-time re-check flagged after the
/// token was revoked, expired, or narrowed — without reading every row's
/// stored transaction.
#[derive(Debug)]
pub struct ScheduleAdminRow {
    pub info: ScheduleInfo,
    pub enqueuer_token: Option<String>,
}

/// `list` for the admin read surface (IMP-050): the same rows plus each job's
/// `enqueuer_token`, optionally filtered to one token's jobs (`token =
/// Some(id)`, exact match on the stored column). `None` lists every job.
pub async fn list_admin_rows(
    pool: &PgPool,
    db: &str,
    token: Option<&str>,
) -> Result<Vec<ScheduleAdminRow>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let filter = token
        .map(|_| " WHERE enqueuer_token = $1")
        .unwrap_or_default();
    // Column order matches the SELECT list below.
    type AdminRow = (
        String,
        String,
        i64,
        Option<String>,
        Option<String>,
        Option<i64>,
        String,
        Option<String>,
        i64,
        i64,
        bool,
        i64,
        Option<i64>,
        Option<String>,
    );
    let sql = format!(
        "SELECT id, kind, due_at, cron, tz, every_ms, status, last_error, created_at, fired_count, external, missed_count, last_missed_at, enqueuer_token
             FROM \"{schema}\".scheduled_txns{filter} ORDER BY due_at, created_at"
    );
    let mut query = sqlx::query_as::<_, AdminRow>(AssertSqlSafe(sql));
    if let Some(t) = token {
        query = query.bind(t);
    }
    let rows: Vec<AdminRow> = query.fetch_all(pool).await?;
    rows.into_iter()
        .map(
            |(
                id,
                kind,
                due_at,
                cron,
                tz,
                every_ms,
                status,
                last_error,
                created_at,
                fired_count,
                external,
                missed_count,
                last_missed_at,
                enqueuer_token,
            )| {
                let kind = kind.parse::<ScheduleKind>().map_err(|err| {
                    tracing::error!(error = %err, "scheduled txn kind parse failed");
                    RtDbError::internal("internal error")
                })?;
                let status = status.parse::<ScheduleStatus>().map_err(|err| {
                    tracing::error!(error = %err, "scheduled txn status parse failed");
                    RtDbError::internal("internal error")
                })?;
                Ok(ScheduleAdminRow {
                    info: ScheduleInfo {
                        id,
                        kind,
                        due_at,
                        cron,
                        tz,
                        every_ms,
                        status,
                        last_error,
                        created_at,
                        fired_count,
                        external,
                        missed_count,
                        last_missed_at,
                    },
                    enqueuer_token,
                })
            },
        )
        .collect()
}

pub async fn list(pool: &PgPool, db: &str) -> Result<Vec<ScheduleInfo>, RtDbError> {
    Ok(list_admin_rows(pool, db, None)
        .await?
        .into_iter()
        .map(|row| row.info)
        .collect())
}

/// SEC-002 ownership gate for schedule manage ops (cancel/pause/resume) and
/// workflow signals: only workers (machine tokens), admins (who bypass this
/// gate entirely at the transport), or the CREATOR may operate on a job. A
/// `User` principal must match the row's stored `enqueuer.user_id`; a `NULL`
/// enqueuer (system or machine enqueue) is forbidden for users. Machine
/// tokens keep today's behavior (no gate). A missing row is `NOT_FOUND`.
pub async fn check_owner_of(
    pool: &PgPool,
    db: &str,
    id: &str,
    principal: &Principal,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    match principal {
        Principal::Machine { .. } => Ok(()),
        Principal::User { user_id, .. } => {
            let schema = pg_schema(db);
            let row: Option<(Option<String>,)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT enqueuer->>'user_id' FROM \"{schema}\".scheduled_txns WHERE id = $1"
            )))
            .bind(id)
            .fetch_optional(pool)
            .await?;
            match row {
                None => Err(RtDbError::not_found(format!("schedule {id} not found"))),
                Some(enqueuer_uid) if enqueuer_uid.0.as_deref() == Some(user_id.as_str()) => Ok(()),
                Some(_) => Err(RtDbError::forbidden("only the job's creator may manage it")),
            }
        }
    }
}

pub async fn cancel(pool: &PgPool, db: &str, id: &str) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let res = sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".scheduled_txns WHERE id = $1"
    )))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(res.rows_affected() > 0)
}

/// Connection-bound variant of [`cancel`] for `Step::CancelSchedule` — the
/// DELETE rides the caller's open sqlx transaction (FM-28).
pub(crate) async fn cancel_on(
    conn: &mut PgConnection,
    db: &str,
    id: &str,
) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let res = sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM \"{schema}\".scheduled_txns WHERE id = $1"
    )))
    .bind(id)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Pause (`paused=true`) or resume (`paused=false`) a job. Resuming a cron job
/// recomputes `due_at` to the next fire after now; resuming an interval job
/// shifts `due_at` to `now + every_ms` (windows elapsed while paused are
/// skipped, never backfilled); resuming a one-shot leaves its `due_at` alone.
/// Returns true if a row was updated.
pub async fn set_paused(
    pool: &PgPool,
    db: &str,
    id: &str,
    paused: bool,
) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let res = if paused {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{schema}\".scheduled_txns SET status = 'paused'
             WHERE id = $1 AND status = 'pending'"
        )))
        .bind(id)
        .execute(&mut *tx)
        .await?
    } else {
        // Resume: recompute next fire for cron, shift from resume for
        // interval; one-shot keeps its due_at.
        let row: Option<RecurringRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT kind, cron, tz, every_ms FROM \"{schema}\".scheduled_txns
             WHERE id = $1 AND status = 'paused'"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let next = match row {
            Some((kind, Some(expr), tz, _)) if kind == "cron" => {
                Some(next_fire(&expr, now_ms(), tz.as_deref())?)
            }
            Some((kind, _, _, Some(every_ms))) if kind == "interval" => Some(now_ms() + every_ms),
            Some(_) => None,
            None => return Ok(false),
        };
        match next {
            Some(next) => {
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE \"{schema}\".scheduled_txns
                     SET status = 'pending', due_at = $2, last_error = NULL
                     WHERE id = $1"
                )))
                .bind(id)
                .bind(next)
                .execute(&mut *tx)
                .await?
            }
            None => {
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE \"{schema}\".scheduled_txns SET status = 'pending'
                     WHERE id = $1"
                )))
                .bind(id)
                .execute(&mut *tx)
                .await?
            }
        }
    };
    tx.commit().await?;
    Ok(res.rows_affected() > 0)
}

/// A schedule manage operation: the three boolean transitions both
/// transports expose (`/api/schedule/{id}/{cancel,pause,resume}` and the WS
/// `CancelSchedule`/`PauseSchedule`/`ResumeSchedule` frames).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManageOp {
    Cancel,
    Pause,
    Resume,
}

/// The ONE guard chain for schedule manage ops (ARC-303), shared by HTTP and
/// WS: read-only-principal rejection, the SEC-002 creator check
/// ([`check_owner_of`]), the cold-db table ensure, then the transition itself.
/// Transport gates (bearer/`authorize`, the RPM limiter) run before this at
/// each surface; the transport owns only the reply shape. Returns `false` for
/// a missing or ineligible row (a no-op, not an error).
pub async fn manage(
    state: &crate::AppState,
    principal: &Principal,
    db: &str,
    id: &str,
    op: ManageOp,
) -> Result<bool, RtDbError> {
    if principal.is_read_only() {
        return Err(RtDbError::forbidden("read-only token cannot mutate"));
    }
    // SEC-002: only the creator may cancel/pause/resume.
    check_owner_of(&state.pool, db, id, principal).await?;
    // Cold-db guard (the table is ensured only at scheduler startup / db
    // creation): ensure inline so a manage op on a db with no spawned tasks is
    // a clean `false`, not an error. Cached, so a poller does not re-run the
    // DDL on every op.
    ensure_table_cached(&state.pool, db).await?;
    match op {
        ManageOp::Cancel => cancel(&state.pool, db, id).await,
        ManageOp::Pause => set_paused(&state.pool, db, id, true).await,
        ManageOp::Resume => set_paused(&state.pool, db, id, false).await,
    }
}

/// The shared list guard (ARC-303): cold-db table ensure, then the db's
/// scheduled transactions, so a db with no spawned tasks lists empty instead
/// of erroring. Transport gates run before this at each surface.
pub async fn list_guarded(
    state: &crate::AppState,
    db: &str,
) -> Result<Vec<ScheduleInfo>, RtDbError> {
    ensure_table_cached(&state.pool, db).await?;
    list(&state.pool, db).await
}

/// Crash recovery: any `running` row was orphaned by a task that died mid-fire.
/// Reset to `pending` so it re-fires (at-least-once).
pub async fn reset_running(pool: &PgPool, db: &str) -> Result<u64, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let res = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns SET status = 'pending'
         WHERE status = 'running' AND NOT external"
    )))
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Min `due_at` among due-able INTERNAL (`NOT external`) `pending` rows, or
/// `None`. `MIN(due_at)` is SQL `NULL` when no rows match, which sqlx
/// deserializes as `Option<i64> = None`, so this naturally returns `None` for
/// an empty table. External jobs are claimed by application workers over the
/// claim API, so the internal wake target ignores them.
pub async fn next_due(pool: &PgPool, db: &str) -> Result<Option<i64>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<(Option<i64>,)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT MIN(due_at) FROM \"{schema}\".scheduled_txns
         WHERE status = 'pending' AND NOT external"
    )))
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(m,)| m))
}

/// Atomically claims up to `batch` due rows: `pending`+`due_at <= now` →
/// `running`. `FOR UPDATE SKIP LOCKED` makes the claim safe even if a second
/// claimer ever exists (today there is exactly one scheduler per db). External
/// jobs are excluded — they are never internally executed; application workers
/// claim them through `claim_external`.
pub async fn claim_due(
    pool: &PgPool,
    db: &str,
    now: i64,
    batch: i64,
) -> Result<Vec<ClaimedJob>, RtDbError> {
    let admission_epoch = crate::db::admission_epoch(pool).await?;
    claim_due_with_epoch(pool, db, now, batch, admission_epoch).await
}

pub async fn claim_due_with_epoch(
    pool: &PgPool,
    db: &str,
    now: i64,
    batch: i64,
    admission_epoch: i64,
) -> Result<Vec<ClaimedJob>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    // A quiesce holds the key until release, so refuse before waiting on it.
    let generation = crate::txn::admit_unquiesced(pool, db).await?;
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    crate::db::ensure_admission_epoch(&mut tx, db, admission_epoch).await?;
    // Column order matches the RETURNING list below.
    type ClaimRow = (
        String,
        String,
        serde_json::Value,
        Option<String>,
        Option<String>,
        Option<i64>,
        i64,
        Option<serde_json::Value>,
        Option<String>,
    );
    let rows: Vec<ClaimRow> = sqlx::query_as(AssertSqlSafe(format!(
        "WITH candidates AS MATERIALIZED (
             SELECT id FROM \"{schema}\".scheduled_txns
             WHERE status = 'pending' AND due_at <= $1 AND NOT external
             ORDER BY due_at
             LIMIT $2
             FOR UPDATE SKIP LOCKED
         )
         UPDATE \"{schema}\".scheduled_txns AS target
         SET status = 'running'
         FROM candidates
         WHERE target.id = candidates.id
         RETURNING target.id, target.kind, target.txn, target.cron, target.tz, target.every_ms, target.due_at, target.enqueuer, target.enqueuer_token"
    )))
    .bind(now)
    .bind(batch)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    rows.into_iter()
        .map(
            |(id, kind, txn_json, cron, tz, every_ms, due_at, enqueuer, enqueuer_token)| {
                let txn: Transaction = serde_json::from_value(txn_json).map_err(|err| {
                    tracing::error!(error = %err, db, %id, "failed to deserialize scheduled txn");
                    RtDbError::internal("failed to read scheduled txn")
                })?;
                // SQL NULL (system/machine enqueue) decodes as json null —
                // filter it before the EnqueuerIdentity deserialize.
                let enqueuer: Option<EnqueuerIdentity> = enqueuer
                    .filter(|v| !v.is_null())
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|err| {
                        tracing::error!(
                            error = %err, db, id, "failed to deserialize schedule enqueuer"
                        );
                        RtDbError::internal("failed to read scheduled txn")
                    })?;
                Ok(ClaimedJob {
                    id,
                    kind,
                    txn,
                    cron,
                    tz,
                    every_ms,
                    due_at,
                    enqueuer,
                    enqueuer_token,
                })
            },
        )
        .collect()
}

/// The externally-claimable row view returned by [`claim_external`].
pub struct ClaimedExternalJob {
    pub id: String,
    pub kind: String,
    pub due_at: i64,
    pub txn: Transaction,
    pub cron: Option<String>,
    pub tz: Option<String>,
    pub every_ms: Option<i64>,
    /// Per-job monotonic fencing token, assigned atomically by the claim.
    pub lease_generation: i64,
    /// Lease expiry instant, epoch ms.
    pub lease_deadline_ms: i64,
}

/// Default/max claim batch (`POST /api/schedule/claim`), mirroring the
/// internal scheduler's own sweep bound.
pub const CLAIM_DEFAULT: i64 = 8;
/// Default external lease length, in ms (5 minutes).
pub const LEASE_DEFAULT_MS: i64 = 300_000;
/// Minimum external lease length, in ms — a lease shorter than the claim
/// round-trip would race itself.
pub const LEASE_MIN_MS: i64 = 1_000;
/// Maximum external lease length, in ms (24h) — beyond this a stuck holder
/// blocks its job for too long without an explicit extend/renew surface.
pub const LEASE_MAX_MS: i64 = 24 * 60 * 60 * 1000;
/// Default `retry` re-arm delay, in ms (60s) — the transient-failure backoff
/// an external worker gets when it doesn't pass an explicit `delayMs`.
pub const RETRY_DEFAULT_MS: i64 = 60_000;

/// Candidates a restricted worker's claim reads per round trip.
const CLAIM_SCAN_PAGE: i64 = 256;

/// Atomically claims up to `limit` due external jobs for an application
/// worker: `pending` rows past `due_at`, or `running` rows whose lease has
/// expired, in `due_at` order. `FOR UPDATE SKIP LOCKED` makes concurrent
/// claims safe; the claim assigns each row the NEXT per-job
/// `claim_generation` (monotonic fencing token) and stamps its new lease
/// deadline, and the claim response carries both — the worker's
/// complete/retry/fail transitions are rejected `CONFLICT` once a newer
/// generation exists.
pub async fn claim_external(
    pool: &PgPool,
    db: &str,
    now: i64,
    limit: i64,
    lease_ms: i64,
    worker: Option<(
        &crate::auth::PrincipalCtx,
        Option<&crate::schema::SchemaDef>,
    )>,
) -> Result<Vec<ClaimedExternalJob>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    // RT-018: a table-scoped or insert-ruled worker must never lease a job it
    // is refused, so its candidates are filtered BEFORE the lease UPDATE and a
    // refused job stays pending for another worker. `schema` is needed for
    // insert rules, and a ruled worker without one claims nothing.
    let restricted = worker.filter(|(ctx, _)| {
        ctx.tables.as_ref().is_some_and(|t| !t.is_empty()) || ctx.insert_values.is_some()
    });
    let due = "external AND ((status = 'pending' AND due_at <= $1) \
               OR (status = 'running' AND lease_deadline_ms < $1))";
    let mut tx = crate::txn::begin_quiesce_fenced(pool, db).await?;
    let lease_ids: Vec<String> = match restricted {
        None => {
            sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT id FROM \"{schema}\".scheduled_txns WHERE {due} \
                 ORDER BY due_at, id LIMIT $2 FOR UPDATE SKIP LOCKED"
            )))
            .bind(now)
            .bind(limit)
            .fetch_all(&mut *tx)
            .await?
        }
        // Every candidate is visited, or refused rows would hide permitted
        // ones behind them for good. Pages are read without row locks, so a
        // long scan does not hide refused rows from the workers that may run
        // them; the page size bounds memory.
        Some((ctx, table_schema)) => {
            let mut lease_ids: Vec<String> = Vec::new();
            let mut after: Option<(i64, String)> = None;
            loop {
                let (after_due, after_id) = after.take().unzip();
                let page: Vec<(String, i64, serde_json::Value)> =
                    sqlx::query_as(AssertSqlSafe(format!(
                        "SELECT id, due_at, txn FROM \"{schema}\".scheduled_txns WHERE {due} \
                           AND ($3::bigint IS NULL OR (due_at, id) > ($3, $4::text)) \
                         ORDER BY due_at, id LIMIT $2"
                    )))
                    .bind(now)
                    .bind(CLAIM_SCAN_PAGE)
                    .bind(after_due)
                    .bind(after_id)
                    .fetch_all(&mut *tx)
                    .await?;
                let full = page.len() as i64 == CLAIM_SCAN_PAGE;
                after = page.last().map(|(id, due_at, _)| (*due_at, id.clone()));
                let mut permitted = Vec::new();
                for (id, _, txn_json) in page {
                    let parsed: Transaction = serde_json::from_value(txn_json).map_err(|err| {
                        tracing::error!(error = %err, db, %id, "failed to deserialize scheduled txn");
                        RtDbError::internal("failed to read scheduled txn")
                    })?;
                    // The insert rules `finalize` applies: never lease a job
                    // this worker could not finalize.
                    let refused = crate::txn::authorize_txn_tables(ctx, &parsed).is_err()
                        || (ctx.insert_values.is_some()
                            && table_schema.is_none_or(|schema| {
                                crate::txn::authorize_txn_inserts(ctx, schema, &parsed).is_err()
                            }));
                    if !refused {
                        permitted.push(id);
                    }
                }
                if !permitted.is_empty() {
                    let locked: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "SELECT id FROM \"{schema}\".scheduled_txns \
                         WHERE {due} AND id = ANY($2) \
                         ORDER BY due_at, id LIMIT $3 FOR UPDATE SKIP LOCKED"
                    )))
                    .bind(now)
                    .bind(&permitted)
                    .bind(limit - lease_ids.len() as i64)
                    .fetch_all(&mut *tx)
                    .await?;
                    lease_ids.extend(locked);
                }
                if !full || lease_ids.len() as i64 >= limit {
                    break lease_ids;
                }
            }
        }
    };
    // Column order matches the RETURNING list below.
    type ClaimRow = (
        String,
        String,
        i64,
        serde_json::Value,
        Option<String>,
        Option<String>,
        Option<i64>,
        i64,
        i64,
    );
    let rows: Vec<ClaimRow> = sqlx::query_as(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns AS target
         SET status = 'running',
             claim_generation = claim_generation + 1,
             lease_deadline_ms = $1
         WHERE target.id = ANY($2)
         RETURNING target.id, target.kind, target.due_at, target.txn, target.cron,
                   target.tz, target.every_ms, target.claim_generation, target.lease_deadline_ms"
    )))
    .bind(now + lease_ms)
    .bind(&lease_ids)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    // UPDATE..RETURNING yields rows in no defined order; restore the
    // candidates' due_at ordering (id tie-break) so claims come back
    // oldest-due-first, matching the pre-RT-018 single-CTE behavior.
    let mut rows = rows;
    rows.sort_by(|a, b| (a.2, &a.0).cmp(&(b.2, &b.0)));
    rows.into_iter()
        .map(
            |(
                id,
                kind,
                due_at,
                txn_json,
                cron,
                tz,
                every_ms,
                lease_generation,
                lease_deadline_ms,
            )| {
                let txn: Transaction = serde_json::from_value(txn_json).map_err(|err| {
                    tracing::error!(error = %err, db, %id, "failed to deserialize scheduled txn");
                    RtDbError::internal("failed to read scheduled txn")
                })?;
                Ok(ClaimedExternalJob {
                    id,
                    kind,
                    due_at,
                    txn,
                    cron,
                    tz,
                    every_ms,
                    lease_generation,
                    lease_deadline_ms,
                })
            },
        )
        .collect()
}

/// The stored txn of one scheduled job (RT-018 finalize scope checks), or
/// `None` when the id does not exist (the caller's fence check reports 404).
pub async fn job_txn(
    pool: &PgPool,
    db: &str,
    id: &str,
) -> Result<Option<serde_json::Value>, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let row: Option<(serde_json::Value,)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT txn FROM \"{schema}\".scheduled_txns WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(txn,)| txn))
}

/// The outcome of an external finalize call (`complete` / `retry` / `fail`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalOutcome {
    /// The work succeeded. One-shots are deleted; recurring jobs advance to
    /// their next due instant (`fired_count` +1).
    Complete,
    /// The work failed transiently: re-arm `pending` at `now + delay_ms` and
    /// record `last_error`. The generation history is preserved.
    Retry { delay_ms: i64 },
    /// The work failed permanently: terminal `error` status + `last_error`.
    Fail,
}

/// Finalizes an externally-claimed job. Guarded by the fencing token: the row
/// must still be `external AND status='running' AND claim_generation = $lease`
/// — anything else (never claimed, already finalized, re-claimed after lease
/// expiry by another worker, or an ordinary internal job) is a `409 CONFLICT`,
/// never a silent no-op. `missing_row` names the 404 case (unknown id).
///
/// Returns the number of missed windows it counted on the row: 0 for a one-shot
/// and for [`ExternalOutcome::Fail`].
#[allow(clippy::too_many_lines)]
pub async fn finalize_external(
    pool: &PgPool,
    db: &str,
    id: &str,
    lease_generation: i64,
    outcome: ExternalOutcome,
    error_text: Option<&str>,
) -> Result<i64, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let mut missed = 0;

    // Shared guard: locate the row and verify the fence in ONE statement so
    // the check and the write are atomic. `rows_affected == 0` means either
    // the id is unknown (404) or the fence failed (409); disambiguate after.
    let affected = match outcome {
        ExternalOutcome::Complete => {
            // Recurring jobs need their next due instant first (cron recompute
            // / interval shift), exactly like the internal finalize path.
            match recurring_row(pool, &schema, id, lease_generation).await? {
                Some((ref kind, cron, tz, every_ms, due_at)) if kind != "oneshot" => {
                    let now = now_ms();
                    missed =
                        missed_windows(kind, cron.as_deref(), every_ms, tz.as_deref(), due_at, now);
                    let next = match (kind.as_str(), cron.as_deref(), tz.as_deref(), every_ms) {
                        ("cron", Some(expr), tz, _) => next_fire(expr, now_ms(), tz)?,
                        ("interval", _, _, Some(every_ms)) => now_ms() + every_ms,
                        _ => {
                            return Err(RtDbError::internal(format!(
                                "invalid scheduled_txns row kind: {kind}"
                            )));
                        }
                    };
                    let res = sqlx::query(AssertSqlSafe(format!(
                        "UPDATE \"{schema}\".scheduled_txns
                         SET status = 'pending', due_at = $3,
                             fired_count = fired_count + 1, last_error = NULL,
                             lease_deadline_ms = NULL, missed_count = missed_count + $4,
                             last_missed_at = CASE WHEN $4 > 0 THEN $5 ELSE last_missed_at END
                         WHERE id = $1 AND external
                           AND status = 'running' AND claim_generation = $2"
                    )))
                    .bind(id)
                    .bind(lease_generation)
                    .bind(next)
                    .bind(missed)
                    .bind(now)
                    .execute(pool)
                    .await?;
                    res.rows_affected() > 0
                }
                Some(_) => {
                    // One-shot complete = same terminal as the internal path:
                    // the row is gone.
                    sqlx::query(AssertSqlSafe(format!(
                        "DELETE FROM \"{schema}\".scheduled_txns
                         WHERE id = $1 AND external
                           AND status = 'running' AND claim_generation = $2"
                    )))
                    .bind(id)
                    .bind(lease_generation)
                    .execute(pool)
                    .await?;
                    true
                }
                None => false,
            }
        }
        ExternalOutcome::Retry { delay_ms } => {
            let now = now_ms();
            let next = now + delay_ms;
            if let Some((kind, cron, tz, every_ms, due_at)) =
                recurring_row(pool, &schema, id, lease_generation).await?
            {
                missed = missed_windows(
                    &kind,
                    cron.as_deref(),
                    every_ms,
                    tz.as_deref(),
                    due_at,
                    next,
                );
            }
            let res = sqlx::query(AssertSqlSafe(format!(
                "UPDATE \"{schema}\".scheduled_txns
                 SET status = 'pending', due_at = $3, last_error = $4,
                     lease_deadline_ms = NULL, missed_count = missed_count + $5,
                     last_missed_at = CASE WHEN $5 > 0 THEN $6 ELSE last_missed_at END
                 WHERE id = $1 AND external
                   AND status = 'running' AND claim_generation = $2"
            )))
            .bind(id)
            .bind(lease_generation)
            .bind(next)
            .bind(error_text)
            .bind(missed)
            .bind(now)
            .execute(pool)
            .await?;
            res.rows_affected() > 0
        }
        ExternalOutcome::Fail => {
            let res = sqlx::query(AssertSqlSafe(format!(
                "UPDATE \"{schema}\".scheduled_txns
                 SET status = 'error', last_error = $3, lease_deadline_ms = NULL
                 WHERE id = $1 AND external
                   AND status = 'running' AND claim_generation = $2"
            )))
            .bind(id)
            .bind(lease_generation)
            .bind(error_text.unwrap_or("failed"))
            .execute(pool)
            .await?;
            res.rows_affected() > 0
        }
    };

    if !affected {
        // Distinguish unknown id (404) from a failed fence (409): the id
        // exists only if the fence is what failed.
        let exists: Option<(i32,)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT 1 FROM \"{schema}\".scheduled_txns WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(pool)
        .await?;
        if exists.is_none() {
            return Err(RtDbError::not_found(format!("schedule {id} not found")));
        }
        return Err(RtDbError::conflict(
            "lease stale — job was re-claimed, finalized, or is not an externally-claimed running job",
        ));
    }
    Ok(missed)
}

/// `RecurringRow` plus the claimed due time.
type ClaimedTiming = (String, Option<String>, Option<String>, Option<i64>, i64);

/// The timing columns of the job `lease_generation` still holds.
async fn recurring_row(
    pool: &PgPool,
    schema: &str,
    id: &str,
    lease_generation: i64,
) -> Result<Option<ClaimedTiming>, RtDbError> {
    Ok(sqlx::query_as(AssertSqlSafe(format!(
        "SELECT kind, cron, tz, every_ms, due_at FROM \"{schema}\".scheduled_txns
         WHERE id = $1 AND external
           AND status = 'running' AND claim_generation = $2"
    )))
    .bind(id)
    .bind(lease_generation)
    .fetch_optional(pool)
    .await?)
}

/// Finalizes a recurring (cron/interval) job after a successful fire: back to
/// `pending` at `next_due`, bump `fired_count`, clear `last_error`. `missed`
/// is the count of windows that elapsed before this fire (0 for the common
/// case of firing on normal poll cadence) — when nonzero, it accumulates
/// into `missed_count` and stamps `last_missed_at`; when zero, both are left
/// untouched so a job's missed-window history survives a subsequent
/// on-time fire.
pub async fn finalize_recurring_next(
    pool: &PgPool,
    db: &str,
    id: &str,
    next_due: i64,
    missed: i64,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    if missed > 0 {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{schema}\".scheduled_txns
             SET status = 'pending', due_at = $2, fired_count = fired_count + 1, last_error = NULL, timeouts = 0,
                 missed_count = missed_count + $3, last_missed_at = $4
             WHERE id = $1 AND status = 'running'"
        )))
        .bind(id)
        .bind(next_due)
        .bind(missed)
        .bind(now_ms())
        .execute(pool)
        .await?;
    } else {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{schema}\".scheduled_txns
             SET status = 'pending', due_at = $2, fired_count = fired_count + 1, last_error = NULL,
                 timeouts = 0
             WHERE id = $1 AND status = 'running'"
        )))
        .bind(id)
        .bind(next_due)
        .execute(pool)
        .await?;
    }
    Ok(())
}

pub async fn mark_error(pool: &PgPool, db: &str, id: &str, msg: &str) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    if let Err(e) = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns SET status = 'error', last_error = $2, timeouts = 0 \
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(msg)
    .execute(pool)
    .await
    {
        tracing::warn!(db = %db, id = %id, error = %e, "scheduled_txns mark_error write failed");
        return Err(e.into());
    }
    Ok(())
}

/// Returns a claimed job to `pending`, due at `due_at`, after a transient
/// fault stopped its fire.
pub(crate) async fn defer_claimed(
    pool: &PgPool,
    db: &str,
    id: &str,
    due_at: i64,
    reason: &str,
    missed: i64,
    timed_out: bool,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns \
         SET status = 'pending', due_at = $2, last_error = $3, timeouts = timeouts + $6, missed_count = missed_count + $4, \
             last_missed_at = CASE WHEN $4 > 0 THEN $5 ELSE last_missed_at END \
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(due_at)
    .bind(format!("will retry: {reason}"))
    .bind(missed)
    .bind(now_ms())
    .bind(i32::from(timed_out))
    .execute(pool)
    .await?;
    Ok(())
}

/// Whether the job's last fire that ran to an end outlasted the write bound.
pub(crate) async fn has_timed_out(pool: &PgPool, db: &str, id: &str) -> Result<bool, RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    let timeouts: Option<i32> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT timeouts FROM \"{schema}\".scheduled_txns WHERE id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    Ok(timeouts.is_some_and(|n| n > 0))
}

/// Returns a claimed job to `pending` with its due time and history untouched,
/// for a fire the quiesce fence refused.
pub(crate) async fn release_claimed(pool: &PgPool, db: &str, id: &str) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns SET status = 'pending' \
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Reschedules a recurring (cron/interval) job whose execution FAILED: advance
/// `due_at` to the next fire and record `last_error`, but stay `pending` so
/// the job keeps firing (unlike `mark_error`, which stops it). `fired_count`
/// is NOT bumped — it counts successful fires only.
pub async fn reschedule_recurring_error(
    pool: &PgPool,
    db: &str,
    id: &str,
    next_due: i64,
    msg: &str,
    missed: i64,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let schema = pg_schema(db);
    if let Err(e) = sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".scheduled_txns
         SET status = 'pending', due_at = $2, last_error = $3, timeouts = 0,
             missed_count = missed_count + $4,
             last_missed_at = CASE WHEN $4 > 0 THEN $5 ELSE last_missed_at END
         WHERE id = $1 AND status = 'running'"
    )))
    .bind(id)
    .bind(next_due)
    .bind(msg)
    .bind(missed)
    .bind(now_ms())
    .execute(pool)
    .await
    {
        tracing::warn!(db = %db, id = %id, error = %e, "scheduled_txns reschedule_recurring_error write failed");
        return Err(e.into());
    }
    Ok(())
}

/// Delays before the first later attempts; the last one repeats.
const WRITE_BACKOFF_SECS: [u64; 5] = [1, 2, 4, 8, 16];

/// Runs `write`, the bookkeeping that takes a claimed row out of `running`. The
/// fault that stopped the fire may stop this write too, and a row left
/// `running` is not claimed again before a restart, so a failure is retried off
/// the caller's turn until it succeeds, the database is gone, or this replica
/// loses the lease it held when the retry began. `write` must be guarded on
/// `status = 'running'`.
pub(crate) async fn write_claim<F, Fut>(
    pool: PgPool,
    db: String,
    id: String,
    lease_lost: Option<Arc<AtomicBool>>,
    write: F,
) where
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<(), RtDbError>> + Send,
{
    let Err(err) = write().await else {
        return;
    };
    tracing::warn!(db, id, error = %err, "writing a claimed row failed; retrying");
    let lost = move || {
        lease_lost
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    };
    let lost_at_start = lost();
    tokio::spawn(async move {
        let mut step = 0;
        loop {
            tokio::time::sleep(Duration::from_secs(WRITE_BACKOFF_SECS[step])).await;
            step = (step + 1).min(WRITE_BACKOFF_SECS.len() - 1);
            if !lost_at_start && lost() {
                tracing::warn!(db, id, "lease lost; the new owner recovers the claimed row");
                return;
            }
            if write().await.is_ok()
                || matches!(crate::db::database_exists(&pool, &db).await, Ok(false))
            {
                return;
            }
        }
    });
}

/// Gives back a claim the committer never accepted.
async fn release_unsent(pool: &PgPool, db: &str, req: CommitterRequest) {
    match req {
        CommitterRequest::RunScheduled { id, .. } => release_job(pool, db, id).await,
        CommitterRequest::RunWorkflowAdvance { row, .. } => release_run(pool, db, row.id).await,
        _ => {}
    }
}

/// [`release_claimed`] with [`write_claim`]'s retry.
async fn release_job(pool: &PgPool, db: &str, id: String) {
    let (p, d, job) = (pool.clone(), db.to_string(), id.clone());
    write_claim(pool.clone(), db.to_string(), id, None, move || {
        let (p, d, job) = (p.clone(), d.clone(), job.clone());
        async move { release_claimed(&p, &d, &job).await }
    })
    .await;
}

/// `workflows::release_claimed` with [`write_claim`]'s retry.
async fn release_run(pool: &PgPool, db: &str, id: String) {
    let (p, d, run) = (pool.clone(), db.to_string(), id.clone());
    write_claim(pool.clone(), db.to_string(), id, None, move || {
        let (p, d, run) = (p.clone(), d.clone(), run.clone());
        async move { crate::workflows::release_claimed(&p, &d, &run).await }
    })
    .await;
}

/// The scheduler found its database gone. A replica that did not take the
/// delete still holds the committer, which would otherwise keep the name.
async fn retire_committer(db: &str, committer_tx: &Sender<CommitterRequest>) {
    tracing::info!(db = %db, "scheduler: database removed, exiting");
    let _ = committer_tx.send(CommitterRequest::Shutdown).await;
}

use tokio::sync::mpsc::Sender;
use tokio::time::Duration;

use crate::committer::CommitterRequest;

#[cfg(any(test, feature = "test-support"))]
static SCHEDULER_READY: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-support"))]
static SCHEDULER_TRACE: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, Vec<String>>>,
> = std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-support"))]
fn trace_scheduler(db: &str, event: impl Into<String>) {
    let mut traces = SCHEDULER_TRACE
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let entries = traces.entry(db.to_string()).or_default();
    entries.push(event.into());
    if entries.len() > 128 {
        entries.remove(0);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_scheduler_trace(db: &str) -> Vec<String> {
    SCHEDULER_TRACE
        .get()
        .and_then(|traces| {
            traces
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get(db)
                .cloned()
        })
        .unwrap_or_default()
}

#[cfg(any(test, feature = "test-support"))]
fn mark_scheduler_ready(db: &str) {
    SCHEDULER_READY
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(db.to_string());
    trace_scheduler(
        db,
        format!("ready thread={:?}", std::thread::current().id()),
    );
}

#[cfg(any(test, feature = "test-support"))]
pub async fn wait_scheduler_ready(db: &str, timeout: std::time::Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let ready = SCHEDULER_READY.get().is_some_and(|slot| {
            slot.lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains(db)
        });
        if ready {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep((deadline - now).min(std::time::Duration::from_millis(10))).await;
    }
}

/// Maximum sleep between wakes when a db has at least one pending (future) job.
/// Bounds the latency of a job inserted with a sooner `due_at` than the current
/// sleep target (the loop re-reads the min `due_at` each wake, so this only
/// costs an occasional early wake).
const MAX_SLEEP: Duration = Duration::from_secs(2);

/// Waits out a failed claim. Breaks once the committer is gone: due rows keep
/// the loop from reaching its other exit check.
async fn back_off(committer_tx: &Sender<CommitterRequest>) -> ControlFlow<()> {
    tokio::select! {
        _ = tokio::time::sleep(MAX_SLEEP) => ControlFlow::Continue(()),
        _ = committer_tx.closed() => ControlFlow::Break(()),
    }
}

/// A quiesced database refuses every claim until release, which is expected.
fn log_claim_error(db: &str, table: &str, err: &RtDbError) {
    match err.code {
        crate::error::ErrorCode::ReadOnly => {
            tracing::debug!(db, table, "scheduler: claim skipped, database quiesced")
        }
        crate::error::ErrorCode::Conflict => {
            tracing::warn!(db, table, "scheduler: claim timed out; retrying")
        }
        _ => tracing::error!(db, table, error = %err, "scheduler: claim_due failed"),
    }
}

/// The per-db scheduler loop. Owns recovery on start (both `scheduled_txns`
/// and, since FM-29, `workflows`: ensure tables + reset orphaned `running`
/// rows), then repeatedly: read the nearest due time across BOTH tables,
/// sleep until it (capped), claim due rows from each table that has them,
/// and enqueue each as a fire-and-forget `RunScheduled` /
/// `RunWorkflowAdvance` on the committer channel. Exits when the committer
/// channel closes (its task died) — the next request to this db respawns
/// both.
///
/// A fire re-arms its row only when the committer's arm runs, so each request
/// carries a `Notify` that ends the current sleep once the arm has returned.
///
/// ARC-102: when a table's `next_due` reports nothing due (either `None` =
/// no rows, or a future due time), the loop skips THAT table's `claim_due`
/// query entirely — there is nothing to claim. This removes the heavier
/// `UPDATE … FOR UPDATE SKIP LOCKED` write from every poll on a db whose
/// nearest job is not yet due (the idle write-every-2s the audit flagged).
/// The `next_due` reads still run at the `MAX_SLEEP` cadence so a
/// newly-inserted due job is caught; that cadence bounds how late a new row is
/// seen, not how often a known one fires.
pub async fn run_scheduler(pool: PgPool, db: String, committer_tx: Sender<CommitterRequest>) {
    if let Err(err) = ensure_table(&pool, &db).await {
        tracing::error!(db = %db, error = %err, "scheduler: ensure_table failed");
    }
    if let Err(err) = reset_running(&pool, &db).await {
        tracing::error!(db = %db, error = %err, "scheduler: reset_running failed");
    }
    if let Err(err) = crate::workflows::ensure_table(&pool, &db).await {
        tracing::error!(db = %db, error = %err, "scheduler: workflows ensure_table failed");
    }
    if let Err(err) = crate::workflows::reset_running(&pool, &db).await {
        tracing::error!(db = %db, error = %err, "scheduler: workflows reset_running failed");
    }
    #[cfg(any(test, feature = "test-support"))]
    mark_scheduler_ready(&db);
    let wake = Arc::new(Notify::new());
    loop {
        // `claim_sched`/`claim_wf` are true only when THAT table actually has
        // something due; in all other cases its claim_due query is skipped
        // (ARC-102 per-table). The wake target is the min of the two tables'
        // nearest due times.
        let sched_next = next_due(&pool, &db).await;
        let wf_next = crate::workflows::next_due(&pool, &db).await;
        #[cfg(any(test, feature = "test-support"))]
        trace_scheduler(
            &db,
            format!(
                "poll now={} sched={sched_next:?} workflows={wf_next:?}",
                now_ms()
            ),
        );
        // Per-table error handling mirrors the single-table loop this
        // replaced: a failed read may mean the db was dropped (DROP SCHEMA)
        // out from under this scheduler — exit cleanly in that case; else
        // log per table and degrade that table to "nothing known this tick"
        // while the other still participates in the wake/claim decisions.
        if sched_next.is_err() || wf_next.is_err() {
            if matches!(crate::db::database_exists(&pool, &db).await, Ok(false)) {
                retire_committer(&db, &committer_tx).await;
                return;
            }
            for (table, res) in [("scheduled_txns", &sched_next), ("workflows", &wf_next)] {
                if let Err(err) = res {
                    tracing::error!(db = %db, table, error = %err, "scheduler: next_due failed");
                }
            }
        }
        let now = now_ms();
        let claim_sched = matches!(sched_next, Ok(Some(due)) if due <= now);
        let claim_wf = matches!(wf_next, Ok(Some(due)) if due <= now);
        let nearest = [sched_next.ok().flatten(), wf_next.ok().flatten()]
            .into_iter()
            .flatten()
            .min();
        let sleep = match nearest {
            Some(due) if due <= now => Duration::ZERO,
            // Future work: re-check at the 2s cadence so a newly-inserted
            // sooner item is picked up quickly, but skip the zero-row
            // claim_due queries. ARC-102.
            Some(due) => Duration::from_millis((due - now) as u64).min(MAX_SLEEP),
            // Nothing pending in either table: poll at MAX_SLEEP so a
            // newly-inserted due item is caught promptly, but skip the
            // claim_due writes. ARC-102.
            None => MAX_SLEEP,
        };
        if !sleep.is_zero() {
            // Select on the committer channel close so the longer IDLE_SLEEP
            // can't delay exit detection — a closed channel means the committer
            // task is gone and this scheduler is useless.
            tokio::select! {
                _ = tokio::time::sleep(sleep) => {}
                _ = wake.notified() => {}
                _ = committer_tx.closed() => {
                    tracing::debug!(db = %db, "scheduler: committer channel closed, exiting");
                    return;
                }
            }
        }
        // One back-off per pass, so both tables are polled once per interval.
        let mut claim_failed = false;
        if claim_sched {
            let admission_epoch = match crate::db::admission_epoch(&pool).await {
                Ok(epoch) => epoch,
                Err(err) => {
                    tracing::warn!(db = %db, error = %err, "scheduler: admission epoch read failed");
                    continue;
                }
            };
            let now = now_ms();
            #[cfg(any(test, feature = "test-support"))]
            trace_scheduler(
                &db,
                format!(
                    "claim_start now={now} epoch={admission_epoch} quiesce={:?}",
                    crate::db::quiesce_admission(&pool, &db).await
                ),
            );
            let claimed =
                match claim_due_with_epoch(&pool, &db, now, CLAIM_BATCH, admission_epoch).await {
                    Ok(jobs) => {
                        #[cfg(any(test, feature = "test-support"))]
                        trace_scheduler(&db, format!("claim_ok count={}", jobs.len()));
                        jobs
                    }
                    Err(err) => {
                        #[cfg(any(test, feature = "test-support"))]
                        trace_scheduler(&db, format!("claim_error {err:?}"));
                        if matches!(crate::db::database_exists(&pool, &db).await, Ok(false)) {
                            retire_committer(&db, &committer_tx).await;
                            return;
                        }
                        log_claim_error(&db, "scheduled_txns", &err);
                        claim_failed = true;
                        Vec::new()
                    }
                };
            let mut jobs = claimed.into_iter();
            while let Some(job) = jobs.next() {
                let req = CommitterRequest::RunScheduled {
                    id: job.id,
                    kind: job.kind,
                    txn: Box::new(job.txn),
                    cron: job.cron,
                    every_ms: job.every_ms,
                    tz: job.tz,
                    due_at: job.due_at,
                    enqueuer: job.enqueuer,
                    enqueuer_token: job.enqueuer_token,
                    admission_epoch,
                    wake: wake.clone(),
                };
                if let Err(unsent) = committer_tx.send(req).await {
                    // Committer task is gone; this scheduler is now useless.
                    tracing::warn!(db = %db, "scheduler: committer channel closed, exiting");
                    release_unsent(&pool, &db, unsent.0).await;
                    for job in jobs {
                        release_job(&pool, &db, job.id).await;
                    }
                    return;
                }
            }
        }
        if claim_wf {
            let admission_epoch = match crate::db::admission_epoch(&pool).await {
                Ok(epoch) => epoch,
                Err(err) => {
                    tracing::warn!(db = %db, error = %err, "scheduler: admission epoch read failed");
                    continue;
                }
            };
            let now = now_ms();
            let claimed_wf = match crate::workflows::claim_due_with_epoch(
                &pool,
                &db,
                now,
                CLAIM_BATCH,
                admission_epoch,
            )
            .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    if matches!(crate::db::database_exists(&pool, &db).await, Ok(false)) {
                        retire_committer(&db, &committer_tx).await;
                        return;
                    }
                    #[cfg(any(test, feature = "test-support"))]
                    trace_scheduler(&db, format!("claim_error {err:?}"));
                    log_claim_error(&db, "workflows", &err);
                    claim_failed = true;
                    Vec::new()
                }
            };
            let mut rows = claimed_wf.into_iter();
            while let Some(row) = rows.next() {
                let req = CommitterRequest::RunWorkflowAdvance {
                    row: Box::new(row),
                    admission_epoch,
                    wake: wake.clone(),
                };
                if let Err(unsent) = committer_tx.send(req).await {
                    tracing::warn!(db = %db, "scheduler: committer channel closed, exiting");
                    release_unsent(&pool, &db, unsent.0).await;
                    for row in rows {
                        release_run(&pool, &db, row.id).await;
                    }
                    return;
                }
            }
        }
        if claim_failed && back_off(&committer_tx).await.is_break() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-07-23T12:00:00Z = 1784808000000 ms (a Thursday). A fixed anchor so
    /// the minute/hour/day math is deterministic.
    const ANCHOR_MS: i64 = 1_784_808_000_000;

    #[test]
    fn every_5_minutes_not_seconds() {
        // `*/5 * * * *` must mean every 5 MINUTES (min-first), not every 5
        // seconds. The next fire after 12:00:00Z is 12:05:00Z = +300000 ms.
        let next = next_fire("*/5 * * * *", ANCHOR_MS, None).unwrap();
        assert_eq!(next - ANCHOR_MS, 300_000);
    }

    #[test]
    fn weekdays_at_9am_from_thursday() {
        // 2026-07-23 is a Thursday. `0 9 * * 1-5` next fires 2026-07-24 09:00Z.
        let next = next_fire("0 9 * * 1-5", ANCHOR_MS, None).unwrap();
        assert_eq!(next - ANCHOR_MS, 21 * 3600 * 1000); // +21h → Fri 09:00
    }

    #[test]
    fn rejects_garbage() {
        assert!(next_fire("not a cron", ANCHOR_MS, None).is_err());
    }

    #[test]
    fn next_is_strictly_after_now() {
        let next = next_fire("* * * * *", ANCHOR_MS, None).unwrap();
        assert!(next > ANCHOR_MS);
    }

    #[test]
    fn timezone_evaluates_local_wall_clock_and_rejects_unknown_zone() {
        // 2026-07-23 12:00Z is 08:00 in New York during daylight time.
        // The next 09:00 local fire is 13:00Z, one hour later.
        let next = next_fire("0 9 * * *", ANCHOR_MS, Some("America/New_York")).unwrap();
        assert_eq!(next - ANCHOR_MS, 3_600_000);
        let err = next_fire("0 9 * * *", ANCHOR_MS, Some("Mars/Phobos"))
            .expect_err("unknown IANA timezone must be rejected");
        assert_eq!(err.code, crate::error::ErrorCode::BadRequest);
    }

    #[test]
    fn now_ms_is_available() {
        // Sanity: the helper imports compile against the real clock helper.
        let _ = now_ms();
    }

    #[test]
    fn missed_windows_interval_zero_when_on_time() {
        // Firing exactly at (or before) the due time is never "missed".
        assert_eq!(missed_windows_interval(ANCHOR_MS, ANCHOR_MS, 5_000), 0);
        assert_eq!(missed_windows_interval(ANCHOR_MS, ANCHOR_MS - 1, 5_000), 0);
        // A fire a few ms late (normal poll cadence) is not a missed window.
        assert_eq!(missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 1, 5_000), 0);
        assert_eq!(
            missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 4_999, 5_000),
            0
        );
    }

    #[test]
    fn missed_windows_interval_counts_elapsed_windows() {
        // Exactly one every_ms late (T + 5000): this fire IS the T+5000
        // window running late, not an extra missed one on top of it -> 0.
        assert_eq!(
            missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 5_000, 5_000),
            0
        );
        // One tick past that: the T+5000 window has now also elapsed before
        // this (T+10000-due) fire -> 1 missed window.
        assert_eq!(
            missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 5_001, 5_000),
            1
        );
        // T+5000 and T+10000 elapsed before a fire at T+15000 -> 2 missed.
        assert_eq!(
            missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 15_000, 5_000),
            2
        );
    }

    #[test]
    fn missed_windows_interval_guards_nonpositive_every_ms() {
        assert_eq!(missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 10_000, 0), 0);
        assert_eq!(
            missed_windows_interval(ANCHOR_MS, ANCHOR_MS + 10_000, -5),
            0
        );
    }

    #[test]
    fn missed_windows_cron_zero_when_on_time() {
        // Firing right at the due minute boundary: no windows elapsed before it.
        let n = missed_windows_cron("* * * * *", ANCHOR_MS, ANCHOR_MS + 1, None);
        assert_eq!(n, 0);
    }

    #[test]
    fn missed_windows_cron_counts_elapsed_minutes() {
        // `* * * * *` due at ANCHOR_MS; fired one hour late -> the ~59 minute
        // boundaries strictly between due and now were skipped, not the fire
        // in progress itself.
        let n = missed_windows_cron("* * * * *", ANCHOR_MS, ANCHOR_MS + 3_600_000, None);
        assert_eq!(n, 59);
    }

    #[test]
    fn missed_windows_cron_returns_zero_on_bad_expr() {
        assert_eq!(
            missed_windows_cron("not a cron", ANCHOR_MS, ANCHOR_MS + 3_600_000, None),
            0
        );
        assert_eq!(
            missed_windows_cron(
                "* * * * *",
                ANCHOR_MS,
                ANCHOR_MS + 3_600_000,
                Some("Mars/Phobos")
            ),
            0
        );
    }

    #[test]
    fn resolve_when_after_ms_saturates_instead_of_wrapping_into_the_past() {
        let when = ScheduleWhen::AfterMs { ms: i64::MAX };
        let (_, due, ..) = resolve_when(when, ANCHOR_MS).unwrap();
        assert_eq!(due, i64::MAX);
    }

    #[test]
    fn resolve_when_interval_first_due_is_one_interval_out() {
        let (kind, due, cron, every_ms, tz) =
            resolve_when(ScheduleWhen::Interval { every_ms: 5_000 }, ANCHOR_MS).unwrap();
        assert_eq!(kind, "interval");
        assert_eq!(due, ANCHOR_MS + 5_000);
        assert!(cron.is_none());
        assert_eq!(every_ms, Some(5_000));
        assert!(tz.is_none());
    }

    #[test]
    fn resolve_when_interval_rejects_non_positive() {
        for bad in [0i64, -1] {
            let err = resolve_when(ScheduleWhen::Interval { every_ms: bad }, ANCHOR_MS)
                .expect_err("non-positive everyMs must be rejected");
            assert_eq!(err.code, crate::error::ErrorCode::BadRequest);
        }
    }

    #[test]
    fn resolve_when_interval_rejects_over_cap() {
        let err = resolve_when(
            ScheduleWhen::Interval {
                every_ms: MAX_EVERY_MS + 1,
            },
            ANCHOR_MS,
        )
        .expect_err("over-cap everyMs must be rejected");
        assert_eq!(err.code, crate::error::ErrorCode::BadRequest);
        // The cap itself is in-bounds.
        assert!(
            resolve_when(
                ScheduleWhen::Interval {
                    every_ms: MAX_EVERY_MS
                },
                ANCHOR_MS
            )
            .is_ok()
        );
    }
}
