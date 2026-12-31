//! Transaction execution — the write path. A `Transaction` is an ordered list of
//! steps (`Insert`/`Patch`/`Replace`/`Delete`/`ExpectVersion`/`ExpectAbsent`/
//! `Upsert`/`Undelete`) plus the predicate-driven bulk steps
//! `PatchByQuery`/`DeleteByQuery`, the scheduler control-flow steps
//! `Schedule`/`CancelSchedule`, which target the scheduler's `scheduled_txns`
//! table rather than document tables, and the workflow control-flow steps
//! `StartWorkflow`/`CancelWorkflow`, which target the per-db `workflows` table
//! the same way (FM-29).
//! Executes READ COMMITTED with no row locking and MUST run inside the
//! committer's serialized turn (never call `execute_txn` outside it). Row
//! visibility composes the client filter with `ownerField`/`collaboratorsField`/
//! `authorize` so an interactive caller touches only rows it could read;
//! `MAX_STEPS` (1024) bounds step count and `MAX_BY_QUERY_ROWS` (1000) bounds
//! rows per by-query step. Hard deletes expand app-level `onDelete` cascades
//! (`cascade`/`restrict`/`setNull`) inside the same sqlx tx, and `softDelete`
//! tables stamp `deleted_at` instead of removing the row (FM-33).

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use sqlx::{Connection, PgPool};
use tracing::Instrument;

use crate::auth::PrincipalCtx;
use crate::db::now_ms;
use crate::ddl::pg_schema;
use crate::error::{ErrorCode, RtDbError};
use crate::schema::SchemaDef;

// ARC-202: the wire types this module used to define live in `dsl.rs` now;
// re-exported so every `crate::txn::` path (and the integration tests'
// `rtdb_server::txn::` paths) keep resolving unchanged.
pub use crate::dsl::{EqBind, Step, Transaction, row_visible_to};
pub(crate) use crate::dsl::{eq_bind_for, eq_binds};

/// Maximum number of steps in a single transaction. A hard ceiling that bounds
/// how much work one serialized committer turn can do. Raised from 256 → 1024
/// (4× headroom) so reactive multi-writer apps can batch larger atomic units.
/// For bulk operations over many rows, prefer `PatchByQuery`/`DeleteByQuery`
/// (one step, server-side row cap) over unrolling per-id steps — that keeps a
/// txn under this limit AND avoids client-side read-all-then-patch patterns.
/// Raise further only if a measured workload genuinely needs >1024 atomic steps.
pub const MAX_STEPS: usize = 1024;

/// RT-058: longest accepted caller `idempotencyKey`, in bytes. The dedup
/// table's primary-key btree cannot index an entry past about 2.7 KB, so an
/// unbounded key surfaced as a 500 from Postgres. The stored key also carries
/// the principal scope, which this bound leaves ample headroom for.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 256;

/// Recursive step count; the total tree must stay within `MAX_STEPS`. Thin
/// wrapper over [`par_rt_db_core::engine::count_steps`] (ARC-004 follow-up) —
/// see its doc comment for the full recursion semantics.
/// `insertOnly` gate: a step that modifies or removes an existing row of an
/// append-only table fails with `SCHEMA_VIOLATION` unless the caller is the
/// admin owner-bypass. Runs per top-level step only, so schema-driven
/// removals (`onDelete` cascade, TTL reaping) that never pass through here
/// stay sanctioned.
fn enforce_insert_only(
    ctx: &PrincipalCtx,
    schema: &SchemaDef,
    table: &str,
    step: &Step,
) -> Result<(), RtDbError> {
    let mutates_existing = matches!(
        step,
        Step::Patch { .. }
            | Step::AdjustCounter { .. }
            | Step::Replace { .. }
            | Step::Delete { .. }
            | Step::Undelete { .. }
            | Step::Upsert { .. }
            | Step::UpsertMany { .. }
            | Step::PatchByQuery { .. }
            | Step::DeleteByQuery { .. }
    );
    if !mutates_existing || ctx.admin {
        return Ok(());
    }
    if schema.tables.get(table).is_some_and(|def| def.insert_only) {
        return Err(RtDbError::schema(format!(
            "table '{table}' is insertOnly: only insert and insertMany are allowed"
        )));
    }
    Ok(())
}

pub(crate) fn count_steps(txn: &Transaction) -> usize {
    par_rt_db_core::engine::count_steps(txn)
}

/// Hard cap on the number of rows a single `PatchByQuery`/`DeleteByQuery` step
/// may touch. A per-step safety backstop (these steps can affect many rows,
/// unlike the per-id steps which touch one): it bounds one serialized committer
/// turn and prevents a wildcard filter from sweeping an entire table. A step
/// whose match set exceeds its `limit` patches/deletes exactly `limit` and
/// reports `truncated: true` so the caller can re-run (the cron archiver
/// pattern). The step's optional `limit` is clamped to this ceiling; `None`
/// means "use this default". For the admin `max_affected_docs` guardrail
/// (`worst_case_affected`) a step with no `limit` counts as this ceiling, so
/// it exceeds the default 100 budget until it carries a smaller `limit`.
pub(crate) const MAX_BY_QUERY_ROWS: u32 = 1000;

/// Hard cap on the number of by-query (`PatchByQuery`/`DeleteByQuery`) steps a
/// single transaction may contain. Each such step can sweep up to
/// `MAX_BY_QUERY_ROWS` rows, so without a step-count cap the worst-case
/// committer turn would be `MAX_STEPS * MAX_BY_QUERY_ROWS` (~1,000,000 rows) —
/// enough to stall the single-writer for a database for the duration and starve
/// every other writer/subscription on it. This const composes with
/// [`MAX_AFFECTED_ROWS_PER_TXN`] to bound the aggregate; the check runs before
/// any step executes so an over-cap txn never partially commits. SEC-104.
pub const MAX_BY_QUERY_STEPS_PER_TXN: usize = 16;

/// Aggregate worst-case affected-document budget for a single transaction: a
/// hard ceiling on [`worst_case_affected`] (per-id steps count 1 each; each
/// by-query step counts up to its `limit`, default `MAX_BY_QUERY_ROWS`).
/// Checked before execution so an over-budget txn commits nothing. This is the
/// single-writer stall bound — one `/api/mutate` cannot monopolize the
/// serialized committer turn. SEC-104.
pub const MAX_AFFECTED_ROWS_PER_TXN: usize = 10_000;

/// Hard cap on the number of rows one initiating delete step's `onDelete`
/// cascade may touch (FM-33) — children stamped/deleted/nulled plus the
/// initiator itself, one shared counter across every row of a `DeleteByQuery`
/// step. Cascades are not `Step`s, so neither the admin step-count cap nor
/// `MAX_AFFECTED_ROWS_PER_TXN`'s per-step estimate sees them — this const is
/// their bound (same philosophy as `MAX_BY_QUERY_ROWS`). Over → `conflict`,
/// txn aborts atomically.
pub(crate) const MAX_CASCADE_ROWS: usize = 10_000;

/// Per-statement timeout (ms) applied to every committer turn via
/// `SET LOCAL statement_timeout` inside the `execute_txn_with_side` transaction. Bounds
/// a pathological scan that escapes the row budget (e.g. a filter over an
/// unindexed field) so it aborts this transaction rather than stalling the
/// single-writer for the whole database. `SET LOCAL` scopes the value to this
/// transaction and reverts on commit/rollback, so it never leaks to other pool
/// users. SEC-104.
pub(crate) const STATEMENT_TIMEOUT_MS: u64 = 60_000;

/// The kind of write a step performed on a document. Recorded in `WriteSet.ops`
/// so downstream consumers (e.g. the activity feed) can stream what happened
/// without re-deriving it from the step list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpKind {
    Insert,
    Patch,
    Replace,
    Delete,
    Upsert,
}

/// A single document write recorded by a transaction, with its op kind.
/// `Deserialize` (Stage 4c): a forwarded write's reply carries the owner's
/// `TxnOutcome` back to the origin replica.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DocOp {
    pub table: String,
    pub id: String,
    pub kind: OpKind,
}

/// The tables and documents a committed transaction wrote. `tables` drives
/// table-level subscription invalidation; `docs` — the `(table, id)` of every
/// written document — lets point-read subscriptions skip re-runs that don't
/// touch their document (see `subs::ReadSet`). `ops` records each write's
/// `OpKind` for the activity feed. `doc_values` carries, per written
/// `(table, id)`, the doc as it stood at txn START (`before`) and at txn END
/// (`after`); this lets `fan_out` decide whether a written doc crossed an
/// `Indexed` subscription's eq-prefix/range window, so a write to an
/// unrelated document can be skipped (see `subs::IndexedRead`).
///
/// Server-internal: the wire transports send only `TxnOutcome.results`, never
/// `write_set`. `doc_values` is `#[serde(skip)]` so it can never leak on the
/// wire even if `WriteSet` is serialized for logging/diagnostics.
///
/// `WriteSet` does NOT derive `Eq`: `serde_json::Map` is not `Eq` (JSON values
/// admit NaN-ish comparisons), and the derive is unused — no code compares
/// `WriteSet` with structural equality. `PartialEq` stays (all fields impl it).
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WriteSet {
    pub tables: BTreeSet<String>,
    pub docs: BTreeSet<(String, String)>,
    pub ops: Vec<DocOp>,
    #[serde(skip)]
    pub doc_values: BTreeMap<(String, String), DocValues>,
    /// The owner of each row this transaction deleted without writing it first,
    /// so `change_log::append` can record it (RT-421). Never the body: a
    /// batch of deletes is bounded by rows, not bytes (RT-620).
    #[serde(skip)]
    pub deleted_owners: BTreeMap<(String, String), String>,
}

/// Per written `(table, id)`: the doc as it stood at txn START (`before`,
/// `None` when the doc was created inside this txn) and at txn END (`after`,
/// `None` when the doc was deleted inside this txn). Consumed only by
/// `subs::fan_out` to decide whether a written doc affects an `Indexed` or
/// `Ordered` subscription; never sent on the wire.
///
/// `created_at` is the row's creation timestamp — immutable after insert, and
/// NOT part of the stored `doc` body (it is a system column merged in at read
/// time). `subs::OrderedRead` needs it because every query's sort order ends
/// in `created_at, id`, so ranking a written doc against a top-N boundary is
/// impossible without it. `None` = not captured (e.g. a `Delete`, which
/// records no values), which `subs` treats as "unrankable ⇒ re-run".
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DocValues {
    pub before: Option<serde_json::Map<String, serde_json::Value>>,
    pub after: Option<serde_json::Map<String, serde_json::Value>>,
    pub created_at: Option<i64>,
}

impl WriteSet {
    /// Records that the transaction wrote document `id` in `table` as `kind`.
    pub(crate) fn touch(&mut self, table: &str, id: &str, kind: OpKind) {
        self.tables.insert(table.to_string());
        self.docs.insert((table.to_string(), id.to_string()));
        self.ops.push(DocOp {
            table: table.to_string(),
            id: id.to_string(),
            kind,
        });
    }

    /// Records a delete of `(table, id)`, whose `ownerField` held `owner`.
    pub(crate) fn capture_delete(&mut self, table: &str, id: &str, owner: Option<String>) {
        let key = (table.to_string(), id.to_string());
        // An earlier touch already holds the txn-start state (or shows the row
        // was created here), so this owner is not the pre-image's.
        if !self.doc_values.contains_key(&key)
            && let Some(owner) = owner
        {
            self.deleted_owners.insert(key, owner);
        }
        self.capture_doc(table, id, None, Some(None), None);
    }

    /// Who owned `key` through `field` when the transaction started, `None`
    /// when the transaction created the row or never read its owner.
    pub(crate) fn pre_owner(&self, key: &(String, String), field: &str) -> Option<&str> {
        self.doc_values
            .get(key)
            .and_then(|values| values.before.as_ref())
            .and_then(|before| before.get(field)?.as_str())
            .or_else(|| self.deleted_owners.get(key).map(String::as_str))
    }

    /// Folds a later, separately committed write set into this one.
    pub(crate) fn absorb(&mut self, mut later: WriteSet) {
        self.tables.append(&mut later.tables);
        self.docs.append(&mut later.docs);
        self.ops.append(&mut later.ops);
        for (key, values) in later.doc_values {
            match self.doc_values.entry(key) {
                Entry::Occupied(mut entry) => entry.get_mut().after = values.after,
                Entry::Vacant(entry) => {
                    entry.insert(values);
                }
            }
        }
    }

    /// Records the NET before/after state of `(table, id)` for `fan_out`'s
    /// `Indexed` skip decision. The net effect collapses a doc touched by
    /// several steps in one txn into one entry — the EARLIEST `before` (the
    /// first touch's pre-state) and the LATEST `after` (the last touch's
    /// post-state).
    ///
    /// `before`: `None` = this step records no before-state (used by `Delete`,
    ///   which never captures a value); `Some(None)` = the doc was created in
    ///   this txn (Insert / Upsert-insert); `Some(Some(map))` = the doc's
    ///   pre-state (Patch / Replace / Upsert-update fetched body). Applied
    ///   ONLY on the FIRST touch of `(table, id)` — the entry's `before` is
    ///   frozen at first capture so a later step in the same txn cannot
    ///   overwrite it (preserves the earliest pre-state, e.g. an Insert
    ///   followed by a Patch stays `before = None` = created).
    ///
    /// `after`: symmetric to `before` — `None` = this step records no
    ///   after-state; `Some(None)` = the doc was deleted (Delete); `Some(map)` =
    ///   the post-state. On an existing entry a `Some(_)` ALWAYS overwrites
    ///   (latest post-state wins), so a `Delete` following an earlier write of
    ///   the same id in this txn reliably clears `after` to `None`. Without
    ///   that, a stale `Some` after-state could make `fan_out` skip a `count`
    ///   subscription whose matching set shrank when the doc was removed — a
    ///   missed push.
    ///
    /// `created_at`: the row's (immutable) creation timestamp when this step
    ///   knows it, for `subs::OrderedRead`'s sort-key ranking. Recorded on the
    ///   first step that supplies it and never overwritten — every step that
    ///   supplies it supplies the same value.
    pub(crate) fn capture_doc(
        &mut self,
        table: &str,
        id: &str,
        before: Option<Option<&serde_json::Map<String, serde_json::Value>>>,
        after: Option<Option<&serde_json::Map<String, serde_json::Value>>>,
        created_at: Option<i64>,
    ) {
        let key = (table.to_string(), id.to_string());
        match self.doc_values.entry(key) {
            // Already touched this txn: `before` is frozen (earliest capture
            // wins per the spec); only `after` advances to the latest state.
            Entry::Occupied(mut e) => {
                if let Some(after_opt) = after {
                    e.get_mut().after = after_opt.cloned();
                }
                if e.get().created_at.is_none() {
                    e.get_mut().created_at = created_at;
                }
            }
            // First touch: record both `before` and `after` as given.
            Entry::Vacant(e) => {
                e.insert(DocValues {
                    before: before.and_then(|v| v.cloned()),
                    after: after.and_then(|v| v.cloned()),
                    created_at,
                });
            }
        }
    }
}

/// `Deserialize` (Stage 4c): the origin replica decodes the owner's forwarded
/// mutate outcome (results + write_set) out of the NOTIFY reply.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TxnOutcome {
    pub results: Vec<serde_json::Value>,
    pub write_set: WriteSet,
}

// Preserving id/doc/created_at/version explicitly (rather than minting new
// ones like `do_insert`) pushes this past clippy's default 7-argument
// threshold; every param is independently needed to replay a snapshot row.

/// Executes all of `txn`'s steps in one Postgres transaction; any step's
/// error aborts and rolls back everything already applied. See module docs
/// on `Step` for per-step semantics.
///
/// `owner` is the caller's per-row auth identity: `Some(uid)` stamps that user
/// as the owner on inserts into owner-gated tables and rejects mutations of
/// another user's docs with `Forbidden`; `None` bypasses both (machine tokens,
/// scheduled jobs). The check runs inside the sqlx transaction, so a
/// `Forbidden` from any step returns via `?` before `tx.commit()` and rolls
/// back the whole transaction — no partial write, no TOCTOU window.
///
/// Runs under READ COMMITTED with no row locking; correctness depends on all
/// writes for a database being serialized through the per-db committer.
/// Never call `execute_txn` from a non-committer production path.
/// Worst-case number of documents `txn` could affect, capped per by-query
/// step at `MAX_BY_QUERY_ROWS`. Used by `execute_txn_with_side`'s
/// [`MAX_AFFECTED_ROWS_PER_TXN`] budget check and the admin `max_affected_docs`
/// guardrail (admin/docs.rs, ws.rs). SEC-104. Thin wrapper over
/// [`par_rt_db_core::engine::worst_case_affected`] (ARC-004 follow-up) — see
/// its doc comment for the full estimate semantics.
pub fn worst_case_affected(txn: &Transaction) -> usize {
    par_rt_db_core::engine::worst_case_affected(txn, MAX_BY_QUERY_ROWS)
}

/// Internal signal (ARC-003) — never reaches the wire. `execute_txn` returns
/// it when the idempotency insert inside the write transaction found an
/// existing row, meaning a previous execution already committed under this
/// key; the transaction has been rolled back and nothing was double-applied.
/// `handle_mutate` matches it (via [`is_idempotency_replay`]) and replays the
/// stored result instead of surfacing an error. Matched as an `Internal`-code
/// error with this exact message, since `RtDbError` carries no private marker
/// field and a new `ErrorCode` would extend the client-visible wire enum.
pub const IDEMPOTENCY_REPLAY_MSG: &str = "idempotency key already committed";

pub fn is_idempotency_replay(err: &RtDbError) -> bool {
    err.code == ErrorCode::Internal && err.message == IDEMPOTENCY_REPLAY_MSG
}

const CLAIM_GONE_MSG: &str = "scheduled job is no longer claimed";

/// The write was rolled back because its job was cancelled. Internal signal,
/// like [`IDEMPOTENCY_REPLAY_MSG`].
pub(crate) fn is_claim_gone(err: &RtDbError) -> bool {
    err.code == ErrorCode::Internal && err.message == CLAIM_GONE_MSG
}

const UNKNOWN_COMMIT_MSG: &str = "the database connection failed during commit, so the outcome \
     is unknown; retry with the same idempotencyKey";

fn unknown_commit() -> RtDbError {
    RtDbError::new(ErrorCode::Overloaded, UNKNOWN_COMMIT_MSG)
}

/// The commit may or may not have happened.
pub(crate) fn is_unknown_commit(err: &RtDbError) -> bool {
    err.code == ErrorCode::Overloaded && err.message == UNKNOWN_COMMIT_MSG
}

const TXN_TIMEOUT_MSG: &str = "the write transaction exceeded its time bound and was rolled \
     back; retry with backoff";

/// The write outlasted [`TXN_TIMEOUT`] before its commit, so nothing committed.
pub(crate) fn is_txn_timeout(err: &RtDbError) -> bool {
    err.code == ErrorCode::Overloaded && err.message == TXN_TIMEOUT_MSG
}

/// Bound on one write transaction, above [`STATEMENT_TIMEOUT_MS`]. A silent
/// connection answers neither a statement nor the server's timeouts.
const TXN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(75);

#[cfg(any(test, feature = "test-support"))]
static SHORT_BOUNDS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, std::time::Duration>>,
> = std::sync::LazyLock::new(Default::default);

/// [`TXN_TIMEOUT`], or the bound a test set for `db`.
fn txn_bound(db: &str) -> std::time::Duration {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(bound) = SHORT_BOUNDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(db)
    {
        return *bound;
    }
    let _ = db;
    TXN_TIMEOUT
}

/// IMP-004: the request fingerprint stored alongside an idempotency key — the
/// hash of [`par_rt_db_core::engine::idempotency_fingerprint`], so the same
/// logical payload hashes identically on every replica and every replay.
/// A key reused with a DIFFERENT fingerprint is `IDEMPOTENCY_MISMATCH`,
/// never a stale replay.
pub(crate) fn idempotency_payload_hash(txn: &Transaction) -> Result<String, RtDbError> {
    let canonical = par_rt_db_core::engine::idempotency_fingerprint(txn).map_err(|err| {
        tracing::error!(error = %err, "failed to serialize transaction for fingerprinting");
        RtDbError::internal("failed to fingerprint transaction")
    })?;
    Ok(crate::db::sha256_hex(&canonical))
}

/// The `IDEMPOTENCY_MISMATCH` envelope (IMP-004). `raw_key` is the caller's
/// own key, never the principal-scoped cache identity (which holds token
/// ids). It is escaped and cut to [`MISMATCH_KEY_DISPLAY_CHARS`] characters,
/// so the message stays short whatever the key holds. `None` omits the key.
pub(crate) fn idempotency_mismatch_error(raw_key: Option<&str>) -> RtDbError {
    let named = raw_key.map_or_else(String::new, |key| {
        let shown: String = key
            .chars()
            .take(MISMATCH_KEY_DISPLAY_CHARS)
            .flat_map(char::escape_debug)
            .collect();
        let ellipsis = if key.chars().count() > MISMATCH_KEY_DISPLAY_CHARS {
            "..."
        } else {
            ""
        };
        format!(" '{shown}{ellipsis}'")
    });
    RtDbError::new(
        ErrorCode::IdempotencyMismatch,
        format!("idempotency key{named} was already used with a different payload"),
    )
}

const MISMATCH_KEY_DISPLAY_CHARS: usize = 64;

const SESSION_MOVED_MSG: &str = "the account changed while this write was waiting; retry";

/// ENH-047: which post-commit taps `execute_txn_with_side` has already
/// satisfied IN the write's transaction. When `audit`/`webhooks` are set, the
/// audit-log and webhook-delivery INSERTs run on the open transaction before
/// its commit (the outbox guarantee — they commit or roll back with the
/// documents) and the caller's `publish_taps` must skip them. `owner` for
/// those rows is the `PrincipalCtx`'s user id, matching what the arm's tap
/// used to pass.
#[derive(Debug, Clone, Copy)]
pub struct TxnSideWrites {
    /// Audit/webhook `source` tag — `"mutate"` / `"scheduled"` / `"workflow"`.
    pub source: &'static str,
    /// Write the audit-log rows in-transaction.
    pub audit: bool,
    /// Enqueue the webhook-delivery rows in-transaction.
    pub webhooks: bool,
}

/// ENH-048: the per-mutate preamble checks folded into the first statement of
/// the write transaction. The committer serializes a database's turns, so
/// every preamble round trip used to be taken out of its write throughput; the
/// combined statement (see `execute_txn_with_side`) now answers both in the
/// `BEGIN` → first-statement round trip the turn already paid.
#[derive(Debug, Clone, Copy)]
pub struct MutatePreamble<'a> {
    /// The caller's idempotency key, when present. A still-live cached result
    /// for it replays INSTEAD of executing (and before the freeze check).
    pub idem_key: Option<&'a str>,
    /// Whether the per-database read-only freeze gate applies. `false` for the
    /// system arms (scheduled fires, workflow advances, TTL reaping), which are
    /// exempt from the freeze by construction.
    pub check_freeze: bool,
    /// Quiescence applies to client and system document writes alike. Unlike
    /// the read-only freeze, it is the cutover admission fence.
    pub check_quiesce: bool,
    /// Admission epoch captured at transport ingress. `None` is used by
    /// internal producers, which capture their own epoch at execution.
    pub admission_epoch: Option<i64>,
    /// The scheduled job this write fires. It runs only while the job is still
    /// claimed, checked inside the transaction.
    pub claim: Option<JobClaim<'a>>,
    /// Set for a write authorized as an anonymous user: it is refused when the
    /// session no longer names that user (a merge re-pointed it).
    pub guest: Option<GuestSession<'a>>,
}

/// The session an anonymous user's write was authorized under.
#[derive(Debug, Clone, Copy)]
pub struct GuestSession<'a> {
    pub session_hash: &'a str,
    pub user_id: &'a str,
}

/// A claimed `scheduled_txns` row.
#[derive(Debug, Clone, Copy)]
pub struct JobClaim<'a> {
    pub id: &'a str,
    /// A one-shot is deleted by the write, so a cancel arriving behind it
    /// finds nothing to cancel.
    pub one_shot: bool,
}

impl Default for MutatePreamble<'_> {
    fn default() -> Self {
        Self {
            idem_key: None,
            check_freeze: false,
            check_quiesce: true,
            admission_epoch: None,
            claim: None,
            guest: None,
        }
    }
}

/// Executes all of `txn`'s steps plus, when `side` requests them, the audit
/// and webhook side-writes on the SAME Postgres transaction; any step's or
/// side-write's error aborts and rolls back everything. This is the general
/// form — production committer arms pass the flags from `CommitterCtx` and
/// tell `publish_taps` to skip the satisfied taps. `pub(crate)` keeps other
/// crates and the integration tests out, but not other modules in this crate:
/// only the committer arms may call it. Tests reach the
/// `side.audit = side.webhooks = false` form through `test_support`.
///
/// ENH-048: when `preamble` is non-default, the first statement inside the
/// transaction also sets the statement timeout via `set_config`, reads the
/// per-database read-only freeze flag, and (key present) looks up the
/// idempotency cache — the checks `handle_mutate` used to pay as separate
/// pre-transaction round trips. A cached result rolls back and replays before
/// the freeze check; `read_only = true` rolls back and returns `READ_ONLY`.
/// All pre-execution guards (static caps, quiesce admission, the combined
/// preamble statement) live in the `admission` submodule (QA-001).
// ENH-048: eight params — the preamble rides alongside `idem`; each is
// independently needed (same `#[allow]` shape as `publish_taps_skip_side_writes`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_txn_with_side(
    pool: &PgPool,
    db: &str,
    schema: &SchemaDef,
    txn: &Transaction,
    ctx: &PrincipalCtx,
    idem: Option<(&str, i64)>,
    side: TxnSideWrites,
    preamble: MutatePreamble<'_>,
) -> Result<TxnOutcome, RtDbError> {
    // ENH-018: `txn.execute` spans the write path so "the DSL is slow" vs
    // "Postgres is slow" is a distinguishable question. The step count is the
    // useful cardinal attribute (one per request shape, not per document). The
    // body runs in an instrumented `async` block because a sync `Span::enter`
    // guard is `!Send` and would poison this `Send` future across the `.await`s.
    let span = tracing::info_span!("txn.execute", db, steps = count_steps(txn));
    async {
        admission::validate_static_admission(txn, db)?;
        // Task 5: `ctx` carries `user_id` + `email`; the row-auth helpers below use
        // only the uid, so derive the legacy `owner: Option<&str>` view once and
        // thread it unchanged — byte-identical ownerField/collaboratorsField behavior.
        let owner = ctx.user_id.as_deref();
        let deadline =
            par_rt_db_core::engine::transaction_deadline(txn).map_err(RtDbError::bad_request)?;

        let pg_schema_name = pg_schema(db);
        let mut results = Vec::with_capacity(txn.steps.len());
        let mut write_set = WriteSet::default();

        let admission_generation =
            admission::check_quiesce_admission(pool, db, preamble.check_quiesce).await?;

        // Held here, not by the transaction, so that a connection which stops
        // answering can be closed: returning it to the pool would ping it
        // for ever.
        let mut conn = pool.acquire().await?;
        let mut committing = false;
        let turn = async {
            let mut tx = conn.begin().await?;
            // IMP-004: compute the fingerprint once when a key is present — it
            // rides both the preamble's cache read (mismatch verdict) and the
            // tail's dedup-row insert.
            let payload_hash = if idem.is_some() {
                Some(idempotency_payload_hash(txn)?)
            } else {
                None
            };
            match admission::run_mutate_preamble(
                &mut tx,
                db,
                pg_schema_name.as_str(),
                preamble,
                admission_generation,
                payload_hash.as_deref(),
            )
            .await?
            {
                // Idempotent replay: a previous execution already committed under
                // this key — roll back and return the stored results verbatim.
                TxnAdmission::Replay(results) => {
                    tx.rollback().await?;
                    return Ok(TxnOutcome {
                        results,
                        write_set: WriteSet::default(),
                    });
                }
                // IMP-004: the key is live under a DIFFERENT payload — replaying
                // would answer the wrong mutation. Rolled back, nothing commits;
                // a 409 that names the key.
                TxnAdmission::Mismatch => {
                    tx.rollback().await?;
                    return Err(idempotency_mismatch_error(None));
                }
                // Fenced off (read-only freeze / quiesce / generation change):
                // rolled back, nothing commits.
                TxnAdmission::ReadOnly => {
                    tx.rollback().await?;
                    return Err(RtDbError::read_only());
                }
                TxnAdmission::SessionMoved => {
                    tx.rollback().await?;
                    return Err(RtDbError::new(ErrorCode::Overloaded, SESSION_MOVED_MSG));
                }
                TxnAdmission::Admitted => {}
            }
            if let Some(claim) = preamble.claim
                && !take_claim(&mut tx, &pg_schema_name, claim).await?
            {
                tx.rollback().await?;
                return Err(RtDbError::internal(CLAIM_GONE_MSG));
            }
            authorize_txn_inserts(ctx, schema, txn)?;

            let mut sctx = StepCtx {
                tx: &mut tx,
                db,
                pg_schema_name: pg_schema_name.as_str(),
                schema,
                ctx,
                owner,
                write_set: &mut write_set,
                results: &mut results,
            };
            if deadline.is_some_and(|value| now_ms() >= value) {
                return Err(RtDbError::precondition("transaction deadline expired"));
            }
            steps::run_steps(&mut sctx, &txn.steps).await?;

            let idem_with_hash =
                idem.map(|(key, ttl)| (key, ttl, payload_hash.as_deref().unwrap_or_default()));
            write_txn_tail(&mut sctx, idem_with_hash, side).await?;

            // All asynchronous document, dedup and outbox work is still rollbackable here.
            if deadline.is_some_and(|value| now_ms() >= value) {
                return Err(RtDbError::precondition("transaction deadline expired"));
            }
            committing = true;
            tx.commit().await.map_err(|err| {
                let err = RtDbError::from(err);
                if err.code == ErrorCode::Overloaded {
                    unknown_commit()
                } else {
                    err
                }
            })?;
            Ok(TxnOutcome { results, write_set })
        };
        let done = tokio::time::timeout(txn_bound(db), turn).await;
        done.unwrap_or_else(|_| {
            tracing::error!(
                db,
                committing,
                "write transaction timed out; closing its connection"
            );
            conn.close_on_drop();
            Err(if committing {
                unknown_commit()
            } else {
                RtDbError::new(ErrorCode::Overloaded, TXN_TIMEOUT_MSG)
            })
        })
    }
    .instrument(span)
    .await
}

/// Whether the job is still claimed. Runs under the exclusive quiesce key, so a
/// cancel, which takes it shared, lands wholly before or after the write.
async fn take_claim(
    conn: &mut sqlx::PgConnection,
    pg_schema_name: &str,
    claim: JobClaim<'_>,
) -> Result<bool, RtDbError> {
    let claimed = "WHERE id = $1 AND status = 'running'";
    let sql = if claim.one_shot {
        format!("DELETE FROM \"{pg_schema_name}\".scheduled_txns {claimed} RETURNING id")
    } else {
        format!("SELECT id FROM \"{pg_schema_name}\".scheduled_txns {claimed}")
    };
    let row: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(claim.id)
        .fetch_optional(conn)
        .await?;
    Ok(row.is_some())
}

/// The non-document rows that share the documents' transaction, written
/// after the last step and before the commit: the idempotency dedup row,
/// the audit and webhook side-writes `side` requests, and the change-feed
/// stamp. Any failure propagates and rolls the whole write back.
async fn write_txn_tail(
    sctx: &mut StepCtx<'_>,
    idem: Option<(&str, i64, &str)>,
    side: TxnSideWrites,
) -> Result<(), RtDbError> {
    // ARC-003: record the dedup row in the SAME transaction as the writes,
    // so "committed" and "deduplicated" are atomic — a crash between the
    // write and a post-commit cache fill can no longer let a takeover
    // resubmit re-apply an already-committed mutation. A `false` return
    // means the key was already committed; rolling back here leaves the
    // first execution's result in place for the caller to replay.
    if let Some((key, ttl, hash)) = idem {
        let inserted =
            crate::mutation_log::store_on(sctx.tx, sctx.db, key, hash, sctx.results, ttl).await?;
        if !inserted {
            return Err(RtDbError::internal(IDEMPOTENCY_REPLAY_MSG));
        }
    }

    // ENH-047: the audit and webhook side-writes join the write's
    // transaction (before `change_log::append`, mirroring the previous
    // tap order) so they commit or roll back together with the documents
    // — a crash between commit and enqueue can no longer lose audit rows
    // or webhook deliveries. An insert failure propagates (`?`), rolling
    // the whole write back: the intended outbox semantics (documented in
    // docs/ARCHITECTURE.md). These are server-owned global tables ensured
    // at boot, so a failure means Postgres is unhealthy.
    if side.audit {
        crate::audit::write_audit_rows_on(
            sctx.tx,
            sctx.db,
            sctx.owner,
            side.source,
            &sctx.write_set.ops,
        )
        .await?;
    }
    if side.webhooks {
        crate::webhook::enqueue_for_ops_on(
            sctx.tx,
            sctx.db,
            sctx.owner,
            side.source,
            &sctx.write_set.ops,
        )
        .await?;
    }

    // Durable change-feed stamp — INSIDE the transaction, so the documents
    // and their change rows commit (or roll back) together. This is the
    // mutate/scheduled/workflow choke point; the reaper/merge/migrate arms
    // append on their own transactions (see the change-feed design spec).
    // The tables are ensured at committer startup and db creation, so the
    // append itself never needs DDL.
    crate::change_log::append(sctx.tx, sctx.pg_schema_name, sctx.schema, sctx.write_set).await?;
    Ok(())
}

/// Test-only entry to the write path. `execute_txn_with_side` is `pub(crate)`
/// because only the per-db committer may run a write; integration tests need
/// to seed data without a committer, so they go through this module, which
/// exists only under `cfg(test)` or the `test-support` feature and is never
/// part of a production build.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use sqlx::PgPool;

    use super::{MutatePreamble, Transaction, TxnOutcome, TxnSideWrites, execute_txn_with_side};
    use crate::auth::PrincipalCtx;
    use crate::error::RtDbError;
    use crate::schema::SchemaDef;

    /// Shortens the write-transaction bound for one database.
    pub fn set_txn_timeout(db: &str, bound: std::time::Duration) {
        super::SHORT_BOUNDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(db.to_string(), bound);
    }

    /// No-side-write form of `execute_txn_with_side`: the audit/webhook taps
    /// stay post-commit at the caller, and no preamble checks run (the timeout
    /// still applies via the plain `set_config` branch).
    pub async fn execute_txn(
        pool: &PgPool,
        db: &str,
        schema: &SchemaDef,
        txn: &Transaction,
        ctx: &PrincipalCtx,
        idem: Option<(&str, i64)>,
    ) -> Result<TxnOutcome, RtDbError> {
        execute_txn_with_side(
            pool,
            db,
            schema,
            txn,
            ctx,
            idem,
            TxnSideWrites {
                source: "",
                audit: false,
                webhooks: false,
            },
            MutatePreamble::default(),
        )
        .await
    }
}

mod admission;
mod auth;
mod cascade;
mod row_ops;
mod stamp;
mod steps;

use admission::TxnAdmission;
pub(crate) use admission::{
    admit_unquiesced, begin_quiesce_fenced, lock_quiesce_fenced, validate_idempotency_key,
};

pub(crate) use auth::{
    authorize_deferred_inserts, authorize_deferred_spec_inserts, authorize_spec_tables,
    authorize_step, authorize_txn_inserts, authorize_txn_tables, check_owner, check_owner_doc,
    doc_visible_to, is_caller_written,
};
pub(crate) use cascade::{
    CascadeCaller, CascadeCtx, delete_row_cascade, has_on_delete_children, on_delete_reaches,
};
pub(crate) use row_ops::{
    apply_patch, apply_update, do_expect_version, do_insert, do_patch, do_replace, do_soft_delete,
    eq_lookup, insert_snapshot_row,
};
pub(crate) use stamp::{
    apply_defaults, stamp_authorize, stamp_auto_increment, stamp_computed, stamp_owner,
    stamp_owner_scope, stamp_ttl_default, stamp_updated_at, verify_authorize_doc,
    verify_owner_scope_doc,
};
pub(crate) use steps::{StepCtx, counter_next, counter_value};

#[cfg(test)]
mod idempotency_tests {
    use super::*;

    fn insert_with(order: serde_json::Value) -> Transaction {
        serde_json::from_value(serde_json::json!({
            "steps": [{"op": "insert", "table": "t", "doc": {"order": order, "n": [1.0, {"x": 2e0}]}}]
        }))
        .unwrap()
    }

    #[test]
    fn numerically_equal_payloads_share_a_fingerprint() {
        let a = idempotency_payload_hash(&insert_with(serde_json::json!(1.0))).unwrap();
        let b = idempotency_payload_hash(&insert_with(serde_json::json!(1))).unwrap();
        let c = idempotency_payload_hash(&insert_with(serde_json::json!(1.5))).unwrap();
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn mismatch_message_is_short_escaped_and_tuple_free() {
        let key = format!("\u{1b}{}", "k".repeat(500));
        let err = idempotency_mismatch_error(Some(&key));
        assert_eq!(err.code, ErrorCode::IdempotencyMismatch);
        assert!(err.message.len() < 160, "{}", err.message);
        assert!(err.message.contains("\\u{1b}kkk"), "{}", err.message);
        assert!(err.message.contains("..."), "{}", err.message);
        assert!(!err.message.contains('['), "{}", err.message);
        assert!(
            !idempotency_mismatch_error(None).message.contains('\''),
            "no key, no quotes"
        );
    }

    #[test]
    fn key_bound_is_inclusive() {
        assert!(validate_idempotency_key(&"k".repeat(MAX_IDEMPOTENCY_KEY_BYTES)).is_ok());
        let err = validate_idempotency_key(&"k".repeat(MAX_IDEMPOTENCY_KEY_BYTES + 1)).unwrap_err();
        assert_eq!(err.code, ErrorCode::BadRequest);
    }
}
