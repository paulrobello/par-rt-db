//! Subscription manager — live-query registration, invalidation, and fan-out.
//!
//! Runs inside the committer's serialized turn so a push never observes a
//! partial write. Each subscription records a `ReadSet` (point / indexed /
//! ordered) used to skip re-runs soundly when a written document provably cannot
//! affect the result; any doubt over-approximates to re-run. Two safety nets
//! guard the skip logic: an exhaustive `cmp_binds` match (a new `EqBind` variant
//! is a compile error, not a silent under-approximation) and the
//! `RTDB_SUBS_VERIFY_SKIP_EVERY` shadow-verify probe. `distinct`/`search`/
//! `vector`/`hybrid` stay table-level by design — their results depend on
//! member values (beyond the eq/range window) or a ranking function.
//! `aggregate` (`sum`/`avg`/`min`/`max`/`count`) shares `count`/`collect`'s
//! `ReadSet::Indexed` window: a write provably outside the eq-prefix/range
//! window cannot move an aggregate scoped to that window.
//!
//! QA-003 split: read-set classification lives in `read_set`, the skip
//! decision in `decide`, credential liveness gating in `liveness`, and
//! this module keeps the registry and fan-out execution.

mod decide;
mod liveness;
mod read_set;

#[cfg(test)]
mod tests;

use read_set::ReadSet;
use read_set::SortKey;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use crate::ws::{LiveBudget, LiveShare, Outbound, OutboundSlot};
use futures::StreamExt;
use serde::Serialize;
use sqlx::PgPool;
use tokio::sync::Mutex;
use tracing::Instrument;

use crate::auth::{PrincipalCtx, authorize_table};
use crate::dsl::QueryTerminalNameExt;
use crate::error::{ErrorCode, RtDbError};
use crate::metrics::Metrics;
use crate::query::{Query, QueryResult, diff_canonical, execute_query};
use crate::schema::{SchemaDef, TableDef};
use crate::txn::WriteSet;

use decide::{Decision, decide};
use liveness::{
    OWNER_CHANGED_MSG, all_token_keys, apply_principal_liveness, apply_session_liveness,
    apply_token_scope, end_out_of_scope, end_out_of_scope_with, end_with_error, out_of_scope_keys,
    principal_liveness, principal_may_push, session_liveness, session_may_push, token_may_push,
    token_scope,
};

pub type ConnId = u64;

/// Bound on concurrent subscription re-runs within one `fan_out` call
/// (ENH-034 / ARC-006). Each re-run is a Postgres round-trip against the
/// shared pool, so this caps how many connections one bulk write's fan-out
/// can hold at once — sized well under `RTDB_POOL_MAX_CONNECTIONS`' default
/// (75), which already budgets for "one committer task + N sub re-runs per
/// db" (`config/mod.rs`).
const FAN_OUT_CONCURRENCY: usize = 16;

/// First and longest wait between retry passes over a db's dirty
/// subscriptions; the wait doubles from one to the other.
const RETRY_MIN: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Allocates a fresh, process-unique connection id.
pub fn next_conn_id() -> ConnId {
    NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed)
}

struct SubEntry {
    query: Query,
    tx: Arc<Outbound>,
    /// Where this subscription's pending push waits on `tx`'s queue; see
    /// `OutboundSlot`.
    slot: Arc<OutboundSlot>,
    /// This subscription's part of its connection's live-result budget.
    live: LiveShare,
    last: String,
    read_set: ReadSet,
    /// The table def `read_set` was derived from; `None` once the table is
    /// gone. A pass that sees a different def rebuilds the read set.
    table_def: Option<TableDef>,
    /// The subscriber's per-row auth context, captured at subscribe time.
    /// `user_id = None` = bypass (machine tokens / scheduled jobs / admin);
    /// `Some` = re-run this subscription's query filtered to that user's rows,
    /// and (Task 6+) resolve `$email` markers against this identity.
    principal_ctx: PrincipalCtx,
    /// The connection's live identity, bound at subscribe time (SEC-301).
    /// Fan-out re-authorizes it once per unique credential per batch, because
    /// a push carries data without any new client frame and so never reaches
    /// the per-op `authorize_op` check. Never serialized: `PrincipalCtx` is
    /// forwarded between replicas, this is not.
    live_principal: Option<crate::auth::Principal>,
}

/// One database's subscriptions, keyed by `(connection, queryId)`.
type DbSubs = HashMap<(ConnId, String), SubEntry>;

/// One database's subscriptions that are owed a re-run: a pass failed for them
/// or withheld a changed result, and no later write is guaranteed to come.
#[derive(Default)]
struct DirtySubs {
    keys: HashSet<(ConnId, String)>,
    /// Whether a retry task is running for this database.
    retrying: bool,
}

/// What a fan-out pass re-runs.
#[derive(Clone, Copy)]
enum Pass<'a> {
    Write(&'a WriteSet),
    All,
    Dirty,
}

/// Whether a failed re-run can succeed later with no change to the database.
/// Client errors (e.g. an evolved schema) would repeat forever.
fn is_retryable(error: &RtDbError) -> bool {
    matches!(error.code, ErrorCode::Overloaded | ErrorCode::Internal)
}

/// Registered live-query subscriptions, sharded per database. Each database's
/// subscriptions live behind its own `Arc<Mutex<DbSubs>>`, so a per-db
/// committer's `fan_out` (a Postgres re-run per affected subscription) holds
/// ONLY its own shard lock — it does not collide with other databases' writes,
/// subscribes, or teardowns. The outer `Mutex<HashMap<..>>` is acquired only
/// long enough to look up or insert the target shard's `Arc` (an in-memory
/// op with no I/O), then dropped before any per-shard lock is taken.
///
/// `register` and `fan_out` are called only from the per-db committer task
/// (see `committer.rs`), which serializes them against every mutation;
/// `remove`/`remove_conn` may be called from anywhere (e.g. connection
/// teardown).
///
/// Lock discipline: the outer lock is NEVER held while waiting on an inner
/// shard lock — every path drops outer before taking inner, so there is no
/// lock-ordering cycle. Empty shards are RETAINED (lazy) rather than evicted
/// under a second lock acquire: evicting a now-empty shard would race a
/// concurrent `register` that already cloned this same Arc (before the
/// eviction) and would orphan its subscription — `fan_out` would no longer
/// find the shard. Shard count is bounded by the number of databases (each
/// persistent), and an empty shard is a single empty HashMap, so retaining
/// them costs nothing measurable.
pub struct SubscriptionManager {
    subs: Mutex<HashMap<String, Arc<Mutex<DbSubs>>>>,
    conn_principals: Mutex<HashMap<ConnId, crate::auth::Principal>>,
    /// Where `fan_out` records skip/re-run effectiveness and verification
    /// outcomes. `None` = don't record (the bare `new()` used by tests that
    /// assert nothing about instrumentation).
    metrics: Option<Arc<Metrics>>,
    /// Verify 1 skip in every N (0 = off). See `Config::subs_verify_skip_every`.
    verify_skip_every: u64,
    /// Monotonic skip counter driving the deterministic 1-in-N sampler. Only
    /// read when `verify_skip_every > 0`.
    skip_seq: AtomicU64,
    /// Never held across an `.await`.
    dirty: std::sync::Mutex<HashMap<String, DirtySubs>>,
    /// Handle the retry task holds, so it cannot keep the manager alive.
    this: Weak<SubscriptionManager>,
    /// Invalidations seen per database. A subscribe reads it around its
    /// query and registration: on a non-owner replica write sets arrive
    /// outside the committer turn. Never held across an `.await`.
    generations: std::sync::Mutex<HashMap<String, u64>>,
    /// Reconnect sweeps, which invalidate every database.
    sweeps: AtomicU64,
    #[cfg(any(test, feature = "test-support"))]
    register_pause: std::sync::Mutex<Option<RegisterPause>>,
}

#[cfg(any(test, feature = "test-support"))]
type RegisterPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

/// One finished re-run, reduced before the apply pass sees it. The pass
/// keeps only what it applies — the canonical result, the refreshed
/// boundary, and the push text when one is owed — so a `QueryResult` lives
/// just for its own re-run instead of until the slowest subscription
/// finishes: holding every result until then made the pass's working set
/// (affected subscriptions × result size) whatever the subscribers' own
/// reading speed (adversarial round 1 RT-022).
struct Rerun {
    /// The canonical form of the computed result, compared against `last`.
    canon: String,
    /// The `Ordered` boundary derived from the computed result, if the read
    /// is `Ordered` and the result fills it.
    boundary: Option<SortKey>,
    /// The serialized `queryUpdate`, present exactly when the result differs
    /// from `last`.
    push: Option<String>,
}

/// Reduces one re-run's `result`. The boundary is taken BEFORE the canonical
/// diff because it describes the most recent COMPUTED result, not the last
/// pushed one — the baseline the next skip decision reasons against.
fn reduce_rerun(result: &QueryResult, query_id: &str, entry: &SubEntry) -> Rerun {
    let boundary = match &entry.read_set {
        ReadSet::Ordered(ordered) => ordered.boundary_from_result(result),
        _ => None,
    };
    let canon = diff_canonical(result, &entry.query);
    let push = (canon != entry.last)
        .then(|| crate::ws::query_update_text(query_id, result))
        .flatten();
    Rerun {
        canon,
        boundary,
        push,
    }
}

/// The re-run stream for `pending`: every query, at most
/// `FAN_OUT_CONCURRENCY` at a time.
///
/// A free function with one named lifetime, not a closure at the call site:
/// a closure that takes `&SubEntry` and returns a future borrowing it would
/// have to be generic over that lifetime, which closures cannot be, so rustc
/// reports the `Send` of every task that awaits `fan_out` as "not general
/// enough".
fn reruns<'a, V>(
    pending: Vec<((ConnId, String), &'a SubEntry, Option<V>)>,
    pool: &'a PgPool,
    db: &'a str,
    schema: &'a SchemaDef,
) -> impl futures::Stream<Item = ((ConnId, String), Option<V>, Result<Rerun, RtDbError>)> + Send + 'a
where
    V: Send + std::fmt::Debug + 'a,
{
    futures::stream::iter(pending)
        .map(move |(key, entry, verifying)| {
            // ENH-018: one span per subscription re-run so an expensive
            // subscription's query is identifiable by table/terminal in a trace.
            // `read_set_class` names which skip class this would have been when
            // verifying; `None` for a genuine re-run.
            let rerun_span = tracing::info_span!(
                "subs.rerun",
                db,
                query_id = key.1.as_str(),
                table = %entry.query.table,
                terminal = entry.query.terminal_name(),
                read_set_class = ?verifying,
            );
            execute_rerun(pool, db, schema, key, entry, verifying, rerun_span)
        })
        .buffer_unordered(FAN_OUT_CONCURRENCY)
}

/// One subscription's re-run: the query, then the reduction of its result.
async fn execute_rerun<'a, V>(
    pool: &'a PgPool,
    db: &'a str,
    schema: &'a SchemaDef,
    key: (ConnId, String),
    entry: &'a SubEntry,
    verifying: Option<V>,
    span: tracing::Span,
) -> ((ConnId, String), Option<V>, Result<Rerun, RtDbError>)
where
    V: Send,
{
    let result = execute_query(pool, db, schema, &entry.query, &entry.principal_ctx, false)
        .instrument(span)
        .await;
    let rerun = result.map(|result| reduce_rerun(&result, &key.1, entry));
    (key, verifying, rerun)
}

/// One active subscription, as surfaced by the inspector endpoint
/// (`GET /admin/subscriptions`). camelCase on the wire. The registry keys on
/// `(connection, queryId)`, so each row is ONE subscriber's ONE query — there
/// is intentionally no per-sub subscriber count.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubSnapshot {
    pub db: String,
    pub table: String,
    pub terminal: String,
    pub read_set_class: String,
    /// The subscriber's interactive identity, when it has one. `None` for
    /// system/bypass principals (machine tokens, scheduled jobs, admin).
    pub principal: Option<SubPrincipal>,
}

/// The subscriber identity on a [`SubSnapshot`]. Surfaced only when the
/// subscription carries an interactive user (`userId` and/or `email`); a
/// machine token has neither, so its row reports `principal: null`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubPrincipal {
    pub user_id: Option<String>,
    pub email: Option<String>,
}

fn principal_snapshot(ctx: &PrincipalCtx) -> Option<SubPrincipal> {
    if ctx.user_id.is_none() && ctx.email.is_none() {
        return None;
    }
    Some(SubPrincipal {
        user_id: ctx.user_id.clone(),
        email: ctx.email.clone(),
    })
}

impl SubscriptionManager {
    /// Uninstrumented manager: no metrics recording, no skip verification.
    pub fn new() -> Arc<Self> {
        Self::with_instrumentation(None, 0)
    }

    /// Manager wired to the process metrics and the skip-verification sampler
    /// (`AppState::new` passes `Config::subs_verify_skip_every`).
    pub fn with_instrumentation(
        metrics: Option<Arc<Metrics>>,
        verify_skip_every: u64,
    ) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            dirty: std::sync::Mutex::new(HashMap::new()),
            this: this.clone(),
            subs: Mutex::new(HashMap::new()),
            conn_principals: Mutex::new(HashMap::new()),
            metrics,
            verify_skip_every,
            skip_seq: AtomicU64::new(0),
            generations: std::sync::Mutex::new(HashMap::new()),
            sweeps: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-support"))]
            register_pause: std::sync::Mutex::new(None),
        })
    }

    /// The invalidation counters for `db`; a change between two reads means
    /// a write set or sweep arrived in between.
    pub fn invalidations(&self, db: &str) -> (u64, u64) {
        let generations = self
            .generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (
            generations.get(db).copied().unwrap_or(0),
            self.sweeps.load(Ordering::SeqCst),
        )
    }

    /// Raised BEFORE the invalidation looks up shards or entries, so one that
    /// misses a registering subscription is visible to its second read.
    fn note_invalidation(&self, db: &str) {
        let mut generations = self
            .generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *generations.entry(db.to_string()).or_default() += 1;
    }

    /// Holds the next subscribe between its initial query and `register`:
    /// the receiver fires when it gets there, the sender lets it continue.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pause_next_register(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *self
            .register_pause
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some((reached_tx, release_rx));
        (reached_rx, release_tx)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn register_pause_point(&self) {
        let pause = self
            .register_pause
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some((reached, release)) = pause {
            let _ = reached.send(());
            let _ = release.await;
        }
    }

    /// Whether this skip should be shadow-verified. Deterministic every-Nth
    /// sampling rather than random, so a test can pin the rate and get exact
    /// counts. Counts every skip so the stride is stable regardless of which
    /// read-set class produced it.
    fn sample_skip_verification(&self) -> bool {
        let every = self.verify_skip_every;
        if every == 0 {
            return false;
        }
        let seq = self.skip_seq.fetch_add(1, Ordering::Relaxed);
        seq.is_multiple_of(every)
    }

    fn dirty_map(&self) -> std::sync::MutexGuard<'_, HashMap<String, DirtySubs>> {
        self.dirty.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn dirty_keys(&self, db: &str) -> HashSet<(ConnId, String)> {
        self.dirty_map()
            .get(db)
            .map(|state| state.keys.clone())
            .unwrap_or_default()
    }

    fn set_dirty(&self, db: &str, key: &(ConnId, String), dirty: bool) {
        let mut map = self.dirty_map();
        if dirty {
            map.entry(db.to_string())
                .or_default()
                .keys
                .insert(key.clone());
        } else if let Some(state) = map.get_mut(db) {
            state.keys.remove(key);
        }
    }

    /// Returns whether the caller must start the retry task.
    fn arm_retry(&self, db: &str) -> bool {
        let mut map = self.dirty_map();
        let Some(state) = map.get_mut(db) else {
            return false;
        };
        if state.keys.is_empty() {
            return false;
        }
        !std::mem::replace(&mut state.retrying, true)
    }

    /// Whether the retry task has another pass to run. `false` ends it, and
    /// drops the db's state under the same lock so a later mark starts anew.
    fn next_retry(&self, db: &str) -> bool {
        let mut map = self.dirty_map();
        let Some(state) = map.get(db) else {
            return false;
        };
        if state.keys.is_empty() {
            map.remove(db);
            return false;
        }
        true
    }

    fn schedule_retry(&self, pool: &PgPool, db: &str) {
        if !self.arm_retry(db) {
            return;
        }
        let (this, pool, db) = (self.this.clone(), pool.clone(), db.to_string());
        tokio::spawn(async move {
            let mut delay = RETRY_MIN;
            loop {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(RETRY_MAX);
                let Some(manager) = this.upgrade() else {
                    return;
                };
                if pool.is_closed() || !manager.next_retry(&db) {
                    return;
                }
                manager.fan_out_inner(&pool, &db, None, Pass::Dirty).await;
            }
        });
    }

    /// Re-runs `(conn, query_id)` after an invalidation overlapped its
    /// registration, so the initial result is followed by the correction.
    pub(crate) async fn catch_up(&self, pool: &PgPool, db: &str, conn: ConnId, query_id: String) {
        self.set_dirty(db, &(conn, query_id), true);
        self.fan_out_inner(pool, db, None, Pass::Dirty).await;
        self.schedule_retry(pool, db);
    }

    /// Get-or-insert the shard for `db` (used by `register`). The outer lock
    /// is held only across the entry API; the returned `Arc` clones out.
    async fn shard_insert(&self, db: &str) -> Arc<Mutex<DbSubs>> {
        let mut guard = self.subs.lock().await;
        guard
            .entry(db.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(HashMap::new())))
            .clone()
    }

    /// Clone the shard `Arc` for `db` if it exists (used by `remove`,
    /// `remove_conn`, `fan_out`). The outer lock is held only across the get.
    async fn shard_get(&self, db: &str) -> Option<Arc<Mutex<DbSubs>>> {
        let guard = self.subs.lock().await;
        guard.get(db).cloned()
    }

    /// Whether this manager has a shard for `db`. Shards are retained after
    /// teardown, so a concurrent registration cannot race a notification into
    /// the fast path as an apparent non-subscriber.
    /// Its only caller is the write-set listener, which returns early on
    /// `false`, so it counts the invalidation first.
    pub(crate) async fn has_db(&self, db: &str) -> bool {
        self.note_invalidation(db);
        self.shard_get(db).await.is_some()
    }

    /// Names of the databases with a subscription shard, which includes those
    /// whose subscriptions have all ended. Used by the write-set listener's
    /// reconnect path (ARC-205) to bound its re-fan-out. Reads the outer map
    /// only: a `fan_out` can hold a shard lock across re-run round-trips, and
    /// the listener must not wait for it.
    pub(crate) async fn dbs_with_subs(&self) -> Vec<String> {
        self.sweeps.fetch_add(1, Ordering::SeqCst);
        self.subs.lock().await.keys().cloned().collect()
    }

    /// Reserves `size` bytes of `tx`'s live-result budget and of the server's
    /// for the subscription `(conn, query_id)` about to be registered on
    /// `db`. A resubscribe under the same query id replaces the old
    /// subscription, so its bytes do not count against the check. Refuses
    /// with `PAYLOAD_TOO_LARGE` when the connection's live results would pass
    /// the outbound byte ceiling, and with `OVERLOADED` when the live results
    /// of every connection together would pass the server's budget: a full
    /// server is a state to retry, not a query to narrow.
    pub(crate) async fn reserve_live(
        &self,
        db: &str,
        conn: ConnId,
        query_id: &str,
        tx: &Outbound,
        size: usize,
    ) -> Result<LiveShare, RtDbError> {
        let replaced = match self.shard_get(db).await {
            Some(shard) => shard
                .lock()
                .await
                .get(&(conn, query_id.to_string()))
                .map_or(0, |entry| entry.live.bytes()),
            None => 0,
        };
        tx.try_live_share(size, replaced)
            .map_err(|refused| match refused {
                LiveBudget::Connection => RtDbError::payload_too_large(format!(
                    "this connection's live query results would total {} bytes, over the {} byte \
                     outbound limit; unsubscribe from other queries or narrow this one",
                    tx.live_bytes().saturating_sub(replaced) + size as u64,
                    crate::ws::MAX_OUT_BYTES
                )),
                LiveBudget::Server(total) => RtDbError::new(
                    ErrorCode::Overloaded,
                    format!(
                        "the server's live query results would total {total} bytes, over the {} \
                         byte limit; retry later or subscribe to less data",
                        crate::ws::MAX_SERVER_LIVE_BYTES
                    ),
                ),
            })
    }

    pub async fn remove(&self, db: &str, conn: ConnId, query_id: &str) {
        let Some(shard) = self.shard_get(db).await else {
            return;
        };
        let mut db_subs = shard.lock().await;
        db_subs.remove(&(conn, query_id.to_string()));
        // Empty shard is retained (lazy) — see the struct doc. Evicting here
        // would orphan a concurrently-registered subscription.
    }

    /// RT-043: after a token's allowlist changes, ends every subscription of
    /// `token_id` on `db` whose base table or a lookup table is no longer on it,
    /// each with a `subscribeErr` FORBIDDEN. The fan-out path re-checks the live allowlist
    /// as well, so a replica this call never reaches stops pushing too.
    pub(crate) async fn revoke_out_of_scope(
        &self,
        db: &str,
        token_id: &str,
        tables: Option<&[String]>,
    ) {
        let Some(shard) = self.shard_get(db).await else {
            return;
        };
        let mut db_subs = shard.lock().await;
        for key in out_of_scope_keys(&db_subs, token_id, tables) {
            end_out_of_scope(&mut db_subs, &key);
        }
    }

    /// PA-008 (RT-330): after an owner-scope change (set or clear), ends EVERY
    /// subscription of `token_id` on `db`, each with a `subscribeErr`
    /// FORBIDDEN. An owner change rewrites the row filter of every subscription
    /// the token registered (all were admitted under the old scope), so
    /// clients re-subscribe under the new scope. This must NOT route through
    /// `revoke_out_of_scope(.., Some(&[]))`: the empty allowlist is treated as
    /// unrestricted by `table_in_scope`, so it matches nothing and revokes
    /// nothing. `all_token_keys` ends them unconditionally.
    pub(crate) async fn revoke_token_subs(&self, db: &str, token_id: &str) {
        let Some(shard) = self.shard_get(db).await else {
            return;
        };
        let mut db_subs = shard.lock().await;
        for key in all_token_keys(&db_subs, token_id) {
            end_out_of_scope_with(&mut db_subs, &key, OWNER_CHANGED_MSG);
        }
    }

    pub(crate) async fn authorize_host_push(
        &self,
        pool: &PgPool,
        db: &str,
        conn: ConnId,
        ctx: &PrincipalCtx,
    ) -> Result<(), RtDbError> {
        if ctx.host_capability.is_none() {
            return Ok(());
        }
        let principal = self
            .conn_principals
            .lock()
            .await
            .get(&conn)
            .cloned()
            .ok_or_else(|| RtDbError::forbidden("host subscription requires live identity"))?;
        crate::auth::authorize(pool, &principal, db).await
    }

    pub(crate) async fn bind_principal(&self, conn: ConnId, principal: &crate::auth::Principal) {
        self.conn_principals
            .lock()
            .await
            .insert(conn, principal.clone());
    }

    /// Moves every subscription of `conn` to another identity and re-runs
    /// them under it (the session behind the connection was re-pointed by an
    /// anonymous-to-real merge).
    pub(crate) async fn rebind_principal(
        &self,
        pool: &PgPool,
        db: &str,
        conn: ConnId,
        principal: &crate::auth::Principal,
        ctx: PrincipalCtx,
    ) {
        self.bind_principal(conn, principal).await;
        let Some(shard) = self.shard_get(db).await else {
            return;
        };
        for (key, entry) in shard.lock().await.iter_mut() {
            if key.0 != conn {
                continue;
            }
            entry.principal_ctx = ctx.clone();
            entry.live_principal = Some(principal.clone());
            // The read set depends on the context; the pass rebuilds it.
            entry.table_def = None;
            self.set_dirty(db, key, true);
        }
        self.fan_out_inner(pool, db, None, Pass::Dirty).await;
        self.schedule_retry(pool, db);
    }

    pub async fn remove_conn(&self, db: &str, conn: ConnId) {
        self.conn_principals.lock().await.remove(&conn);
        let Some(shard) = self.shard_get(db).await else {
            return;
        };
        let mut db_subs = shard.lock().await;
        db_subs.retain(|(c, _), _| *c != conn);
        // Empty shard is retained (lazy) — see the struct doc.
    }

    /// Drops every subscription for `db` and removes its shard, used by
    /// `delete-db` to evict a deleted database's live-query state. Live
    /// `/sync` connections to `db` will see errors on their next op (the
    /// schema is gone), which is acceptable for a deleted database. Unlike
    /// `remove`/`remove_conn`, this drops the shard Arc entirely — fine here
    /// because no future `register` will target a deleted db (the next
    /// `submit` for it 404s at `database_exists` before reaching the committer).
    pub async fn drop_db(&self, db: &str) {
        let mut guard = self.subs.lock().await;
        guard.remove(db);
        self.dirty_map().remove(db);
        self.generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(db);
    }

    /// Total active subscriptions across all databases (a dashboard gauge).
    /// Approximate by design — each shard is locked individually after the
    /// outer map is released, so a subscribe/unsubscribe racing this call can
    /// shift the count by one. That is acceptable for a metrics gauge and
    /// avoids holding the outer lock while waiting on every shard's inner
    /// lock (which would re-introduce the global serialization ARC-001
    /// removed).
    pub async fn count(&self) -> usize {
        let shards: Vec<Arc<Mutex<DbSubs>>> = {
            let guard = self.subs.lock().await;
            guard.values().cloned().collect()
        };
        let mut total = 0;
        for shard in shards {
            total += shard.lock().await.len();
        }
        total
    }

    /// Active subscription count for one database. Same lock discipline as
    /// [`count`](Self::count): clone the shard `Arc` under the outer lock, drop
    /// it, then lock the shard — the outer lock is never held while waiting on
    /// the shard, so this cannot deadlock against `fan_out`/`register`/`remove`.
    /// Approximate by design (a concurrent subscribe/unsubscribe can shift the
    /// count by one), which is acceptable for a cap check that runs once per
    /// subscribe before registration.
    pub async fn count_for_db(&self, db: &str) -> usize {
        let shard = { self.subs.lock().await.get(db).cloned() };
        match shard {
            Some(s) => s.lock().await.len(),
            None => 0,
        }
    }

    /// Whether `(conn, query_id)` is already a live subscription on `db`.
    /// Same lock discipline as [`count_for_db`](Self::count_for_db). A
    /// `true` answer means a re-subscribe replaces the entry in place
    /// (`register` overwrites the map key), adding no subscription — the
    /// per-db subscribe cap must not count it (RT-121).
    pub async fn holds(&self, db: &str, conn: ConnId, query_id: &str) -> bool {
        let shard = { self.subs.lock().await.get(db).cloned() };
        match shard {
            Some(s) => s.lock().await.contains_key(&(conn, query_id.to_string())),
            None => false,
        }
    }

    /// Snapshot every active subscription for the inspector endpoint
    /// (`GET /admin/subscriptions`), optionally filtered to one db. Same lock
    /// discipline as [`count`](Self::count): clone the matching shard `Arc`s
    /// under the outer map lock, drop it, then lock shards one at a time — the
    /// outer lock is never held while waiting on a shard, so this cannot
    /// deadlock against `fan_out`/`register`/`remove`. Approximate by design
    /// (a subscribe/unsubscribe racing this call can add or drop a row), which
    /// is acceptable for an operator inspection view. Sorted by `(db, table)`
    /// for stable output; does not touch the single-writer invariant (this is
    /// a read of the shared registry, not a txn execution).
    pub async fn snapshot(&self, db_filter: Option<&str>) -> Vec<SubSnapshot> {
        // Clone the matching shard Arcs under the outer lock, then drop it.
        let shards: Vec<(String, Arc<Mutex<DbSubs>>)> = {
            let guard = self.subs.lock().await;
            guard
                .iter()
                .filter(|(db, _)| db_filter.is_none_or(|f| db.as_str() == f))
                .map(|(db, shard)| (db.clone(), shard.clone()))
                .collect()
        };
        let mut out = Vec::new();
        for (db, shard) in shards {
            let db_subs = shard.lock().await;
            for entry in db_subs.values() {
                out.push(SubSnapshot {
                    db: db.clone(),
                    table: entry.query.table.clone(),
                    terminal: entry.query.terminal_name().to_string(),
                    read_set_class: entry.read_set.class_name().to_string(),
                    principal: principal_snapshot(&entry.principal_ctx),
                });
            }
        }
        out.sort_by(|a, b| a.db.cmp(&b.db).then(a.table.cmp(&b.table)));
        out
    }

    /// Registers a subscription that has already sent its initial
    /// `QueryUpdate` with `last` as the canonical form of that initial result.
    /// Called only by the committer task, immediately after the initial send,
    /// so no fan-out between execute and register can be missed. `owner` is
    /// the subscriber's per-row auth identity (see `SubEntry::owner`).
    /// `table_def` resolves the query's index/field types so an `Indexed` or
    /// `Ordered` ReadSet can be derived for fine-grained invalidation; a `get`
    /// query ignores it. The def is kept with the subscription: the `ReadSet`
    /// is only valid under it, so `fan_out` rebuilds the set and re-runs when
    /// the schema it is given holds a different one.
    /// `initial` is the result just pushed, from which an `Ordered` read seeds
    /// its top-N boundary; every other shape ignores it.
    ///
    /// ENH-005 Task 4: the machine-token table allowlist is enforced here, at
    /// registration, so a scoped token cannot subscribe to a forbidden table.
    /// `fan_out` re-runs need no check — they reuse the stored `principal_ctx`
    /// that was already gated here, and the re-run's `execute_query` call would
    /// re-check harmlessly anyway. Returns `Forbidden` if `principal_ctx.tables`
    /// is a non-empty allowlist that does not contain the query's table; the
    /// sole caller (`handle_subscribe`) propagates the error to the WS client.
    // Each arg is independently required by the committer's register path;
    // bundling them into a context struct would add indirection without
    // reducing coupling (same call as `ws::handle_text_frame`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn register(
        &self,
        db: &str,
        conn: ConnId,
        query_id: String,
        query: Query,
        tx: Arc<Outbound>,
        last: String,
        principal_ctx: PrincipalCtx,
        table_def: &TableDef,
        initial: &QueryResult,
        live: LiveShare,
    ) -> Result<(), RtDbError> {
        authorize_table(&principal_ctx, &query.table)?;
        // The WS subscribe arm binds the connection's principal before the
        // committer registers; a host-capability subscription without one is
        // refused. Other credential-less registrations (internal callers) keep
        // their stored context and are not push-gated.
        let live_principal = self.conn_principals.lock().await.get(&conn).cloned();
        if principal_ctx.host_capability.is_some() && live_principal.is_none() {
            return Err(RtDbError::forbidden(
                "host subscription requires live identity",
            ));
        }
        let mut read_set = ReadSet::from_query(&query, table_def, &principal_ctx);
        if let ReadSet::Ordered(ordered) = &mut read_set {
            ordered.boundary = ordered.boundary_from_result(initial);
        }
        let shard = self.shard_insert(db).await;
        let mut db_subs = shard.lock().await;
        db_subs.insert(
            (conn, query_id),
            SubEntry {
                query,
                tx,
                slot: Arc::new(OutboundSlot::default()),
                live,
                last,
                read_set,
                table_def: Some(table_def.clone()),
                principal_ctx,
                live_principal,
            },
        );
        Ok(())
    }

    /// Re-runs every subscription on `db` whose query table is in
    /// `write_set`, and every one reading a table `schema` no longer has,
    /// pushing a `QueryUpdate` only when the canonical result changed. A
    /// re-run that fails never fails the caller: a retryable error is retried
    /// later, any other ends the subscription with `subscribeErr`. Send errors (receiver
    /// dropped) are ignored; connection teardown is expected to call
    /// `remove_conn` separately.
    ///
    /// Records skip/re-run effectiveness on `self.metrics`, and — for 1 skip in
    /// every `verify_skip_every` — SHADOW-VERIFIES the skip: the query runs
    /// anyway and its result is compared against the last pushed one. A
    /// divergence means the read set under-approximated (a realtime update
    /// would have been dropped), so it is logged at ERROR, counted, and the
    /// corrected result IS pushed — verification repairs as well as reports.
    /// Only read-set skips are verified; the `write_set.tables` fast path above
    /// it is trivially sound (a query reads exactly one table) and verifying it
    /// would cost a round-trip per subscription per write.
    pub(crate) async fn fan_out(
        &self,
        pool: &PgPool,
        db: &str,
        schema: &SchemaDef,
        write_set: &WriteSet,
    ) {
        // ENH-018: wrap the whole re-run pass so a slow subscription (one whose
        // re-run query is expensive) is identifiable in a trace as a child of
        // `committer.mutate`/`committer.scheduled`/…. The per-sub `subs.rerun`
        // spans nest under this one. The body runs in an instrumented `async`
        // block because a sync `Span::enter` guard is `!Send` and would poison
        // this `Send` future across the `.await`s in `fan_out_inner`.
        self.note_invalidation(db);
        let span = tracing::info_span!("subs.fan_out", db, tables = ?write_set.tables);
        self.fan_out_inner(pool, db, Some(schema), Pass::Write(write_set))
            .instrument(span)
            .await;
        self.schedule_retry(pool, db);
    }

    /// ARC-205: re-run EVERY subscription on `db`, ignoring read-set skip
    /// logic entirely. The write-set listener's reconnect path calls this so
    /// subscriptions converge after a LISTEN gap (Postgres NOTIFY has no
    /// replay — whatever was published while the connection was down is
    /// unrecoverable). Read-only, same posture as `fan_out`: no write, no
    /// committer interaction. Bounded by this db's live subscription count;
    /// each re-run goes through the same `FAN_OUT_CONCURRENCY` gate as a
    /// write-driven fan-out.
    pub(crate) async fn refan(&self, pool: &PgPool, db: &str, schema: &SchemaDef) {
        self.note_invalidation(db);
        let span = tracing::info_span!("subs.refan", db);
        self.fan_out_inner(pool, db, Some(schema), Pass::All)
            .instrument(span)
            .await;
        self.schedule_retry(pool, db);
    }

    /// `schema: None` runs the pass under the stored schema.
    async fn fan_out_inner(
        &self,
        pool: &PgPool,
        db: &str,
        schema: Option<&SchemaDef>,
        pass: Pass<'_>,
    ) {
        // Clone the shard Arc out under the outer lock, then drop the outer
        // guard before the per-subscription re-runs. This is the heart of
        // ARC-001: the re-runs (each a Postgres round-trip) hold only this
        // db's shard lock, never the global map lock, so a slow `fan_out` on
        // db A cannot stall writes/subscribes/teardowns on db B.
        let Some(shard) = self.shard_get(db).await else {
            // Dropped database: nothing is owed, and the retry task must end.
            self.dirty_map().remove(db);
            return;
        };
        let mut db_subs = shard.lock().await;

        // A retry pass reads the stored schema, under the shard lock. A
        // non-owner replica can handle a write set before its cache hears of
        // the migration behind it, and retrying under that would never heal.
        let given = schema;
        let stored;
        let schema = match given {
            Some(schema) => schema,
            None => match crate::db::load_schema(pool, db).await {
                Ok(Some(schema)) => {
                    stored = schema;
                    &stored
                }
                Ok(None) => return,
                Err(error) => {
                    tracing::warn!(%error, db, "retry pass: schema load failed");
                    return;
                }
            },
        };

        // ENH-034: decide pass. Classify every matching subscription exactly as
        // before (`decide` is unchanged), but only collect what a concurrent
        // re-run needs — the mutable `entry` borrow doesn't need to span the
        // `.await`s below, so it doesn't have to.
        let dirty = self.dirty_keys(db);
        let mut pending = Vec::new();
        let mut rebuilt = HashSet::new();
        for (key, entry) in db_subs.iter_mut() {
            let examined = match pass {
                Pass::Write(write_set) => write_set.tables.contains(&entry.query.table),
                Pass::All => true,
                Pass::Dirty => dirty.contains(key),
            };
            let table_def = schema.tables.get(&entry.query.table);
            if examined && entry.table_def.as_ref() != table_def {
                entry.read_set = table_def.map_or(ReadSet::Table, |def| {
                    ReadSet::from_query(&entry.query, def, &entry.principal_ctx)
                });
                entry.table_def = table_def.cloned();
                rebuilt.insert(key.clone());
            }
        }
        for (key, entry) in db_subs.iter() {
            let is_dirty = dirty.contains(key);
            if matches!(pass, Pass::Dirty) && !is_dirty {
                continue;
            }
            // ARC-205 reconnect re-fan-out: no write set to reason against, so
            // every subscription re-runs — no skip, no shadow verification.
            let Pass::Write(write_set) = pass else {
                if let Some(metrics) = &self.metrics {
                    metrics.record_subs_rerun(db);
                }
                pending.push((key.clone(), entry, None));
                continue;
            };
            // A query with lookups reads its parent table plus every lookup
            // table, so the dispatch gate consults the union: a write naming a
            // lookup table must reach the re-run pass even though the
            // parent-table fast path (`write_set.tables.contains`) misses it.
            let parent_touched = write_set.tables.contains(&entry.query.table);
            let lookup_touched = entry
                .query
                .lookups
                .iter()
                .any(|lk| write_set.tables.contains(&lk.table));
            // A renamed or dropped table may not be named in the write set.
            let table_gone = !schema.tables.contains_key(&entry.query.table)
                || entry
                    .query
                    .lookups
                    .iter()
                    .any(|lk| !schema.tables.contains_key(&lk.table));
            if !parent_touched && !lookup_touched && !table_gone {
                continue;
            }
            // When only a lookup table was written, the parent-table window
            // skip classes (`ReadSet` reasons only about parent-table writes)
            // are unsound — force the re-run and let the canonical diff absorb
            // the cost (cheap v1 rule; fine-grained skip optimization across
            // joined tables is deferred).
            // A dirty entry's read set may describe a result the subscriber
            // never received, so it cannot justify a skip.
            let verifying = if lookup_touched || is_dirty || table_gone || rebuilt.contains(key) {
                if let Some(metrics) = &self.metrics {
                    metrics.record_subs_rerun(db);
                }
                None
            } else {
                match decide(&entry.read_set, &entry.query.table, write_set) {
                    Decision::Rerun => {
                        if let Some(metrics) = &self.metrics {
                            metrics.record_subs_rerun(db);
                        }
                        None
                    }
                    Decision::Skip(class) => {
                        if let Some(metrics) = &self.metrics {
                            metrics.record_subs_skip(db, class);
                        }
                        if !self.sample_skip_verification() {
                            continue;
                        }
                        if let Some(metrics) = &self.metrics {
                            metrics.record_subs_skip_verification();
                        }
                        Some(class)
                    }
                }
            };
            pending.push((key.clone(), entry, verifying));
        }

        // ENH-034 / ARC-006: execute pass. Each re-run is an independent,
        // read-only Postgres round-trip, so run them concurrently instead of
        // one at a time — this is what was holding the single serialized
        // committer turn open for the full sum of every subscriber's re-run
        // latency (measured: ~3.4s median with 100 subscribers on a bulk
        // delete). Bounded via `FAN_OUT_CONCURRENCY` so a bulk write with many
        // subscribers doesn't open one connection per subscription against the
        // shared pool — `RTDB_POOL_MAX_CONNECTIONS`' default sizing already
        // accounts for "one committer task + N sub re-runs per db"
        // (`config/mod.rs`). `db_subs` stays locked and untouched across this
        // pass (no other task can observe or mutate it), so the apply pass
        // below always finds each entry.
        let results: Vec<_> = reruns(pending, pool, db, schema).collect().await;

        // One bounded-concurrency live lookup per credential, after queries and
        // before publication. No awaited lookups remain in the apply pass.
        // Only what re-ran can push, so only its credentials are looked up.
        let ran: Vec<_> = results
            .iter()
            .filter_map(|(key, ..)| db_subs.get_key_value(key))
            .collect();
        let ran_entries: Vec<&SubEntry> = ran.iter().map(|(_, entry)| *entry).collect();
        let principal_states = principal_liveness(&ran_entries, |principal, admin| async move {
            crate::auth::push_still_authorized(pool, &principal, db, admin).await
        })
        .await;

        // Session liveness (same bounded shape): a user session revoked by any
        // path — or expired — has its subscriptions dropped before publication,
        // closing the push hole the per-op checks can't reach (a stale fan-out
        // has no "next op"). Subs without a session hash (machine/system) are
        // unaffected.
        let session_states = session_liveness(&ran_entries, |hash| async move {
            crate::auth::session::session_fan_out_alive(pool, &hash).await
        })
        .await;
        let token_scopes = token_scope(pool, &ran).await;
        // A dead credential ends all of its subscriptions, re-run or not.
        apply_principal_liveness(&mut db_subs, &principal_states);
        apply_session_liveness(&mut db_subs, &session_states);
        apply_token_scope(&mut db_subs, &token_scopes);

        // A write set can reach a non-owner replica before its schema cache
        // catches up, so a failure ends nothing while the stored schema
        // differs: the retry pass decides under that one.
        let outdated = match given {
            Some(given)
                if results
                    .iter()
                    .any(|(.., rerun)| matches!(rerun, Err(e) if !is_retryable(e))) =>
            {
                !matches!(
                    crate::db::load_schema(pool, db).await,
                    Ok(Some(stored)) if stored == *given
                )
            }
            _ => false,
        };

        // Apply pass: the same bookkeeping as the former sequential loop,
        // driven from the reduced re-runs instead of an in-place iteration.
        for (key, verifying, rerun) in results {
            let query_id = key.1.as_str();
            let Some(entry) = db_subs.get_mut(&key) else {
                continue;
            };
            let rerun = match rerun {
                Ok(rerun) => rerun,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        db,
                        query_id,
                        "subscription re-run failed"
                    );
                    // A permanent failure ends the subscription, once the
                    // push gates allow telling the subscriber.
                    if is_retryable(&err)
                        || outdated
                        || !principal_may_push(entry, &principal_states)
                        || !session_may_push(entry, &session_states)
                        || !token_may_push(entry, &token_scopes)
                    {
                        self.set_dirty(db, &key, true);
                    } else {
                        self.set_dirty(db, &key, false);
                        end_with_error(&mut db_subs, &key, err);
                    }
                    continue;
                }
            };

            // Refresh an `Ordered` read's top-N boundary from the result just
            // computed. A diff-suppressed re-run recomputes the same boundary,
            // and a re-run that errored above left the previous one in place —
            // still correct, since the previous result is then still current.
            if let ReadSet::Ordered(ordered) = &mut entry.read_set {
                ordered.boundary = rerun.boundary;
            }

            if rerun.canon == entry.last {
                self.set_dirty(db, &key, false);
                // Unchanged. For a verification pass this is the expected
                // outcome — the skip was correct, and it cost one round-trip to
                // prove it.
                continue;
            }

            if let Some(class) = verifying {
                // The skip decision was WRONG: we had decided this write could
                // not change the result, and it did. That is the one failure
                // mode invalidation must never have, and it is silent without
                // this check — so shout, count it, and fall through to push the
                // corrected result so the subscriber is repaired rather than
                // left stale.
                if let Some(metrics) = &self.metrics {
                    metrics.record_subs_missed_push(db);
                }
                tracing::error!(
                    db,
                    query_id,
                    class = ?class,
                    table = %entry.query.table,
                    read_set = ?entry.read_set,
                    "MISSED PUSH: subscription invalidation skipped a re-run whose result had \
                     changed — this is an invalidation soundness bug. Pushing the corrected \
                     result. Report the class + read_set + query shape."
                );
            }

            if !principal_may_push(entry, &principal_states)
                || !session_may_push(entry, &session_states)
                || !token_may_push(entry, &token_scopes)
            {
                self.set_dirty(db, &key, true);
                continue;
            }
            self.set_dirty(db, &key, false);
            // `push` is present exactly when the canonical result moved
            // against the same `last` compared above. A result that moved
            // but did not serialize is skipped without touching `last`, so
            // the next change retries it.
            let Some(text) = rerun.push else {
                continue;
            };
            entry.last = rerun.canon;
            entry.live.set(text.len());
            let _ = entry.tx.send_coalesced_text(&entry.slot, text);
        }

        // Subscriptions that ended since they were marked owe nothing.
        if let Some(state) = self.dirty_map().get_mut(db) {
            state.keys.retain(|key| db_subs.contains_key(key));
        }
    }
}

#[cfg(test)]
mod dirty_tests {
    use super::*;

    #[test]
    fn a_dirty_mark_arms_one_retry_until_cleared() {
        let manager = SubscriptionManager::new();
        let key = (1, "q".to_string());

        assert!(!manager.arm_retry("db"));
        manager.set_dirty("db", &key, true);
        assert!(manager.arm_retry("db"));
        assert!(!manager.arm_retry("db"), "one retry task per db");
        assert!(manager.next_retry("db"));

        manager.set_dirty("db", &key, false);
        assert!(!manager.next_retry("db"));
        manager.set_dirty("db", &key, true);
        assert!(manager.arm_retry("db"), "a later mark starts anew");
    }

    #[tokio::test]
    async fn a_failed_rerun_marks_the_entry_dirty_and_arms_a_retry() {
        let manager = SubscriptionManager::new();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy("postgres://127.0.0.1:1/x")
            .unwrap();
        let schema: SchemaDef = serde_json::from_value(serde_json::json!({
            "tables": {"agents": {"fields": {"name": {"type": "string"}}}}
        }))
        .unwrap();
        let tx = crate::ws::Outbound::for_test();
        let key = (1, "q".to_string());
        manager.shard_insert("db").await.lock().await.insert(
            key.clone(),
            SubEntry {
                query: serde_json::from_value(serde_json::json!({"table": "agents"})).unwrap(),
                tx: tx.clone(),
                slot: Arc::new(OutboundSlot::default()),
                live: tx.live_share(0),
                last: "[]".into(),
                read_set: ReadSet::Table,
                table_def: None,
                principal_ctx: PrincipalCtx::bypass(),
                live_principal: None,
            },
        );
        let mut write_set = WriteSet::default();
        write_set.tables.insert("agents".to_string());

        manager.fan_out(&pool, "db", &schema, &write_set).await;

        assert!(manager.dirty_keys("db").contains(&key));
        assert!(manager.dirty_map()["db"].retrying);
    }

    /// A pass holding a schema older than a subscription (a non-owner replica's
    /// listener racing a push) must not end it for reading an "unknown" table.
    #[tokio::test]
    async fn a_pass_under_an_outdated_schema_does_not_end_the_subscription() {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".to_string());
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        crate::db::bootstrap(&pool).await.unwrap();
        let db = format!("t{}", uuid::Uuid::now_v7().simple());
        crate::db::create_database(&pool, &db).await.unwrap();
        let current: SchemaDef = serde_json::from_value(serde_json::json!({"tables": {"items": {
            "fields": { "name": { "type": "string" } }
        }}}))
        .unwrap();
        crate::ddl::push_schema(&pool, &db, current.clone())
            .await
            .unwrap();
        let outdated: SchemaDef =
            serde_json::from_value(serde_json::json!({"tables": {}})).unwrap();

        let manager = SubscriptionManager::new();
        let (tx, mut rx) = crate::ws::Outbound::channel(8);
        manager.shard_insert(&db).await.lock().await.insert(
            (1, "q".to_string()),
            SubEntry {
                table_def: current.tables.get("items").cloned(),
                read_set: ReadSet::Table,
                query: serde_json::from_value(serde_json::json!({"table": "items"})).unwrap(),
                tx: tx.clone(),
                slot: Arc::new(crate::ws::OutboundSlot::default()),
                live: tx.live_share(0),
                last: "before".into(),
                principal_ctx: PrincipalCtx::bypass(),
                live_principal: None,
            },
        );
        let mut write_set = WriteSet::default();
        write_set.tables.insert("items".to_string());

        manager.fan_out(&pool, &db, &outdated, &write_set).await;
        let frame = tokio::time::timeout(Duration::from_secs(60), rx.recv()).await;

        crate::db::drop_database(&pool, &db).await.unwrap();
        let message = frame.ok().flatten().and_then(|f| f.into_msg().ok());
        assert!(
            matches!(
                message,
                Some(crate::protocol::ServerMessage::QueryUpdate { .. })
            ),
            "got {message:?}"
        );
    }

    /// Credentials are looked up only for the subscriptions a pass re-ran: a
    /// revoked one survives a write that re-runs nothing and ends with the
    /// first write that re-runs it.
    #[tokio::test]
    async fn a_write_that_reruns_nothing_checks_no_credential() {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".to_string());
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        crate::db::bootstrap(&pool).await.unwrap();
        let schema: SchemaDef = serde_json::from_value(serde_json::json!({
            "tables": {"agents": {"fields": {"name": {"type": "string"}}}}
        }))
        .unwrap();
        let manager = SubscriptionManager::new();
        let tx = crate::ws::Outbound::for_test();
        let key = (1, "q".to_string());
        manager.shard_insert("db").await.lock().await.insert(
            key.clone(),
            SubEntry {
                query: serde_json::from_value(serde_json::json!({"table": "agents"})).unwrap(),
                tx: tx.clone(),
                slot: Arc::new(OutboundSlot::default()),
                live: tx.live_share(0),
                last: "[]".into(),
                read_set: ReadSet::Table,
                table_def: schema.tables.get("agents").cloned(),
                principal_ctx: PrincipalCtx {
                    session_hash: Some("no-such-session".into()),
                    ..PrincipalCtx::bypass()
                },
                live_principal: None,
            },
        );
        let mut write_set = WriteSet::default();
        write_set.tables.insert("other".to_string());
        manager.fan_out(&pool, "db", &schema, &write_set).await;
        assert!(manager.holds("db", 1, "q").await);

        write_set.tables.insert("agents".to_string());
        manager.fan_out(&pool, "db", &schema, &write_set).await;
        assert!(!manager.holds("db", 1, "q").await);
    }

    #[test]
    fn only_server_side_failures_are_retried() {
        assert!(is_retryable(&RtDbError::overloaded()));
        assert!(is_retryable(&RtDbError::internal("internal error")));
        assert!(!is_retryable(&RtDbError::bad_request("no such index")));
        assert!(!is_retryable(&RtDbError::forbidden("no")));
    }
}
