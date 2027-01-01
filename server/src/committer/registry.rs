//! The per-db committer channel registry (ARC-305): the `db -> ChannelEntry`
//! map, its state transitions, and the `channel_for` spawn path built on them.
//! Every transition of an entry's lifecycle (live, draining, retired shadow,
//! spawned, evicted) is a named method here, so the single-writer argument —
//! a new committer starts only after the old one is dead — reads off one file.

use super::*;

/// Bound on each per-db committer task's inbox.
const CHANNEL_BUFFER: usize = 64;

/// Bound on how long `channel_for` waits for a draining entry's committer
/// task to exit (ARC-015) before giving up and surfacing an error, rather
/// than hanging forever on a stuck drain.
const CHANNEL_DRAIN_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

/// One entry in the per-db channel map: the committer's sender plus the last
/// time a client request touched this database (ARC-102 step 4). `last_activity`
/// is refreshed on every `channel_for` hit, so it reflects client demand — a db
/// whose only activity is its pollers ticking (and finding nothing to do) reads
/// as idle and is reclaimable. Monotonic `Instant`, not wall-clock, so the idle
/// comparison is immune to clock jumps.
pub(super) struct ChannelEntry {
    pub(super) sender: mpsc::Sender<CommitterRequest>,
    pub(super) last_activity: std::time::Instant,
    /// Set by the idle-reclaim sweep when it has enqueued `Shutdown` for this
    /// db's committer. A `channel_for` caller that finds a draining entry must
    /// NOT use its sender (the task is exiting) — it waits for the supervisor
    /// to clear the entry on the task's exit, then spawns a fresh task. This is
    /// what keeps the single-writer invariant intact across idle reclamation:
    /// the new committer can start only after the old one is dead (ARC-102
    /// step 4). `drop_db` does not need this — it deletes the db, so a
    /// concurrent `channel_for` misses `database_exists` and never respawns.
    pub(super) draining: bool,
    /// Notified (ARC-015) when the entry's committer task has exited and the
    /// supervisor closure has removed it from the registry. A `channel_for`
    /// caller waiting on a draining entry awaits this instead of sleep-polling
    /// the map every 2ms. See `channel_for`'s drain-wait for the
    /// missed-wakeup-safe registration order.
    pub(super) drained: Arc<Notify>,
    /// ENH-022 Stage 4: `Some` on the OWNING replica — the one-connection
    /// lease pool whose backend holds the db's advisory lock; the committer
    /// runs on it (writes and lease share one backend, so no other replica can
    /// ever be mid-write), while its pollers run on the main pool. `None` = a
    /// SHADOW committer on a non-owner: read arms (Subscribe's initial run) work, every write arm
    /// rejects with OVERLOADED, and a write submit attempts the ownership
    /// upgrade first (`submit`'s needs-write path) — which is the failover
    /// path when the owner dies and its backend releases the lock.
    pub(super) lease: Option<PgPool>,
    /// ARC-001: flipped when a write turn finds that the lease backend no
    /// longer holds the advisory lock (the old backend died and released it).
    /// `run_committer` checks it at the start of every write turn and demotes
    /// to a shadow instead of writing unlocked. `None` on shadows and
    /// single-instance committers.
    pub(super) lease_lost: Option<Arc<AtomicBool>>,
}

impl ChannelEntry {
    /// Flags the entry as draining and returns the sender its `Shutdown` goes
    /// to. The entry stays in the map: only the supervisor removes it, on the
    /// task's exit, which is what lets a waiting `channel_for` proceed.
    fn begin_drain(&mut self) -> mpsc::Sender<CommitterRequest> {
        self.draining = true;
        self.sender.clone()
    }
}

/// What `Entries::lookup` found for a database.
pub(super) enum Lookup {
    /// A live (non-draining) entry; its idle clock was refreshed. `shadow` is
    /// true when the entry holds no ownership lease.
    Live {
        sender: mpsc::Sender<CommitterRequest>,
        shadow: bool,
    },
    /// The entry's committer is exiting. Its sender must NOT be used; the
    /// caller registers on this `Notify` and waits for the supervisor to
    /// clear the entry.
    Draining(Arc<Notify>),
    /// No entry: the caller spawns one.
    Absent,
}

/// The `db -> ChannelEntry` map and the lock around it. Clone is a reference
/// bump, so the supervisor closures and the idle sweep hold their own handle.
#[derive(Clone)]
pub(super) struct ChannelRegistry {
    entries: Arc<Mutex<HashMap<String, ChannelEntry>>>,
    metrics: Arc<Metrics>,
}

/// The locked map. Every transition of the map runs against one `Entries`, so
/// the lock scope stays visible at the call site, and every method is
/// synchronous: no `.await` is hidden inside a transition. The lock guards the
/// map alone and is never held across a spawn, which opens a Postgres
/// connection; `channel_for`'s check-then-spawn is made atomic by
/// `Committers::spawn_lock` around it, not by this lock.
pub(super) struct Entries<'a> {
    map: tokio::sync::MutexGuard<'a, HashMap<String, ChannelEntry>>,
    metrics: &'a Metrics,
}

impl ChannelRegistry {
    pub(super) fn new(metrics: Arc<Metrics>) -> Self {
        Self {
            entries: Arc::new(Mutex::new(HashMap::new())),
            metrics,
        }
    }

    pub(super) async fn lock(&self) -> Entries<'_> {
        Entries {
            map: self.entries.lock().await,
            metrics: &self.metrics,
        }
    }

    /// Removes `db`'s entry unconditionally (`drop_db`).
    pub(super) async fn remove(&self, db: &str) -> Option<ChannelEntry> {
        self.lock().await.remove(db, None)
    }

    /// Removes `db`'s entry only if it still holds `sender` (the
    /// `same_channel` guard against clobbering a concurrent respawn under the
    /// same db key). A failed send's eviction.
    pub(super) async fn evict_if_same(&self, db: &str, sender: &mpsc::Sender<CommitterRequest>) {
        self.lock().await.remove(db, Some(sender));
    }

    /// True when `db` has a channel entry (draining or not).
    pub(super) async fn is_spawned(&self, db: &str) -> bool {
        self.entries.lock().await.contains_key(db)
    }

    /// True when THIS replica holds `db`'s ownership lease: a live,
    /// non-draining entry with `lease: Some` whose lease has not been lost
    /// (ARC-001: a lease whose backend died and was reconnected without
    /// re-acquiring the lock no longer counts as ownership).
    pub(super) async fn is_owner(&self, db: &str) -> bool {
        let guard = self.entries.lock().await;
        guard.get(db).is_some_and(|entry| {
            !entry.draining
                && entry.lease.is_some()
                && !entry
                    .lease_lost
                    .as_ref()
                    .is_some_and(|lost| lost.load(std::sync::atomic::Ordering::SeqCst))
        })
    }

    /// Snapshot of the dbs whose last client activity is at least `threshold`
    /// old, taken under the lock and returned so the caller's async per-db
    /// checks never hold it.
    pub(super) async fn idle_candidates(
        &self,
        now: std::time::Instant,
        threshold: std::time::Duration,
    ) -> Vec<String> {
        let guard = self.entries.lock().await;
        guard
            .iter()
            .filter(|(_, e)| {
                now.checked_duration_since(e.last_activity)
                    .is_some_and(|age| age >= threshold)
            })
            .map(|(db, _)| db.clone())
            .collect()
    }

    /// Enqueues `Shutdown` and marks `db`'s entry draining, but only if the
    /// entry is still live and STILL idle: the re-check under the lock lets a
    /// request that arrived between the snapshot and now refresh the clock and
    /// survive. The send happens under the same lock and the mark follows only
    /// a delivered `Shutdown`: with a full queue the entry stays live, since no
    /// task would ever exit to clear a draining one. Returns whether the entry
    /// is now draining. It is never removed here — `channel_for` must not hand
    /// out a dying sender, so a request arriving during the drain waits for the
    /// supervisor to clear the entry on the task's exit before spawning a
    /// fresh task (ARC-102 step 4).
    pub(super) async fn begin_idle_drain(
        &self,
        db: &str,
        now: std::time::Instant,
        threshold: std::time::Duration,
    ) -> bool {
        let mut guard = self.entries.lock().await;
        match guard.get_mut(db) {
            Some(entry)
                if !entry.draining
                    && now
                        .checked_duration_since(entry.last_activity)
                        .is_some_and(|age| age >= threshold) =>
            {
                entry.draining = entry.sender.try_send(CommitterRequest::Shutdown).is_ok();
                entry.draining
            }
            _ => false,
        }
    }

    /// SEC-127: supervisor — evicts the cached sender when the committer task
    /// exits (panic or normal completion), so a dead entry is cleared
    /// immediately rather than lingering until `submit`'s send-failure path
    /// catches up on the next request. The `same_channel` guard avoids
    /// clobbering a concurrent respawn under the same db key. For a draining
    /// entry this removal is also the signal a waiting `channel_for` caller
    /// loops on (ARC-102 step 4).
    fn supervise(
        &self,
        db: String,
        committer: tokio::task::JoinHandle<()>,
        supervised: mpsc::Sender<CommitterRequest>,
    ) {
        let registry = self.clone();
        tokio::spawn(async move {
            let _ = committer.await;
            let mut entries = registry.lock().await;
            if let Some(entry) = entries.remove(&db, Some(&supervised)) {
                // ARC-015: wake any `channel_for` caller parked on this
                // entry's drain-wait. Done under the same lock as the
                // removal so it races correctly against a waiter's
                // registration (see `channel_for`'s drain-wait comment).
                entry.drained.notify_waiters();
            }
        });
    }
}

impl Entries<'_> {
    /// Classifies `db`'s entry. A `Live` hit refreshes the idle clock
    /// (ARC-102 step 4).
    pub(super) fn lookup(&mut self, db: &str) -> Lookup {
        match self.map.get_mut(db) {
            None => Lookup::Absent,
            Some(entry) if entry.draining => Lookup::Draining(entry.drained.clone()),
            Some(entry) => {
                entry.last_activity = std::time::Instant::now();
                Lookup::Live {
                    sender: entry.sender.clone(),
                    shadow: entry.lease.is_none(),
                }
            }
        }
    }

    /// ENH-022 Stage 4/4c upgrade (takeover): retires a live SHADOW so the
    /// spawn path can take the ownership lease — the failover path when the
    /// previous owner has died or never answered a forward. Returns the
    /// retired shadow's sender (the caller enqueues `Shutdown`) and its
    /// drain-completion `Notify`. `None` for a draining entry (the caller
    /// waits on it via [`Self::lookup`]), an owner, or a missing entry. Does
    /// not touch `last_activity`.
    pub(super) fn begin_drain_shadow(
        &mut self,
        db: &str,
    ) -> Option<(mpsc::Sender<CommitterRequest>, Arc<Notify>)> {
        let entry = self.map.get_mut(db)?;
        if entry.draining || entry.lease.is_some() {
            return None;
        }
        let sender = entry.begin_drain();
        Some((sender, entry.drained.clone()))
    }

    pub(super) fn insert(&mut self, db: String, entry: ChannelEntry) {
        self.map.insert(db, entry);
    }

    /// ENH-049: the ONLY way a registry entry leaves the map. Decrements the
    /// `rtdb_leases_owned` gauge when the removed entry held the ownership
    /// lease, so the gauge tracks the map on every removal path (drop-db,
    /// committer task exit via the supervisor, failed send) instead of
    /// drifting. When `only_if_sender` is `Some`, the removal applies only if
    /// the cached entry still holds that exact sender (the `same_channel`
    /// guard against clobbering a concurrent respawn under the same db key).
    fn remove(
        &mut self,
        db: &str,
        only_if_sender: Option<&mpsc::Sender<CommitterRequest>>,
    ) -> Option<ChannelEntry> {
        let matches = match only_if_sender {
            Some(sender) => self
                .map
                .get(db)
                .is_some_and(|current| current.sender.same_channel(sender)),
            None => self.map.contains_key(db),
        };
        if !matches {
            return None;
        }
        let entry = self.map.remove(db);
        if entry.as_ref().is_some_and(|e| e.lease.is_some()) {
            self.metrics.lease_owned_dec();
        }
        entry
    }
}

/// How a freshly spawned committer relates to the db's ownership lease.
struct SpawnPlan {
    /// The pool the committer runs on: the lease pool for an owner under
    /// multi-instance, the main pool otherwise.
    ctx_pool: PgPool,
    poller_pool: PgPool,
    lease: Option<PgPool>,
    lease_lost: Option<Arc<AtomicBool>>,
    owns_writes: bool,
}

impl Committers {
    /// The shared tail of `channel_for`'s two drain-wait arms (ARC-012): the
    /// caller registers `notified` + `enable()` WHILE STILL HOLDING the
    /// registry lock (the race-safety requirement — see the draining-arm
    /// comment there), DROPS the guard, and only then calls this, which awaits
    /// the drain-completion notify bounded by `deadline`. This helper performs
    /// no `.await` before the guard is gone — it never touches the registry.
    async fn wait_drained(
        &self,
        notified: std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>,
        deadline: std::time::Instant,
    ) -> Result<(), RtDbError> {
        if std::time::Instant::now() >= deadline {
            return Err(RtDbError::internal(
                "committer for database is draining and did not exit in time",
            ));
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let _ = tokio::time::timeout(remaining, notified).await;
        Ok(())
    }

    /// Returns `db`'s committer sender, lazily spawning the task on first use.
    ///
    /// Lock discipline: two locks, and the spawn lock is always taken before
    /// the registry lock, never the other way round. The registry lock guards
    /// the map alone and is held only for a lookup or a transition: the
    /// cache-hit fast path checks and releases it, the drain-wait arms release
    /// it before awaiting, and the miss path takes it for the double-check and
    /// again for the insert, each time only for that step. On a miss the lock
    /// is dropped before the `database_exists` query. The caller then takes
    /// the spawn lock and holds it across `plan_spawn`, which under
    /// multi-instance opens the database's ownership-lease connection — a
    /// Postgres connect that waits out its 5 s limit whenever Postgres is slow
    /// or out of connections. The registry lock is released for all of that,
    /// so requests of every other database on the replica pass meanwhile. The
    /// double-check lookup under the registry lock, inside the spawn lock, is
    /// what keeps two callers from spawning one database.
    ///
    /// ARC-102 step 4: an entry flagged `draining` (the idle-reclaim sweep has
    /// enqueued `Shutdown`) is NEVER handed out — its task is exiting, so a
    /// request queued on its sender would either race the shutdown or hang. A
    /// caller that finds a draining entry waits for the supervisor to clear it
    /// on the task's exit, then loops to pick up a concurrent respawn or spawn
    /// one itself. This bounds the loop so a stuck drain surfaces as an error
    /// instead of a hang, and guarantees the new committer starts only after the
    /// old one is dead — preserving the single-writer invariant.
    /// `upgrade` requests the ownership upgrade (ENH-022 Stage 4): if the
    /// cached entry is a SHADOW (non-owner), retire it and loop; the spawn
    /// path then takes the lease (or loses the race to a new owner, yielding
    /// a fresh shadow whose write arm replies OVERLOADED). Stage 4c moved the
    /// every-write upgrade onto the forward-timeout path — `submit` forwards
    /// a shadow's write to the owner and calls this ONLY when no owner
    /// answered — so ownership now follows demand solely as the failover
    /// path, which is what keeps a write from ping-ponging the lease between
    /// replicas under a load balancer.
    ///
    /// Returns the sender plus whether it belongs to a SHADOW (`false` =
    /// this replica owns `db`'s lease, or the server is single-instance).
    pub(super) async fn channel_for(
        &self,
        db: &str,
        upgrade: bool,
    ) -> Result<(mpsc::Sender<CommitterRequest>, bool), RtDbError> {
        let deadline = std::time::Instant::now() + CHANNEL_DRAIN_DEADLINE;
        loop {
            let mut entries = self.channels.lock().await;
            if upgrade
                && self.multi_instance
                && let Some((sender, notify)) = entries.begin_drain_shadow(db)
            {
                // Retire the shadow (its exit clears the entry) and loop —
                // the spawn path then takes the ownership lease. Register on
                // `drained` before dropping the lock, as in the draining arm.
                // ENH-049: logged here, once per retired shadow, because this
                // is the failover moment operators alert on; a stale forward
                // that times out after the takeover finds an owner and never
                // reaches this arm.
                tracing::warn!(
                    db = %db,
                    instance_id = %self.instance_id,
                    "attempting ownership-lease takeover: no owner answered a forward, or the wake sweep found the lease free"
                );
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                drop(entries);
                let _ = sender.send(CommitterRequest::Shutdown).await;
                self.wait_drained(notified.as_mut(), deadline).await?;
                continue;
            }
            match entries.lookup(db) {
                Lookup::Live { sender, shadow } => return Ok((sender, shadow)),
                Lookup::Draining(notify) => {
                    // ARC-015: register interest in this entry's
                    // drain-completion `Notify` — via `notified()` +
                    // `enable()` — while STILL holding the lock, then await
                    // it (bounded by `deadline`) after releasing. The
                    // supervisor closure that removes a draining entry and
                    // calls `notify_waiters()` (`ChannelRegistry::supervise`)
                    // also needs this same lock, so whichever side acquires
                    // it second is guaranteed to observe the other's effect:
                    // `enable()` can never miss a concurrent
                    // `notify_waiters()`. `enable()` (not a bare `.await` on
                    // `notified()`) is required here — a `Notified` future
                    // only registers as a waiter once polled/enabled, so
                    // constructing it is not by itself race-safe. This
                    // replaces the old 2ms sleep-poll without reintroducing
                    // its race.
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    drop(entries);
                    self.wait_drained(notified.as_mut(), deadline).await?;
                    continue;
                }
                Lookup::Absent => drop(entries),
            }

            // Miss: confirm the db exists with no lock held, then spawn under
            // the spawn lock, double-checking under the registry lock in case
            // another caller spawned while we queried. The registry lock is
            // released before the lease connect and taken again for the
            // insert; the spawn lock is held from the double-check to the
            // insert, which is what makes check-then-spawn atomic.
            if !database_exists(&self.pool, db).await? {
                return Err(RtDbError::not_found(format!("database '{db}' not found")));
            }
            let spawn_guard = self.spawn_lock.lock().await;
            let mut entries = self.channels.lock().await;
            match entries.lookup(db) {
                Lookup::Live { sender, shadow } => return Ok((sender, shadow)),
                // Someone marked it draining while we checked existence.
                Lookup::Draining(_) => {
                    drop(entries);
                    drop(spawn_guard);
                    continue;
                }
                Lookup::Absent => {}
            }
            drop(entries);
            let plan = self.plan_spawn(db).await?;
            let mut entries = self.channels.lock().await;
            return Ok(self.spawn_entry(db, plan, &mut entries));
        }
    }

    /// Decides how a new committer for `db` relates to the ownership lease.
    ///
    /// ENH-022 Stage 4: in multi-instance mode, first writer to a db takes the
    /// ownership lease (advisory lock on a dedicated one-connection pool) and
    /// runs the committer ON it — writes and lease share one backend, so no
    /// replica can be mid-write while another owns (the pollers do not run on
    /// it, see ARC-005 below). A replica
    /// that LOSES the acquire gets a SHADOW committer instead: read arms work,
    /// write arms reject OVERLOADED, and a write submit attempts the upgrade
    /// (the failover path once the owner dies).
    ///
    /// ARC-005 (prereq for ARC-001): pollers (scheduler, mutation-log
    /// cleanup, reaper, quota warmer) run on the MAIN pool, not the lease
    /// pool. The lease pool is a single-connection pool whose backend holds
    /// the advisory lock; letting pollers share it would have them compete
    /// with the committer for that one connection. The committer and its
    /// document writes stay on the lease pool.
    async fn plan_spawn(&self, db: &str) -> Result<SpawnPlan, RtDbError> {
        if !self.multi_instance {
            return Ok(SpawnPlan {
                ctx_pool: self.pool.clone(),
                poller_pool: self.pool.clone(),
                lease: None,
                lease_lost: None,
                owns_writes: true,
            });
        }
        match acquire_ownership_lease(&self.pool, db).await {
            Ok((lease_pool, lost)) => {
                // ENH-049: this acquire won the advisory-lock race.
                self.metrics.record_lease_acquired();
                Ok(SpawnPlan {
                    ctx_pool: lease_pool.clone(),
                    poller_pool: self.pool.clone(),
                    lease: Some(lease_pool),
                    lease_lost: Some(lost),
                    owns_writes: true,
                })
            }
            Err(err) if err.message.contains(lease::SHADOW_CONFLICT_MARKER) => {
                // ENH-049: the lease is held elsewhere — this replica becomes
                // a shadow. Classified by the marker phrase, not the code
                // (RT-041: the lease-contested answer is now OVERLOADED, and
                // the marker is what stably identifies it).
                self.metrics.record_lease_contended();
                Ok(SpawnPlan {
                    ctx_pool: self.pool.clone(),
                    poller_pool: self.pool.clone(),
                    lease: None,
                    lease_lost: None,
                    owns_writes: false,
                })
            }
            Err(err) => Err(err),
        }
    }

    /// Spawns `db`'s committer, its supervisor and (on a writer) its pollers,
    /// then inserts the entry. Runs under the registry lock the caller holds
    /// in `entries` and under the spawn lock (`channel_for`'s miss path, which
    /// has double-checked the map inside that lock); it has no `.await`.
    fn spawn_entry(
        &self,
        db: &str,
        plan: SpawnPlan,
        entries: &mut Entries<'_>,
    ) -> (mpsc::Sender<CommitterRequest>, bool) {
        let SpawnPlan {
            ctx_pool,
            poller_pool,
            lease,
            lease_lost,
            owns_writes,
        } = plan;
        let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
        let committer_handle = tokio::spawn(run_committer(
            self.make_ctx(db.to_string(), ctx_pool, owns_writes, lease_lost.clone()),
            rx,
        ));
        self.channels
            .supervise(db.to_string(), committer_handle, tx.clone());
        if owns_writes {
            self.spawn_pollers(db, &poller_pool, &tx);
        }
        let is_shadow = lease.is_none();
        if lease.is_some() {
            // ENH-049: the gauge counts live channel entries that hold a
            // lease; the matching decrement is `Entries::remove` — the one
            // removal path of this map.
            self.metrics.lease_owned_inc();
            tracing::info!(
                db = %db,
                instance_id = %self.instance_id,
                "ownership lease acquired; committer is owner"
            );
        }
        entries.insert(
            db.to_string(),
            ChannelEntry {
                sender: tx.clone(),
                last_activity: std::time::Instant::now(),
                draining: false,
                drained: Arc::new(Notify::new()),
                lease,
                lease_lost,
            },
        );
        (tx, is_shadow)
    }

    /// The per-db poller tasks a WRITER replica runs beside its committer.
    /// None of them writes a document table: each enqueues work back through
    /// the committer's channel and exits when that channel closes.
    fn spawn_pollers(&self, db: &str, pool: &PgPool, tx: &mpsc::Sender<CommitterRequest>) {
        tokio::spawn(scheduler::run_scheduler(
            pool.clone(),
            db.to_string(),
            tx.clone(),
        ));
        // Per-db dedup-row expiry sweep (ARC-007): owns `mutation_log`'s
        // periodic DELETE so `mutation_log::check` is a pure SELECT on the
        // hot path.
        tokio::spawn(mutation_log::run_cleanup(
            pool.clone(),
            db.to_string(),
            self.hot.clone(),
            tx.clone(),
        ));
        // Per-db TTL reaper: enqueues a fire-and-forget `RunReaper` every
        // `ttl_sweep_interval`; the committer's `handle_reaper` performs the
        // batch delete inside its serialized turn. Exits on channel close or
        // db removal.
        tokio::spawn(crate::reaper::run_reaper(
            pool.clone(),
            db.to_string(),
            tx.clone(),
            self.ttl_sweep_interval,
            self.schemas.clone(),
        ));
        // Per-db storage-quota cache warmer (ARC-004): periodically
        // re-measures the db's on-disk size off the committer turn so
        // `enforce` is a cheap stale-read. A no-op tick when no storage cap
        // is set.
        tokio::spawn(run_quota_warmer(
            pool.clone(),
            db.to_string(),
            self.quotas.clone(),
            self.hot.clone(),
            std::time::Duration::from_secs(self.quota_cache_ttl_secs),
            tx.clone(),
        ));
    }
}
