# Architecture — par-rt-db server internals

How the server is actually built: the committer, the per-database background
tasks, the data pipeline, transports, auth, storage, quotas, and the admin
surface. Written for contributors and agents changing server internals;
[`../CLAUDE.md`](../CLAUDE.md) holds the agent guidance and the invariant list,
and the root [`../README.md`](../README.md) holds the HTTP/WS surface.

The protocol and semantics are defined by the code and by three documents that
track it: [`../README.md`](../README.md) (HTTP/WS surface, DSL, configuration),
[`../FEATURE_MATRIX.md`](../FEATURE_MATRIX.md) (the Convex-parity contract), and
[`../wire-corpus/README.md`](../wire-corpus/README.md) (the executable semantics
corpus every implementation must pass). The 2026-07-21 design spec
([`superpowers/specs/2026-07-21-par-rt-db-design.md`](superpowers/specs/2026-07-21-par-rt-db-design.md))
is a historical record of the original design, not a current reference.

Unless a path says otherwise, bare `.rs` file references in this document are
relative to `server/src/`.

## Table of contents

- [The single-writer committer](#the-single-writer-committer)
- [Per-database background tasks](#per-database-background-tasks)
- [Data pipeline](#data-pipeline)
- [Image transforms](#image-transforms)
- [Transports and rate limiting](#transports-and-rate-limiting)
- [Multi-instance coordination](#multi-instance-coordination)
- [Auth](#auth)
- [File storage](#file-storage)
- [Per-database resource quotas](#per-database-resource-quotas)
- [Realtime presence](#realtime-presence)
- [Wire contract and clients](#wire-contract-and-clients)
- [Admin surface and the op-feed tap](#admin-surface-and-the-op-feed-tap)
- [Backups and restore](#backups-and-restore)
- [Hot config and dynamic CORS](#hot-config-and-dynamic-cors)
- [Static SPA hosting](#static-spa-hosting)
- [Performance characteristics](#performance-characteristics)

## The single-writer committer

The correctness core lives in `committer/` + `subs/`. Each database has one
task that serializes all writes, then — before dequeuing the next message —
re-runs affected subscriptions, diffs against the last pushed value, and pushes
only on change. Subscription registration rides the same queue.

**This serialization is load-bearing**: `execute_txn`/`execute_query` run READ
COMMITTED with no row locking — except `adjustCounter`, which takes
`SELECT … FOR UPDATE` on its counter row so concurrent adjustments serialize on
the row itself. `execute_txn_with_side` is `pub(crate)`, so no other crate can
run a write, and the integration tests reach the no-side-write form through
`txn::test_support`, which exists only under `cfg(test)` or the `test-support`
feature. That does not stop another module inside `rtdb-server`: inside the
crate, never call it outside a committer arm. Never add a second writer.

One write, end to end:

```mermaid
sequenceDiagram
    participant T as Transport (ws.rs / http_api/)
    participant C as Committer task (per-db)
    participant PG as Postgres
    participant S as Subscribers

    T->>C: CommitterRequest::Mutate (via Committers::mutate)
    Note over C: the queue is the serialization —<br/>one message at a time, no locking needed
    C->>PG: execute_txn (READ COMMITTED)
    PG-->>C: write set
    C->>C: publish_taps — op feed, audit log,<br/>webhook outbox, cross-replica NOTIFY
    C->>PG: fan_out: re-run affected subscriptions
    C->>S: push only the queries whose value changed
    C-->>T: TxnOutcome
    Note over C: only now does the next message dequeue
```

Taps and fan-out both happen *before* the next message is dequeued. That
ordering is why a subscriber can never observe a write out of order with
respect to a later one.

### The read-only freeze gates the client-plane write arms

The per-database read-only freeze (`GET|PATCH /admin/db/{db}/readonly`, a
persisted `read_only` column on `rtdb_auth.databases`) is checked **fresh per
write** inside the write transaction — `execute_txn_with_side`'s combined
preamble statement (ENH-048) reads the flag and the idempotency cache in the
same round trip as the `BEGIN`, replaying a cached result (after rollback)
BEFORE the freeze rejects (also after rollback). One gate covers every
client-plane document write: WS, HTTP one-shot, mutate-batch, admin direct
mutate, and forwarded-owner writes all enter through that arm, and the check
is principal-agnostic — machine tokens, OAuth users, and admins are all
rejected while frozen.

The `Mutate` arm is the main gate. The admin purge arm (`handle_purge`) and the
bulk-delete arms (`handle_bulk_delete_start`/`handle_bulk_delete_chunk`) re-read
the same `read_only` flag inside their own guarded transaction, so a freeze that
lands behind their off-turn admission check still rejects them. What stays open
is decided by which arm a request rides, not by who sent it:

- **Exempt by construction — system arms**: scheduled fires
  (`RunScheduled`), workflow advances (`RunWorkflowAdvance`), and TTL reaping
  (`RunReaper`) never enter the Mutate arm. Freezing these would strand
  in-flight workflows and stop TTL expiry, and the schema-surgery use case
  needs the freeze to pause the *app*, not strand the *database*. Idempotent
  replays also sit before the gate: a retry of an already-committed write
  returns its cached result rather than an error. The separate per-database
  quiesce fence (`POST /admin/db/{db}/quiesce`, single-instance only) is the
  cutover barrier and does stop system arms too.
- **Gated at the transport — future-write triggers**: new scheduled jobs
  (`POST /api/schedule`, WS `Schedule`), workflow starts (`POST /api/workflows`,
  WS `StartWorkflow`), and signal delivery (`POST /api/workflows/{id}/signal`,
  WS `SignalWorkflow`) never touch the Mutate arm, so each carries the same
  `db::is_read_only` check directly. They create *future* writes, so a frozen
  database refuses them; in-flight runs that are not waiting keep advancing.
- **Quiesce is separate from the freeze**: every change to
  `scheduled_txns` or `workflows` that a caller asks for (create, cancel,
  pause, resume, external claim, signal, delete) runs in one transaction
  opened by `txn::begin_quiesce_fenced`, inside the `scheduler` / `workflows`
  function every transport shares, admin routes included. The fence takes the
  shared quiesce key before any row lock, the order claims and the committer
  use. Transaction steps that do the same are already inside the write fence.
  External finalize is deliberately unfenced: it records work claimed before
  the quiesce, and refusing it would run the job again.
  The server's own fire of a claimed job or step that the fence refuses is
  not a failure: `fence_refused` (the database is quiesced, or its fence
  epoch is newer than the claim's) returns the row to `pending` with due
  time and attempts unchanged. A failed claim backs off before the next
  poll, since its rows stay due.
- **Admin plane**: schema push/migrate/restore, backups, import/export/clone,
  and the toggle itself stay usable while frozen (the admin document purge is
  the exception, since it deletes documents) — "pause writes during schema
  surgery" is a stated use case, and unfreezing is always the operator's
  repair path.

The flag is read fresh per write (one indexed lookup in the serialized turn —
no cache, no invalidation), which is what makes PATCH-then-write ordering
tight without any coherence machinery. Pinned by `server/tests/read_only_test.rs`
and the `dbReadOnly` semantics-corpus cases (all seven runners).

```mermaid
graph TD
    subgraph transports["Two transports, one vocabulary"]
        WS["/sync WebSocket — ws.rs"]
        HTTP["One-shot HTTP — http_api/"]
    end

    CO["Committer task (per-db, single writer)<br />committer/ + subs/"]

    WS -->|"CommitterRequest::Mutate"| CO
    HTTP -->|"Committers::mutate (same arm)"| CO

    subgraph arms["Ten handle_* arms — every durable-write path"]
        A1["handle_mutate"]
        A2["handle_scheduled"]
        A3["handle_migrate"]
        A4["handle_reaper"]
        A5["handle_push_schema"]
        A6["handle_restore_schema"]
        A7["handle_merge_users"]
        A8["handle_workflow_advance"]
        A9["handle_purge"]
        A10["handle_bulk_delete_chunk"]
    end

    CO --> arms
    PT["publish_taps — the single enforcement point"]
    arms --> PT

    PT --> OP["Op-feed ring (op_feed.rs)<br />→ /admin/stream + dashboard"]
    PT --> AU["Audit log (rtdb.audit_log)"]
    PT --> WH["Webhook outbox (webhook_deliveries)"]
    PT -->|"pg_notify rtdb_ops<br />(RTDB_MULTI_INSTANCE)"| NT["Peer replicas (notify.rs)"]

    CO -->|"fan_out: re-run affected subs,<br />push only on change"| SUBS["Subscribers"]

    subgraph tasks["Per-db background tasks — never write document tables"]
        SC["Scheduler — scheduler.rs"]
        RE["TTL reaper — reaper.rs"]
        WF["Workflows poller — workflows.rs"]
    end

    SC -->|"claim/reset side table,<br />enqueue RunScheduled"| CO
    RE -->|"enqueue RunReaper"| CO
    WF -->|"enqueue RunWorkflowAdvance"| CO

    classDef core fill:#1E1E1E,stroke:#4CAF50,stroke-width:3px,color:#E6E6E6
    classDef arm fill:#1E1E1E,stroke:#2196F3,stroke-width:2px,color:#E6E6E6
    classDef tap fill:#1E1E1E,stroke:#FFC107,stroke-width:2px,color:#E6E6E6
    classDef task fill:#1E1E1E,stroke:#F44336,stroke-width:2px,color:#E6E6E6
    classDef plain fill:#1E1E1E,stroke:#78909c,stroke-width:1px,color:#E6E6E6
    class CO,SUBS core
    class A1,A2,A3,A4,A5,A6,A7,A8,A9,A10 arm
    class PT,OP,AU,WH,NT tap
    class SC,RE,WF task
    class WS,HTTP plain
```

### Skip-invalidation classes

Invalidation skips soundly for three read-set classes (any doubt
over-approximates to re-run, so it never under-approximates):

- **`get(id)` point reads** (`subs::ReadSet::Point`) skip when the txn's
  `WriteSet.docs` doesn't contain their `(table, id)`.
- **`count`/`collect`/`unique`/`aggregate` on a btree index's eq-prefix** (+
  optional range bound) (`subs::ReadSet::Indexed`) skip when every written doc
  is provably outside their window — `WriteSet.doc_values` carries each
  written doc's before/after state so `fan_out` evaluates `Window::contains`
  per written doc (deleted ⇒ re-run; a `count` with no `filter` under a bypass
  context is membership-only; `collect`, `unique`, `aggregate` and a filtered or
  row-gated `count` are content-bearing). `aggregate`'s window is
  the same eq/range `WHERE` clause regardless of `groupBy` shape, so grouping
  doesn't need its own branch here.
- **`take(N)`/`first`/`paginate`** (`subs::ReadSet::Ordered`) pair that window
  with the sort key of the last computed result's final row — the boundary —
  and skip a written doc that is outside the window or ranks beyond the
  boundary in both its before- and after-state (it can neither be in the top N
  nor displace a member, since displacement requires a member's own write). The
  boundary is seeded at registration and refreshed on every re-run; an unfull
  result (fewer than N docs, or a page with no next cursor) leaves it unset ⇒
  plain membership. A bounded `paginate` page also re-runs when a document that
  was inside the window is written, at any rank, because `nextCursor` depends on
  rows beyond the boundary. Ranking needs `created_at`, which `doc_values` carries (a
  `Delete` captures none ⇒ deletes always re-run).

`distinct`/`search`/`vector`/`hybrid` stay table-level by design — their
results depend on member values beyond the eq/range window or on a ranking
function (over-approximate freely, never under-approximate). An `aggregate`
with no eq/range bound (window = whole table, no skip benefit) or an
unresolvable index also falls back to `Table`, same as `count`/`collect`.

Each subscription keeps the table definition its read set was derived from; a
pass that sees a different one rebuilds the set and re-runs. On a non-owner
replica write sets arrive outside the committer turn, so a subscribe reads
invalidation counters before its query and after registering, and re-runs once if
they moved.

### Safety nets

A wrong skip is otherwise silent (no error — the client just never hears), so
two nets guard the logic:

- `cmp_binds` is structured so its outer match is exhaustive over `EqBind`,
  making a new variant a compile error instead of a `_ => None` that
  under-approximates (do not collapse it back into `match (a, b)`).
- `RTDB_SUBS_VERIFY_SKIP_EVERY` (boot, **ships ON at a 1000 sampling interval
  by default**; 0 = off) shadow-verifies 1 skip in every N by re-running the
  query anyway and diffing against the last pushed result — a divergence logs
  at ERROR, increments `rtdb_subs_missed_pushes_total`, and pushes the
  corrected result.

`fan_out` also records skip/re-run counts per read-set class
(`rtdb_subs_skips_total{class=point|indexed|ordered}`, `rtdb_subs_reruns_total`),
surfaced on the dashboard metrics page. Any non-zero `subsMissedPushesTotal` is
a correctness defect, not a tuning signal.

### Schema migrate rides the same queue

Schema migrate is its own committer request arm (`CommitterRequest::RunMigrate`,
handled by `handle_migrate`), one of the ten that publish taps:
`POST /admin/db/{db}/migrate` enqueues an ordered `Directive` list and the
committer executes the DDL + DML in its serialized turn, then `fan_out`s and
publishes at the same tap sites — so the op-feed/audit/webhook "every durable
write publishes here" guarantee extends to migrate (see `migrate/` and the
2026-07-31 spec).

### Schema operations and quiesce

Push, migrate and schema restore read the quiesce generation at admission and
recheck it in their DDL transaction (`txn::lock_quiesce_fenced`), taking the
quiesce key shared, so writers that only share the key keep running beside a
long DDL pass. Writers that take the key exclusively (scheduler and workflow
claims, upload finalization) wait for that pass, and the bounded ones answer
`409 CONFLICT` after 10 s. A dry-run migrate takes no key, which a quiesce holds until
release. A push takes `EXTENSION_LOCK_KEY` before the quiesce key only when
`pg_extension` lacks `vector` or `pg_trgm`: it installs what is missing and holds
the key to commit. A push that finds both installed takes no `EXTENSION_LOCK_KEY`,
so one that waits for a table lock does not stall database create or the push of
another database. Database create takes `EXTENSION_LOCK_KEY` then `BOOTSTRAP_LOCK_KEY`,
and drop takes `BOOTSTRAP_LOCK_KEY` then the quiesce key, so the reverse order
would let the three deadlock. A gated DDL transaction whose `lock_timeout` (30 s)
expires waiting for a table or advisory lock answers `409 CONFLICT` (`database is
busy; retry`) with nothing applied.

Snapshot import (`snapshot::import_lines`, so clone-db too) reads the
generation at admission, streams the body without the key, and takes it just
before the sequence repositioning and commit (`setval` survives a rollback).
It holds row and table locks by then while a committer write takes the key
first, so it only tries the lock, for up to 2 s, and answers `409 CONFLICT`
instead of queueing into a deadlock.
It stages the `doc` lines in an `ON COMMIT DROP` temporary table on its own
transaction (`snapshot::stage_documents`). Only after the last line does it check
that the stored schema is unchanged and the target still empty, take the
schema-gate permit, run the DDL (`ddl::ImportPush::apply`) and replay the rows in
order. No table is locked while a client streams, so a stalled body holds one
connection and no table lock; `JsonlLineReader` limits the wait for each chunk to
the upload idle limit (60 s), answering `400 BAD_REQUEST`. Staging stops at four
times the storage cap, and the exact cap is checked during replay. The extensions
commit before the body, so `EXTENSION_LOCK_KEY` is not held while a client
streams. clone-db feeds the reader from an export it has already read into
memory.

### The two `evalExpr` arms and their boundaries

`evalExpr` is the one directive that evaluates an expression, and it has two
arms with different controls. The typed arm (ENH-020) compiles a closed
`ValueExpr`/`FilterExpr` to SQL with every literal bound and every field
schema-validated, so it has no injection surface and is open to delegated
admins. The legacy arm interpolates the caller's raw-SQL `expr`/`where` into an
`UPDATE`. Its text is never parsed, because a denylist over SQL text cannot be
made sound, so it is bounded by two checks instead:

1. **Principal.** `admin_migrate` admits a legacy `evalExpr` only to the root
   `admin_key`, never to a delegated admin (SEC-107).
2. **Database role (IMP-001).** The arm runs the caller's SQL only when the
   transaction's own role is confined to the database: `current_user` is not a
   superuser and holds none of `pg_read_server_files`,
   `pg_write_server_files`, `pg_execute_server_program`, directly or by
   membership. Otherwise it fails closed with `400 BAD_REQUEST` before any
   caller SQL runs, dry runs included.

The second check exists because the first is not the whole boundary: the root
`admin_key` is an application credential, while the role is whatever
`RTDB_DATABASE_URL` names — the bootstrap superuser in the shipped Compose.
`expr` and `where` are arbitrary expressions, so raw SQL as that role reaches
past the application: `pg_read_file` puts a server file into a document, and
`lo_import` in one of the arm's two statements with `lo_export` in the other
writes one out. Each statement is prepared, so a fragment cannot append a
second statement; the reach is in what one expression can call. Membership
counts because a role's privileges are inherited: a plain member of the
superuser role is not a superuser and can still read the server's data
directory. The string form is restricted rather than removed because every
client SDK ships it as public API and the wire corpus pins its shape. The
Compose default is unchanged on purpose; moving to a non-superuser role is a
migration, documented in `deploy/README.md` (Database role privilege).

## Per-database background tasks

`Committers::channel_for` spawns the per-db task set: committer, scheduler,
TTL reaper, mutation-log cleanup, and the storage-quota cache warmer. ARC-001:
the pollers spawn **only when the replica owns writes** — a shadow replica
spawns none, so a failover re-spawns them on the new owner and a demoted
replica's pollers stop with its committer. Workflow polling runs inside the
scheduler task (one timer, two side tables), not a separate poller. All the
non-committer tasks follow the same rule: **they never write document
tables** — they only claim/enqueue work
back through the committer, preserving the single-writer invariant.

### Scheduler and durable workflows (`scheduler.rs`, `workflows.rs`)

The scheduler is a second per-db task, not a second writer: a timer
(`run_scheduler`) drains the `scheduled_txns` side table of
`(due_at, txn)` rows. It writes ONLY that side table (claim/reset) and enqueues
each due job as a `CommitterRequest::RunScheduled`; the committer's `RunScheduled`
arm (`handle_scheduled`) executes it via the normal `execute_txn` +
`subs.fan_out` path and finalizes the row. SEC-001: the job fires as its
enqueuer's resolved principal — a user-enqueued job keeps that user's row
rights (`ownerField` scoping via the stored `EnqueuerIdentity`, re-checked
against the db allowlist at fire time but deliberately not against session
liveness, so a recurring job survives logout). A machine-token enqueue
records the token on the job row and is re-checked live at fire time
(IMP-050): a revoked, deleted, expired or since owner-scoped token, or one
whose allowlist or insert rules no longer cover the job's txn, marks the job
errored and stops recurrence. A check that cannot run (a database error)
leaves the job `pending` with a `last_error` and retries it. A still-live token
fires with no user identity but with its id, allowlist and insert rules, so a
job it schedules is checked the same way. A system enqueue fires as the bypass
principal. Delivery is at-least-once; one-shot
catches up if past due, cron skips missed windows.

**Durable declarative workflows (FM-29, `workflows.rs`)**: the same timer task
also polls the per-db `workflows` side table and enqueues each due run as a
`CommitterRequest::RunWorkflowAdvance`; the committer's arm
(`handle_workflow_advance`) executes the current step's txn via the normal
`execute_txn` + `subs.fan_out` path — like scheduled jobs, steps fire as the
enqueuer's resolved principal (SEC-001): a job enqueued by an authenticated
user keeps that user's row rights at fire time (re-authorized against the
per-db allowlist, never against session liveness), a machine-token start
is re-checked live before every step the same way as a scheduled job (a
refusal fails the run), while a system start fires as the bypass principal.
A run or job stored before the token id was recorded on it has a NULL token
and keeps running unchecked. Cancel those by hand if their token must no
longer write. The arm records the step
outcome, and applies
`StepRetry` backoff and `sleepBeforeMs` before re-arming. Still at-least-once
per step; a crash mid-advance leaves the row `running`, and scheduler startup
`reset_running` re-arms it.

**External job claims (fencing tokens, 2026-09-09)**: `external` rows on the
same `scheduled_txns` side table are the app-worker boundary — the internal
scheduler never touches them (`claim_due`/`next_due` exclude `external`, and
`reset_running` resets internal rows only, so a live external lease survives a
restart). Workers claim over HTTP (`claim_external` — the claim UPDATE bumps
the per-job monotonic `claim_generation` fencing token under the same
`FOR UPDATE SKIP LOCKED` row lock) and finalize with `complete`/`retry`/`fail`
(`finalize_external` — every transition is a conditional UPDATE on
`external AND status='running' AND claim_generation = $lease`; stale → `409
CONFLICT`, 404/409 disambiguated after the guard returns zero rows). HTTP-only
by design: no committer arm changes, no tap-site change (external jobs never
execute document writes server-side), and the single-writer invariant is
untouched — the claim/finalize writes are ordinary direct side-table writes
like `cancel`/`set_paused`.

A step is either a txn or an `awaitSignal {name, timeoutMs?}` wait (exactly
one per step). An `awaitSignal` step parks the run in a non-terminal
`waiting` state; inside the same advance arm, `waited_since` is the
discriminator — NULL means first arrival (park: set `wait_name`,
`waited_since`, and the `sleep_until` timeout gate), set-and-expired means
timeout (a failed attempt through the step's `retry`, re-parked with a fresh
full `timeoutMs`), and a present `signal_payload` means the signal won
(consumed atomically with the step boundary; the payload is recorded on the
step outcome, latest-wins). `claim_due`/`next_due` admit `waiting` rows.
Signal delivery (`deliver_signal`, from the HTTP/WS/admin handlers) is a
single conditional side-table UPDATE flipping the `waiting` row to `pending`
with the payload — the same side-table-only precedent as `cancel`. There is
**no new committer arm and no new tap site**: `awaitSignal` steps write no
documents, so the op-feed/audit/webhook tap enumeration is unchanged.

**Cold-db liveness**: every workflows surface ensures the side table inline
(admin handlers + the client list/cancel arms — the table is otherwise ensured
only at scheduler startup), and all three standalone start surfaces (WS
`startWorkflow` frame, `POST /api/workflows`, admin create) call
`Committers::ensure_spawned` + `workflows::ensure_table` BEFORE insert, so a
workflow started on a cold db (no per-db tasks yet) both starts and advances.

**Wake sweep** (`committer/wake.rs`, RT-670, `RTDB_WAKE_SWEEP_INTERVAL_SECS`,
default 60, 0 = off): the pollers exist only beside a spawned committer, so after
a restart or an owner's death nothing runs a quiet database's due work. The
server binary (never `AppState::new`, because test processes share a Postgres)
sweeps at boot and then at the interval, beside serving. For each unquiesced
database with no tasks here it reads the catalog and probes, creating nothing,
for internal jobs `pending`/`running`, workflows
`pending`/`waiting`/`running`, or an expired TTL row, and spawns a match
through `channel_for`. Under multi-instance a database whose lease is held is
left alone; a free lease is taken with `upgrade`, which retires a cached shadow,
and `pg_try_advisory_lock` settles races between replicas. A running database is
skipped without refreshing its idle clock, so idle reclaim still retires it.
Spawns are paced in batches because the scheduler's startup DDL and
`reset_running` run after `channel_for` returns. A probe or spawn failure is
logged and the pass continues. Each probe runs in one transaction with a 4 s
`statement_timeout`, so a given-up probe frees its pool connection. Idle reclaim counts an expired TTL row as due work, so a
database woken only for expired rows stays spawned until the reaper has deleted
them, whatever `RTDB_DB_IDLE_RECLAIM_SECS` is. An expired row the reaper cannot
delete (a `restrict` child blocks it) keeps its database spawned until the child
is gone, and the reaper selects the row again within eight sweeps of a failed
attempt.

**Task lifecycle**: the poller tasks (scheduler, mutation-log cleanup, TTL
reaper, quota warmer) self-terminate when they detect their database has been
deleted (a `db::database_exists` check on a poll error, after `DROP SCHEMA`
removes their tables), so `delete-db` (`POST /admin/delete-db`, typed
`{name, confirm}` guard) retires the per-db tasks cleanly instead of leaving
perpetual error-log spam — and dropping their channel senders lets the
reactive committer task exit too.

**Idle-database reclamation** (`RTDB_DB_IDLE_RECLAIM_SECS`, default 0 = off,
ARC-102 step 4): when non-zero, a server-wide background sweep retires a
database's five per-db tasks once it has had no client activity for that long
AND has no live subscriptions AND no pending or running scheduled jobs or
workflows (`scheduler::next_due` and `workflows::next_due` are both `None`, and
no internal job or run is `running`) AND no expired row of a `ttl` table (the
wake sweep's `has_expired_rows` probe, under the same statement timeout) —
reusing the
same evict-channel + `Shutdown` cascade as `delete-db`, so the single-writer
invariant and the pollers' `committer_tx.closed()` exit all hold. Steps 1–3
already gate each poller's per-tick work (scheduler skips `claim_due` when
nothing is due; reaper skips when no table declares a ttl; mutation-log cleanup
backs off after a zero-row sweep), so reclamation is opt-in task-slot release,
not a correctness fix; the next request respawns the tasks via `channel_for`.
A db with a live subscription, a pending or running cron/one-shot, a pending
or running workflow, or an expired TTL row is never reclaimed. If the committer queue is full,
`Shutdown` cannot be delivered and the entry stays live until a later sweep. A
scheduler that finds its database deleted sends `Shutdown` to its committer.

A transient fault returns a claimed job or workflow step to `pending` and retries
it after 5 s; a failed bookkeeping write is retried until it succeeds, the
database is gone or the lease is lost. Delivery stays at-least-once. The
exception is an expiry of the 75 s write bound, which spends a workflow attempt
and, for a job, is retried once (`scheduled_txns.timeouts`) before it counts as a
failed fire.

Each mutate, scheduled and workflow write sets
`idle_in_transaction_session_timeout` to 30 s and is bounded at 75 s, after which
its connection is closed (migrate, purge, bulk and reaper transactions are not
covered). After an unknown commit outcome the committer waits for the old
backend, re-runs every subscription on the database and notifies peers; the
in-memory op feed misses the event.

Search, vector, hybrid, count, distinct, aggregate, collect and paginate reads
close their pool connection when the request is abandoned (`query::ReadConn`),
and the server's pool sets `client_connection_check_interval = 1s`, so Postgres
stops the statement. A closed backend lives until that check, outside the pool's
count, so at most 8 abandoned reads close at a time (one semaphore for the
process, `READ_CLOSE_PERMITS` in `query/mod.rs`). An abandoned read beyond those
8 keeps its pool slot until its statement ends, and its connection then returns
to the pool; when a close permit frees first, it is closed like the first 8.
The server therefore holds at most `RTDB_POOL_MAX_CONNECTIONS + 8` pool
connections ([README, Connection budget](../README.md#connection-budget)).

A 60 s loop in the server also removes abandoned anonymous users
(`auth/guest_sweep.rs`, at most 1000 rows per table and pass): guest sessions
expired for 30 days, then guests older than the anonymous session TTL plus 30
days with no session. With share grants enabled, a second task deletes expired
grants every minute.

### TTL reaper (`reaper.rs`)

A third per-db task, not a third writer: a periodic reaper (`run_reaper`)
enqueues a fire-and-forget `CommitterRequest::RunReaper` every
`RTDB_TTL_SWEEP_INTERVAL_SECS` (boot, default 60). It writes NOTHING — it only
does a `database_exists` keepalive + `send(RunReaper)`. The committer's
`RunReaper` arm (`handle_reaper`) batch-deletes rows whose declared `ttl.field`
value is past (`DELETE … WHERE f_<field> < now() LIMIT RTDB_TTL_BATCH`, default
5000) inside its serialized turn, then publishes through the same tap sites as
`handle_mutate`/`handle_scheduled`/`handle_migrate` with `source = "ttl"`,
`owner = None` (system-initiated — bypasses per-row `ownerField` like scheduled
jobs). Same self-termination lifecycle (db-deletion `database_exists` check +
channel-close). Never write document tables from the reaper task — the delete
runs only in `handle_reaper` inside the committer turn.

A table that some `onDelete` field references takes a different path: each
expired row runs `delete_row_cascade` in its own transaction, with its own
10,000-row budget. The arm commits on success **and on over-budget**, and rolls
back on any other error (RT-624). The asymmetry is deliberate. An over-budget
cascade that rolled back would fail the same way on every sweep, so it keeps its
progress and converges (except a single chain deeper than the budget, which
deletes nothing and never expires); a `restrict` child does not go away by itself, so
keeping progress would delete the siblings of a row that never expires.
Readers of an over-budget row therefore see it still present, with part of its
subtree already deleted or nulled, until later sweeps finish; those partial
writes reach subscriptions and the change feed like any other committed expiry.
A restricted row and its subtree stay unchanged. See
[TTL expiry and `onDelete` cascades](../README.md#ttl-expiry-and-ondelete-cascades)
for the two cases combined. A full batch leaves a per-table cursor, so the next
sweep selects after it and rows held by a `restrict` child cannot starve the
rest of the table. The cursor also counts the full batches its position has
been carried through: at eight the next sweep selects from the oldest again and
the count starts over, so a row an earlier sweep failed to delete is selected
again within eight sweeps even where enough expired rows keep arriving that
the cursor never wraps. The cursor lives in committer task state and resets
when the committer restarts.

## Data pipeline

`schema/` → `ddl.rs` → `txn/`/`query/`. A pushed schema compiles to
Postgres DDL — one typed column per indexed field, documents stored as `doc`
jsonb with system fields merged in at read time, schema changes additive-only.

```mermaid
graph LR
    subgraph perdb["Per-database schema (created by db::create_database)"]
        direction TB
        DOC["Document tables — one typed column per indexed field<br />+ doc jsonb (system fields merged at read time)"]
        META["meta — live derived schema (key/value jsonb)"]
        SCHED["scheduled_txns — (due_at, txn) rows the scheduler claims"]
        WFS["workflows — durable runs (snapshotted spec + step outcomes)"]
        STOR["storage — blob rows (sha256/size/content_type,<br />inline bytes for legacy blobs)"]
        CHUNK["storage_chunks — 1 MiB bytea chunks (streamed uploads, ENH-021)"]
        MUT["mutation_cache_v2 — transient idempotency replay cache"]
        HIST["schema_history — captured schema versions (push/migrate/restore)"]
        CHG["changes — durable change-feed rows (per written (table,id))"]
        CHGH["change_head — per-db seq counter (transactional with the append)"]
    end

    subgraph global["Server-wide schemas"]
        direction TB
        AUTH["rtdb_auth.* — databases, users, sessions, admin_sessions,<br />allowlist, machine_tokens, admins, oauth_states,<br />enrollment_grants, bootstrap_meta"]
        RATE["rtdb_auth.rate_counters — fleet-wide rate budgets<br />(one ceiling per route/token/db/ip)"]
        FWD["rtdb_auth.forward_queue — spooled forward requests + replies<br />(the NOTIFY carries only a row id)"]
        SIDX["rtdb.storage_index — storage id → owning db"]
        CFG["rtdb_config — single-row hot config"]
        AUD["rtdb.audit_log — per-DocOp rows<br />(txn-atomic on mutate/scheduled/workflow,<br />best-effort on ttl/migrate/merge)"]
        WHK["rtdb.webhooks + webhook_deliveries — registrations + outbox"]
    end

    STOR -.->|"public GET /storage/{id} resolves the owning db"| SIDX

    classDef doc fill:#1E1E1E,stroke:#4CAF50,stroke-width:3px,color:#E6E6E6
    classDef side fill:#1E1E1E,stroke:#2196F3,stroke-width:2px,color:#E6E6E6
    classDef glob fill:#1E1E1E,stroke:#FFC107,stroke-width:2px,color:#E6E6E6
    class DOC doc
    class SCHED,WFS,STOR,CHUNK,MUT,HIST,META side
    class AUTH,RATE,FWD,SIDX,CFG,AUD,WHK glob
```

- **Indexes**: a btree index may declare `unique` + a partial `where` predicate
  (compiles to `CREATE [UNIQUE] INDEX … [WHERE …]`); a uniqueness violation
  surfaces as the `CONFLICT` (409) error code.
- **Defaults** (FM-32): a table may declare `defaults`, a map of field name →
  literal JSON value (additive wire key, omitted when empty): push-validated
  (key is a declared field, value non-null and type-correct via the same
  `validate_value` the write path uses) and stamped onto a new document that
  omits the key — insert/replace/upsert-insert only, never
  `patch`/upsert-update/patchByQuery/snapshot replay — with the ttl
  `defaultDurationMs` stamp and the principal stamps (`ownerField`, authorize
  `$user`) winning over a defaults entry on the same field; migrate
  `renameField` re-keys the map and `dropField`/`changeType` drop entries.
- **Server-stamped `updatedAtField`** (FM-36): a table may name a declared
  `number`/`int64` field (additive wire key, omitted when unset;
  push-validated — declared, numeric, and distinct from `ttl.field`) that the
  server stamps with the current epoch-ms on every version-bumping write:
  insert, patch, replace, upsert (both branches), patchByQuery, and cascade
  `setNull`, overwriting any client-supplied value (the `ownerField` authority
  model). The stamp's value form follows the field's wire convention — a JSON
  number on `number`, a decimal string on `int64` — and it wins over a
  `defaults` entry on the same field (same authority family as the ttl
  default). It sits in the doc body and, when the field is indexed, the typed
  column — so it is orderable with a declared index. Deliberately NOT stamped:
  snapshot replay (`insert_snapshot_row` preserves the stored value verbatim)
  and the anon→real merge restamp (an administrative ownership rewrite, not a
  content write).
- **Server-assigned `autoIncrementField`** (FM-37): a table may name a declared
  `int64` field (additive wire key, omitted when unset; push-validated —
  declared, exactly `int64`, and distinct from `ttl.field` and
  `updatedAtField`) that the server stamps from a per-table standalone
  Postgres sequence (`seq_<table>`, created by `ddl::apply_sequence` when the
  declaration is new) on the two insert paths — `Insert` and upsert's insert
  branch — overwriting any client-supplied value. `nextval` is
  non-transactional, so rolled-back txns leave gaps (sequences are monotonic,
  not gap-free). Immutable after insert: `apply_patch` (the one seam behind
  patch, upsert-update, and patchByQuery) and `do_replace` reject a changed
  value with `BAD_REQUEST`; an omitted replace field is filled from the stored
  row, and round-tripping the stored value is allowed. A replace of a doc that
  predates the declaration may set the value once (first-set). Snapshot import
  replays values verbatim then repositions each sequence past the imported max
  (`ddl::reposition_sequence`, forward-only — it also runs when a declaration
  is added to a populated table); the destructive reconcile drops sequences
  for dropped tables / removed declarations, and migrate's `renameTable` /
  `dropTable` rename / drop the sequence physically while `renameField` /
  `dropField` follow / clear the declaration.
- **Physical index names**: `i_<table>_<index>` (and `tg_` for a trigram twin)
  are derived from the current table name, so `renameTable` renames them with the
  table. `ddl::sync_index_names` also runs at the start of every migrate, restore and
  schema-changing push: it repairs names left by releases that renamed only the table. It drops an
  undeclared `i_`/`tg_` index only when that index holds a name the current or
  target schema needs, or is unique over `f_` columns; any other is left in
  place and logged once per process. Nothing is dropped from a table while one
  of its declared indexes is unaccounted for. A restore that rebuilds a typed column is the exception:
  Postgres drops every index on that column, hand-made ones included.
- **Unindexed columns**: the same repair drops `NOT NULL` from an `f_` column no
  index uses, and a restore runs it too. A restore that drops a column rebuilds
  the surviving partial indexes whose predicate reads it.
- **Stale `NOT NULL` repair**: releases before this one kept `NOT NULL` on a
  typed column when `changeType` made its field optional. A schema push (an
  unchanged re-push included) and every migrate drop it, reading nullability
  from the catalog (`ddl::drop_stale_not_null`). It is never added.
- **Restore does not convert documents back**: it refuses (`400`, whole restore
  rolled back) when a stored value of a retyped field does not fit the restored
  type, and `ddl::plan_column_rebuild` re-creates any typed column whose catalog
  type differs from the target's, together with the table's indexes.
- **Typed-column binds carry their type in the SQL text** (`$n::float8`,
  `::bigint`, `::boolean`; text stays bare). sqlx caches prepared statements by
  SQL text together with their parameter types, so without the cast a pooled
  connection that ran a statement before a `changeType` sends the new encoding to
  the old parameter and the request fails.
- **Cascade delete + soft delete** (FM-33): an `id` field may declare
  `onDelete: cascade|restrict|setNull` (legal top-level or one `optional`
  deep) and a table may declare `softDelete` — both enforced **in the app layer
  inside `execute_txn`** (`delete_row_cascade`), deliberately NOT SQL FKs, so
  every cascaded/stamped/nulled row records its own `DocOp`/`WriteSet` entry
  (subscriptions/op-feed/audit/webhooks fire per row): the walk is
  children-first in BTreeMap order with a visited-set cycle guard, `restrict`
  conflicts naming the referencing `table.field`, `setNull` patches the child
  field to null (key removed from the doc body, version bumps), and one shared
  per-initiating-step budget (`MAX_CASCADE_ROWS`, 10_000) turns an over-budget
  cascade into a rolled-back `CONFLICT`. `Delete` on a `softDelete` table
  stamps a physical `deleted_at` column instead of removing the row (a stamped
  row never triggers further cascade — recursion stops there); every read
  terminal (incl. `get`/`search`/`vector`) composes `deleted_at IS NULL`,
  unique indexes widen their partial predicate to live rows only (and rebuild
  when the flag is added), the TTL reaper always hard-deletes (through the same
  cascade walk, `force_hard`; an expiry that hits a `restrict` child rolls
  its whole cascade back, and only an over-budget one keeps its partial work
  so that it converges over several sweeps), and an `Undelete` step (wire `undelete`,
  softDelete tables only) clears the stamp — idempotent-`Ok` on an already-live
  row, patch-shaped `DocOp`.

A `Transaction` is an ordered list of `Step`s:

- **Per-id steps**: `Insert`/`Patch`/`Replace`/`Delete`/`Undelete`/
  `ExpectVersion`/`ExpectAbsent`/`Upsert`.
- **Predicate-driven bulk steps**: `PatchByQuery{table,filter,patch,limit?}`
  and `DeleteByQuery{table,filter,limit?}` find rows matching a `FilterExpr`
  (the same predicate the read `.filter()` accepts) and act on them in one
  serialized committer turn. Row-visibility matches the read path exactly
  (`compile_scan_where` composes the client filter with the
  `ownerField`/`collaboratorsField`/`authorize` predicates), so an interactive
  caller touches only rows it could read; each affected row records a
  `DocOp`/`WriteSet` entry so subscriptions, op-feed, audit, and webhooks fire
  per row.
- **Scheduling steps**: `Schedule{when,txn}` inserts the `scheduled_txns` row
  on the open sqlx tx (atomic with the txn's writes) after a recursive
  table-allowlist check (`authorize_txn_tables`, also run at all three
  standalone enqueue surfaces), and `CancelSchedule{id}` removes a pending job
  in-txn; fire-time semantics unchanged.
- **Workflow steps** (FM-29): `StartWorkflow{spec}` inserts the per-db
  `workflows` side-table row on the open sqlx tx (atomic with the txn's writes)
  after the same recursive table-allowlist check over every step's txn
  (`authorize_spec_tables`, also run at all three standalone start surfaces: WS
  frame, `POST /api/workflows`, admin create — steps fire later as the system
  principal, so submit time is the only scoped check), and `CancelWorkflow{id}`
  flips a non-terminal run to `cancelled` in-txn.

Limits: `MAX_STEPS` (1024) bounds step count; `MAX_BY_QUERY_ROWS` (1000)
bounds rows per by-query step; `MAX_TAKE` (4096) bounds result/group counts
(scale via `paginate`, not larger collects). The `aggregate` terminal supports
`sum`/`avg`/`min`/`max`/`count` (the last counts rows, consumes no aggregate
field; grouped `count` is the count-per-group the dashboards need).

The read and write paths share index-value typing; keep them aligned.

**Lookup expansion sits between terminal execution and projection** in
`execute_query` (`query/lookup.rs`): a query's `lookups` specs resolve each
result doc's id/id-array field into the referenced documents via one batched
`WHERE id = ANY($n)` fetch per lookup, appending the same per-row predicates
the parent scan composes (`ownerField`/`collaboratorsField`, the `authorize`
predicate, soft-delete and host-policy visibility) — an unauthorized child
row is never fetched, not errored (a re-run error would freeze the
subscription). Validation lives in the compile cascade, so HTTP one-shots,
the WS initial push, `/explain`, and subscription re-runs reject the same
shapes. The `subs/` dispatch gate unions the lookup tables into the
write-set check (a lookup-table write forces a re-run; the parent-table
window skip classes stay parent-only), and joined keys are part of the
canonical the projected-subscription diff compares (which strips `_version`
recursively, joined docs included).

## Image transforms

Read-time, HTTP-only (`image_transform.rs`): pure-Rust decode → resize →
re-encode over the `image` crate, served from a byte-weighted `TransformCache`
(`moka`) with a decode `Semaphore` and pixel cap. Wired into `serve_bytes` on
both `GET /storage/{id}` and `GET /api/storage/{db}/{id}`; no committer,
protocol, or WS involvement. See also [File storage](#file-storage) for the
query parameters and gating env vars.

## Transports and rate limiting

`protocol.rs`, `ws.rs`, `http_api/`. `ws.rs` is the reactive WebSocket
handler, `http_api/` is one-shot query/mutate. **Both route mutations
through `Committers::mutate`** so subscriptions fire regardless of which
transport wrote.

HTTP requests are optionally rate-limited per machine-token and per-db
(`RTDB_RATE_LIMIT_PER_TOKEN_RPM` / `RTDB_RATE_LIMIT_PER_DB_RPM`, 0 =
off/default; both ceilings are hot config on `HotConfig` — resize them live
via `PATCH /admin/config` with no restart, while the per-IP abuse guards
below stay boot-pinned; over-limit → 429 `RATE_LIMITED` + `Retry-After`; a fixed-window
`RateLimiter` on `AppState`, checked after `authorize` — in-memory when
single-instance, Postgres-backed under `RTDB_MULTI_INSTANCE`; the per-IP keys
on the unauthenticated routes (public storage serve, admin login, anonymous
mint) are namespaced by route as well as address, so a burst against one
endpoint cannot exhaust another endpoint's budget; the same
unauthenticated routes that key a limiter on forwarded headers also charge a
second bucket on the bare TCP peer address at ten times the route's per-IP
limit whenever `RTDB_TRUSTED_PROXY=true` (RT-090 family), so a caller that
rotates the forwarding headers hits that aggregate ceiling instead of minting
fresh per-IP buckets; batch routes charge the limiter one unit per entry, and
a batch larger than a window's remaining budget is denied whole with 429; the
limiter also covers inbound WS `Mutate`/`Subscribe` frames (after the per-op
`authorize` re-run): a denial replies with a `RATE_LIMITED` `MutateErr`/
`SubscribeErr` carrying `retryAfter` and the connection stays open (schedule and
workflow operations are RPM-limited on both transports through that same
limiter, and their guard chains live once in `scheduler.rs`/`workflows.rs`
(`manage`, `cancel_guarded`, `signal_guarded`, `list_guarded`) for the HTTP
handlers and WS arms to share; presence stays exempt); the
per-connection WS frame cap (200 msgs/10s, closes the socket) is a separate
coarse flood valve).

**Outbound slow-client policy (`ws.rs`)**: every connection's outbound queue
is a bounded channel shared by subscription fan-out, presence flushes, change
feeds, and replies. `Outbound::send` enforces both caps **at enqueue time** —
1024 frames (`MAX_OUT_QUEUE`, the channel capacity) and 16 MB of queued
payload (`MAX_OUT_BYTES`, byte-accounted from the serialized size of each
frame) — and marks a connection that trips either for teardown; the writer
loop breaks on the flag before its next send, and the standard exit path
(`remove_conn` for subs/presence, feed shutdown) runs. The enqueue-time
placement is the point: a post-send backlog check can never fire while the
fan-out keeps appending multi-MB snapshots behind a blocked writer, which is
the unbounded-buffering OOM the round-1 adversarial campaign demonstrated
(RT-001). A single send that stalls TCP for 30 s (`SEND_TIMEOUT`) drops the
connection the same way. The queue holds wire text, not typed messages: a
queued `serde_json::Value` cost several times its serialized size, so a
ceiling accounted from serialized bytes bounded less memory than it claimed.
Each subscription also owns an `OutboundSlot` — while its push is still
queued, a newer result replaces it in place, so a lagging reader is owed one
frame per subscription, not one per change (RT-022; every `queryUpdate` is
the whole result, so only the latest matters). The writer loop serializes
nothing; each frame is serialized once, at enqueue.

The byte ceiling is checked per enqueue, so it cannot tell a reader that has
fallen behind from one that is keeping up but holds more live results than fit:
one write that fans out to all of them queues their sum at once. The
connection therefore also tracks its **live-result total** — the serialized
size of each subscription's latest result, a `LiveShare` stored on the
`SubEntry` and refreshed on every push. The `Subscribe` committer arm
reserves the initial result's size (`SubscriptionManager::reserve_live`)
before it sends anything or registers, and a reservation that would take the
total past `MAX_OUT_BYTES` is refused with `subscribeErr` `PAYLOAD_TOO_LARGE`
while the connection and its existing subscriptions are untouched. A share
returns its bytes when its `SubEntry` is dropped, so unsubscribe, revocation,
liveness eviction and teardown need no separate release; a resubscribe under
the same query id is checked against the total minus the share it replaces.
Growth after subscribe is not re-checked, so the enqueue-time ceiling above
stays the backstop for a genuine slow reader.

The connection total bounds one reader only: with nothing summing the
totals, the memory held for all readers was set by the connection count (100
connections that each subscribed once to an 8.4 MB result and never read held
about 1.7 GB). Every `LiveShare` is therefore also counted against a
process-wide **server live-result budget** (`MAX_SERVER_LIVE_BYTES`, 128 MiB, a
constant): `Outbound::try_live_share` checks the connection's ceiling, then the
server's, and a share refused by the second leaves the first as it was. The
refusal is answered with `subscribeErr` `OVERLOADED`, since a full server is a
state to retry rather than a query to narrow, and a share returns its bytes to
both totals when dropped. The budget is per process, so per replica under
`RTDB_MULTI_INSTANCE`.

The outbound caps bound what a connection may *queue*, not the memory a
fan-out pass uses, and the latter is the dominant term for a popular query.
A pass re-runs every affected subscription (`FAN_OUT_CONCURRENCY` at a time)
and used to hold every `QueryResult` until the whole pass applied — a
working set of (affected subscriptions × result size), several times the
serialized size, however fast subscribers read. Each re-run is now reduced
as soon as it finishes (`subs::Rerun`: the canonical result, the refreshed
boundary, and the push text when one is owed), so a `QueryResult` lives only
for its own re-run and at most `FAN_OUT_CONCURRENCY` exist at once; what
the pass accumulates is two strings per subscription.

Measured on the RT-022 shape (150 subscribers to one 500-row query, 50
writers, a 256 MB server, release build), peak anonymous memory of the
server:

| Build                                  | 60 s load | 100 s load |
| -------------------------------------- | --------- | ---------- |
| outbound queue coalescing alone        | 254 MB    | 254 MB     |
| + per-re-run reduction                 | 94 MB     | 118 MB     |
| + per-re-run reduction, 2 malloc arenas | 82 MB    | —          |

Before the reduction the server climbed to the container limit within about
75 s and stayed pinned there. The queue change alone made no measurable
difference: on loopback a subscriber's lag sits in kernel socket buffers and
never reaches the server's queue. The remaining headroom is allocator
retention — capping glibc's per-thread arenas (`MALLOC_ARENA_MAX=2`) saves
another ~12 MB here — which trades memory for malloc contention and is left
to the operator.

**Credential-liveness sweep (`ws_liveness.rs`, RT-008)**: a WS connection
authenticates once at the handshake and re-checks authorization per op
(`authorize_op`) and once per ping cycle — but between those checks a
credential revoked after the handshake keeps receiving fan-out, because the
presence `Session` deliberately carries no credential (the wire `AuthedUser`
strips it) so neither fan-out path can re-validate. The WS handler therefore
registers every authed connection with a process-wide liveness registry, and
a task of its own sweeps it every 5 s: a connection whose
`authorize_op` now fails has its outbound close flag set and is evicted
(`remove_conn`), which tears down its subscriptions and presence sessions for
every watcher. The bound on receive-after-revoke is the sweep interval; the
bound on publish-after-revoke is zero (the per-op gate refuses immediately).

Capacity semantics worth knowing when sizing a bursty consumer: the window is
a shared wall-clock minute, not a rolling one — `Retry-After` is the seconds
left in that minute, and a burst is measured against the whole calendar
minute. The per-token bucket aggregates every connection one machine token
opens across both transports, so concurrent jobs sharing a token share one
budget. Measured against the shipped defaults, a recovery-style client
(fixture replay plus a 100 ms lease poll) peaks near 500 requests in one
minute — under the 1,200 default with headroom for roughly two such
consumers on one token, which is why concurrent activity on the same token,
not the solo run, is what tips a minute into denial. A deployment can also
lift a trusted database out of both buckets entirely: a db named in
`RTDB_RATE_LIMIT_EXEMPT_DBS` (boot-pinned, see `LimitsConfig`) skips the
per-token and per-db checks for every request against it. One ordering the
mutate arms add on top: a replay of an
idempotency key this machine token already had admitted within the current
minute skips the per-token bucket (the committer dedups it to a no-op, so
re-charging it only punishes a recovering client for retrying), while the
per-db aggregate still charges it — a replay flood stays bounded by the
shared ceiling, and a bursty consumer should still pace its polling or
stagger concurrent work rather than rely on the exemption's headroom.

## Multi-instance coordination

Under `RTDB_MULTI_INSTANCE` (default false) several server processes share one
Postgres and coordinate entirely through it — no consensus layer, no extra
service, and no second writer. Everything below is inert in a single-instance
deploy: the publish taps skip the NOTIFY calls and the listener tasks are never
spawned.

### The single-instance boot guard

In a single-instance deploy the one-writer-per-database invariant rests on
there being one process, so the binary enforces that itself
(`single_instance.rs`, called from `main` before the pool, the state or the
listener exist). Before serving, the process opens one dedicated connection
and takes a session-level `pg_try_advisory_lock` whose key is the low 8 bytes
of SHA-256 over the database name and `RTDB_PUBLIC_URL`: the same deployment
derives the same key, two deployments sharing one Postgres derive different
keys, and no credential feeds the hash because advisory lock keys are visible
in `pg_locks`. A process that finds the lock held logs an error naming
`RTDB_MULTI_INSTANCE` and exits non-zero without serving.

The lock lives and dies with its connection, so a supervisor task probes it
every five seconds with a `pg_locks` check for that backend. When the probe
fails, the guard retries on a fresh connection (four attempts, 500 ms apart,
because Postgres can release a session's locks a moment after the backend
dies). If another process holds the lock by then, the guard cancels a token
that `main` merges into its shutdown signal: the normal graceful drain runs
and the process exits non-zero. It never keeps serving without the lock.

The guard lives in the binary, not in `AppState`, so the test harness (many
in-process states against one Postgres) and deployments that run several
independent instances on one Postgres are unaffected.

### The ownership lease

`committer/lease.rs`. `db_ownership_key(db)` derives a stable `i64` from the
first eight bytes of the database name's SHA-256. `acquire_ownership_lease`
opens a dedicated pool with `max_connections(1)`, `min_connections(0)`, and no
idle or lifetime timeout, then runs `pg_try_advisory_lock(key)` on it. The pool
keeps no minimum connection on purpose: a background maintenance task would race
to re-take the advisory lock on a fresh backend after the lease backend died,
silently re-owning the lease outside the committer's control, so the lease
connection is opened only by the committer's own acquire (`lease.rs`). The
caller runs that database's committer and its document writes on this pool, so
the lease and every write share one Postgres backend. The pollers (scheduler,
mutation-log cleanup, reaper, quota warmer) run on the main pool instead (see
the split read pool below and `committer/mod.rs`).

A lease connection that cannot be opened answers `OVERLOADED` (503): the
lease-contested answer when another replica holds the lease, and the same answer
when nobody does and the connection itself failed, as for a connection-pool
acquire that times out on the shared pool. Nothing was written either way. The
spawn that opens the lease runs under a spawn lock with the registry's lock
released, so one database's cold start, however long its lease connect takes,
never delays requests to the other databases on the replica; only another
database's cold start waits for it, on the same spawn lock
(`committer/registry.rs`, `channel_for`).

That single-backend coupling is what makes the guarantee structural rather than
procedural:

- No other replica can acquire the lock mid-flight. ARC-001 closes the one
  residual hole (a Postgres session advisory lock does not survive a backend
  replacement): the committer re-verifies the lease at the start of every write
  turn and demotes itself to a shadow instead of writing on a lost lease. There
  is no fencing token to get wrong; there is a flag and a per-turn check.
- An owner's death (`kill -9`, container stop, a partition that drops the
  session) ends the backend's session, which releases the advisory lock.
  Every session that holds an advisory lock sets TCP keepalives (idle 10 s,
  interval 5 s, 3 probes) and `tcp_user_timeout` 25 s, so Postgres ends the
  session of a lost host after about 25 s. Failover is the next replica's
  ordinary acquire path; there is no separate recovery routine.
- A failed acquire holds nothing: the connection returns to its pool and is
  closed with it.

The write-set listener only decodes notifications and merges each write set into
a pending slot per database; one worker per database with work runs the fan-out,
so a slow database does not delay another. A merge that would narrow a
whole-table invalidation, or that passes 10,000 docs or ops, becomes a full
re-run of that database.

A replica that does not hold the lease runs a **shadow** committer for that
database. A shadow serves reads, live subscriptions, and presence normally. It
never calls `execute_txn`. Two ARC-004/ARC-005 mechanics make the shadow path
sound:

- **Cross-replica schema NOTIFY (ARC-004)** — a schema push on the owner
  publishes `publish_schema_changed` (`notify.rs`) on the
  `rtdb_schema` NOTIFY channel; every other replica's listener invalidates its
  in-memory `SchemaCache` entry for that db, so the next read reloads the new
  schema instead of compiling queries against a stale one. A replica that
  *receives* a forwarded `PushSchema` write puts the schema change on its own
  forward path rather than applying it locally, so the owner's committer stays
  the single applier of DDL.
- **Split read pool (ARC-005)** — the committer context carries two pools:
  the write pool (the lease pool under multi-instance — its single backend
  holds the ownership advisory lock) and a read pool (always the main pool)
  for non-write work in the committer turn: subscription fan-out re-runs,
  cross-replica NOTIFY publishing, audit rows, webhook enqueues, and
  quota-cache refresh. This keeps that work off the single locked lease
  backend — contention there deadlocks a `max_connections(1)` pool and blocks
  failover. The pollers (scheduler, mutation-log cleanup, reaper, quota
  warmer) likewise run on the main pool, never the lease pool, for the same
  reason: on the lease pool they would compete with the committer for its one
  connection.

#### Shutdown after a lease loss

When the per-turn lease check fails, `verify_write_lease_and_demote`
(`committer/lease.rs`) flips `lease_lost`, replies OVERLOADED to the failing
write, closes the receiver, and answers every request already queued behind it
with OVERLOADED (RT-041: the lease-contested answer took the retryable 503
with committed-unknown semantics — a write racing the ownership handoff may
still land late server-side, so resubmit with the same `idempotencyKey`;
classification of the backstop is by the `single-writer lease` marker phrase,
not by error code). The task then exits and the supervisor clears the channel
entry, so the next request respawns the committer as owner or shadow. Three
windows meet that exit, and each has one answer:

- **Sender outlived the task.** A caller cloned the sender from the entry, the
  task exited, and the send meets a closed receiver. The request never entered
  the queue, so it cannot have executed. `Committers::submit` evicts the stale
  entry and resubmits once through a fresh `channel_for`. Only a second closed
  receiver surfaces `RtDbError::committer_gone()` (`Internal`, safe to retry).
- **Accepted during the drain.** The drain closes the receiver before it
  collects, so a send that lost the race fails (and is resubmitted as above)
  and a send that already held a permit is queued and answered OVERLOADED. No
  accepted request is dropped with the task.
- **Task panic.** A panic while handling a request drops its reply channel.
  The caller sees `RtDbError::committer_dropped_reply()` (`Internal`). The
  outcome is unknown, so it is never retried or relabelled as a lease answer. Callers
  match both cases through `is_committer_gone` / `is_committer_dropped_reply`,
  not the message text.

### Forwarding a write to the owner

`committer/forwarding.rs` (origin side) and `forward.rs` (transport). A write
submitted to a shadow committer is forwarded (a bulk delete's freeze and chunks,
`BulkDeleteStart`/`BulkDeleteChunk`, included; its op registry and driver stay on
the origin replica):

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Shadow replica
    participant Q as rtdb_auth.forward_queue
    participant O as Owner replica

    C->>S: mutate
    S->>Q: INSERT request row (payload json)
    S->>O: NOTIFY rtdb_write_fwd (row id only)
    Note over O: every replica reads the row;<br/>non-owners drop it silently
    O->>O: execute inside the committer turn
    O->>Q: INSERT reply row (TxnOutcome)
    O->>S: NOTIFY rtdb_write_replies (row id only)
    S->>Q: DELETE … RETURNING (claim = target filter)
    S->>C: owner's outcome
    S->>S: re-run local subscriptions against the write set
```

Exactly one execution happens per forwarded write regardless of fleet size:
every replica reads the request row, and every replica that does not hold the
lease on `request.db` drops it.

**Why the spool.** A `pg_notify` payload is capped at 8000 bytes and Postgres
rejects anything larger. A full `ForwardRequest` can carry up to 1024
transaction steps, an entire `SchemaDef`, or a `MigrateRequest`, and a reply
carries a whole `TxnOutcome` — all of which routinely exceed the cap. Sending
only a 36-byte row id and keeping the body in `rtdb_auth.forward_queue`
removes the size ceiling entirely, and it makes forwarded work durable across a
listener reconnect. `run_forward_sweeper` reclaims rows a crashed consumer left
behind.

**Trust.** The `PrincipalCtx` that authorized the write at the edge travels in
the payload and the owner reuses it verbatim, so per-row `ownerField` /
`authorize` rules evaluate against the identity that actually made the call.
NOTIFY is writable only by sessions holding Postgres credentials — the same
trust domain as the tables themselves — so a peer that could forge a forwarded
write could already write directly. Rate limits stay enforced at the origin
(the client-facing edge); quotas stay enforced inside the owner's turn.

### Takeover and idempotency

If no owner answers within `RTDB_FORWARD_TIMEOUT_MS` (default 5000, clamped to
a 100 ms floor), the origin attempts the lease takeover itself and re-submits
the request. That is the same acquire path as any other failover.

The re-submit is what makes idempotency necessary: an owner that executed and
then died, or replied late, would otherwise have its write applied twice. So a
forwarded `Mutate` carrying no client idempotency key is given a server-minted
UUIDv7 key, threaded through both the forward payload and the takeover
re-submit. The dedup table is shared by every replica, so the takeover replays
the owner's first outcome instead of writing again. ARC-003: the dedup row is
recorded **inside the write transaction itself** (`txn/mod.rs` — the insert
rides the open `execute_txn` transaction rather than a pre-check plus
post-insert), so "committed" and "deduplicated" are atomic — a crash can never
leave a write that committed without its dedup row, and a concurrent replay
races the same serialized turn instead of the gap between two statements. The
non-`Mutate` arms are
idempotent by construction.

What the *client* observes is still ambiguous in the timeout window — the write
may have committed even though the caller saw `OVERLOADED`. A caller that must
distinguish the two sends its own idempotency key and retries with it.

The request fingerprint hashes the transaction with integral floats rewritten
as integers (`1` and `1.0` are the same payload) and serializes object keys in sorted order.
A keyed retry that straddles a deploy of that format inside the dedup TTL
answers `IDEMPOTENCY_MISMATCH` instead of replaying, and never applies the
write twice. A caller key is limited to 256 bytes (`BAD_REQUEST` beyond it)
and the mismatch message echoes at most 64 escaped characters of it.

### Cross-replica subscription invalidation

`notify.rs`, `publish_write_set` / `run_write_set_listener`. Without this, a
subscriber connected to replica B would never learn about a write the owner
executed on replica A — a silently stale live query, which is the one failure
mode this project treats as a correctness defect rather than a tuning signal.

Every durable write publishes its write set on `rtdb_write_sets`, and each
replica re-runs the subscriptions that write touched. Scheduled jobs, TTL
expiry, and migrations invalidate the same way, because they all publish at the
same tap sites.

Two details shape what the receiving replica can do with the payload:

- **Size.** Write sets serializing above `WRITE_SET_INLINE_LIMIT` (7500 bytes,
  leaving headroom under the 8000-byte cap for multi-byte escaping) travel
  through the forward spool instead of inline.
- **Values.** `WriteSet::doc_values` is `#[serde(skip)]`, so document values
  never cross the wire. `Indexed` and `Ordered` subscriptions on the receiving
  replica therefore fall back to their conservative "unrankable ⇒ re-run" path.
  The cost is extra re-runs; a missed push is not possible.

### Everything else that coordinates

| Channel / table | Carries | Module |
| --- | --- | --- |
| `rtdb_ops` | Op-feed events, so `/admin/stream` on any replica shows every replica's writes | `notify.rs` (`publish_ops` / `run_listener`) |
| `rtdb_presence` | Per-room member snapshots (gated on presence also being enabled) | `notify.rs` (`run_presence_listener`) |
| `rtdb_write_sets` | Subscription invalidation | `notify.rs` |
| `rtdb_schema` | Schema-cache invalidation after a push, migrate, restore, import or clone; with `dropped: true` after `delete-db`, which makes every other replica evict the database (schema cache, subscriptions, committer, quota entry) | `notify.rs` (`publish_schema_changed`) |
| `rtdb_config` | Hot-config reload after `PATCH /admin/config` | `notify.rs` (`run_config_listener`) |
| `rtdb_write_fwd` / `rtdb_write_replies` | Forward request and reply row ids | `forward.rs` |
| `rtdb_auth.rate_counters` | One rate-limit ceiling per route/token/db/ip across the fleet, rather than one per process | `rate_limit.rs` |
| `rtdb_auth.forward_queue` | Forward request and reply bodies | `forward.rs`, `db/bootstrap.rs` |

Sessions and OAuth state need no channel — they already live in `rtdb_auth`.

**Self-dedupe.** Postgres delivers a session's own `pg_notify` back to that
session, so every payload carries its origin `instance_id` and every listener
skips its own echo. Without it a local write would land in the op-feed ring
twice and double `/admin/stream`'s event count.

### Testing the cluster

Multi-instance behavior is exercised through the shared harness in
`server/tests/common/cluster.rs`: `Cluster::two(schema)` builds a
two-replica cluster with one Postgres database, distinct `instance_id`s, and
per-replica WS/HTTP clients. Use `Cluster::kill(ReplicaId)` and
`wait_takeover` to drive the owner-loss/takeover lifecycle. Fault injection
(`drop_replies`, `delay_listener`) is gated behind the `test-support` cargo
feature, so the chaos hooks compile only when that test-support feature is
enabled. New multi-instance tests should build on `Cluster::two` (see
[CONTRIBUTING.md](../CONTRIBUTING.md#running-tests)) rather than
hand-building replica pairs.

### Multi-instance observability

The ownership lease is observable on the Prometheus `/metrics` scrape
(ENH-049). The series render from the live `Metrics` counters, not the
`/admin/metrics` JSON snapshot, so the admin wire — mirrored in all six
clients — is untouched. Per-database detail lives in the tracing logs (each
lease event carries `db` and `instance_id`), not in metric labels.

| Series | Type | Meaning |
| --- | --- | --- |
| `rtdb_multi_instance` | gauge | `1` when multi-instance mode is on for this replica |
| `rtdb_leases_owned` | gauge | Databases whose lease this replica holds right now |
| `rtdb_lease_acquired_total` | counter | Successful `pg_try_advisory_lock` acquisitions, at first spawn or on takeover |
| `rtdb_lease_contended_total` | counter | Acquisitions that lost the race and produced a shadow |
| `rtdb_lease_lost_total` | counter | Leases lost after being held (lease backend replaced, lock revoked) |
| `rtdb_forward_timeouts_total` | counter | Forwards to an owner that hit the timeout with no reply (the takeover trigger) |

On an admin-authenticated scrape, `rtdb_build_info` additionally carries an
`instance_id` label so a fleet-wide scrape can attribute lease churn to a
replica. Two alerts are worth wiring:

- **Lease churn / loss**: `increase(rtdb_lease_lost_total[5m]) > 0`. Any
  increase means a replica was demoted mid-life and writes briefly
  conflicted — investigate the lease backend's stability.
- **Split-brain / over-ownership**: `sum(rtdb_leases_owned)` across the
  fleet exceeding the number of live databases. A db should have exactly one
  owner fleet-wide; a higher sum means two replicas both believe they hold
  the lease.

## Auth

`auth/`: per-database machine tokens and OAuth sessions (GitHub, Google,
GitLab, Microsoft, Apple, and generic OIDC, each optional via the
`OAuthProvider` trait). Machine tokens carry additive capability columns —
`tables` allowlist, host `capability`, `schema_read`, `insert_values`, and the PA-008 `owner`
scope (an owner-scoped token is row-ruled to its ownerField equality on every
covered table through the same gate sites as user row rules; the scope rides
`PrincipalCtx` so forwarded writes enforce it, and `principal_ctx_live`
re-reads it per op so a PATCH applies mid-connection). `insert_values` holds
per-table insert rules: `authorize_txn_inserts` walks the whole transaction,
nested schedules and workflow specs included, before the first step runs. It is
separate from `authorize_txn_tables` because list and claim surfaces use that
one as a visibility filter, and an insert rule must not change what a token can
read. The WS handler **re-runs `authorize` on every Subscribe
and Mutate** — not just at connect — so revocation, allowlist changes, and
session expiry take effect on open connections.

**One identity resolver, six providers.** Every completed login goes through
`auth::resolve_user`, which keys on the provider's own stable subject column
(`github_id`, `apple_sub`, `microsoft_sub`, `google_sub`, `gitlab_id`,
`oidc_sub`) — never on the email, which providers let users change. Resolution
is three ordered steps: reuse the row carrying this subject (refreshing
`login`/`email`, so a provider-side email change follows the account instead of
forking a second one); else link an existing row with the same verified email
whose subject column is still NULL (this is what links one person across two
providers, and what adopts a row created before a provider had a subject
column); else insert. The email-link step is skipped for Microsoft unless the
tenant asserts `xms_edov` — SEC-102's nOAuth defense. The subject columns are
nullable and never backfilled: a pre-existing user's first login after a column
is added takes the link step, and every later login matches at step one.

### Per-row authorization

On top of the db-level gate:

- **`ownerField`** (`schema/`, enforced in `query/`/`txn/`/`subs/`): an
  authenticated user reads/mutates only rows they own, or rows that list them
  in a declared `collaboratorsField` (an optional array-of-strings field) —
  owner OR collaborator (inserts are server-stamped; `patch`/`replace`/
  `delete`/`upsert`-update pre-check ownership inside the serialized txn →
  `NotFound`/404, existence-hiding, and an update never overwrites the stored `ownerField`
  value — a collaborator cannot steal ownership by writing the row
  (RT-265); subscriptions re-filter to the subscriber's owner on every
  `fan_out`).
- **`authorize`** (a `FilterExpr` predicate over doc fields plus
  `$user`/`$email` principal markers; design at
  [`superpowers/specs/2026-08-02-per-row-auth-predicate-dsl-design.md`](superpowers/specs/2026-08-02-per-row-auth-predicate-dsl-design.md))
  generalizes this to any declarable rule, enforced on reads (silent filter),
  writes (pre-check → `NotFound`/404; post-write verify → `Forbidden`/403,
  atomic), and subscription re-runs; the `FilterExpr` `Not`/`Contains`/`Exists` variants
  it adds are also available in client `.filter()`, while principal markers
  are valid only in `authorize`. Point reads and writes compare by the declared
  field type, as scans do, and a principal marker the caller has no identity for
  matches nothing. The design's §7-8 re-stamp on update is
  superseded by the next bullet.
- **`$user` and `$email` fields in `authorize` are server-controlled.** A field
  compared as `eq` to `{"$user": true}` or `{"$email": true}` (reached through
  `and`/`or`, not `not`) is stamped with the caller's identity (id or
  authenticated email) on insert and upsert-insert, and a user's `patch`,
  `adjustCounter`, `replace`, upsert-update and `patchByQuery` keep its stored
  value, ignoring the client's. This holds with or without `ownerField`: under
  `Or[owner = $user, visibility = "public"]` another user may edit or delete a public
  row but cannot take it, and cannot make it private (the post-write verify
  answers `Forbidden`); the same holds for `Or[ownerEmail = $email, …]` — a
  foreign update cannot retarget the row to the writer's address. A caller
  without the identity a marker needs (`$email` for an email-less machine
  token) stamps nothing and the predicate fail-closes. An unset field stays
  unset, and only a bypass principal can reassign one, so a transfer-ownership
  flow needs one. Other fields the
  predicate reads (e.g. `visibility`, an `editors` array) are ordinary data:
  any admitted writer may change them as long as the result still admits that
  writer.

Machine tokens and system-enqueued jobs bypass per-row rules; the db-level
allowlist/token/session gate still runs first. SEC-001: a scheduled job or
workflow run enqueued by an authenticated user is the exception — it fires as
that user's resolved principal (`EnqueuerIdentity` stored on the job row,
re-authorized against the db gate at fire time) and its per-row rules apply
with the user's `user_id`.

### OAuth login flow

The OAuth login popup opens with `noopener,noreferrer` (reverse-tabnabbing
defense, SEC-012); completion is relayed by the parent polling
`GET /auth/state?state=` keyed on the single-use state token minted by
`GET /auth/{provider}/begin` (not `window.opener.postMessage`, which
`noopener` severs) — the callback sets the HttpOnly session cookie and closes
the popup without interpolating the parent origin. The poll is keyed on the
state token plus the `SameSite=None` `rtdb-oauth-state` cookie set by `/begin`
(SEC-121 — its value is HMAC-SHA256 of `oauth-poll-v1.{state}` under the
server's signed-URL key, compared in constant time, so a leaked state URL alone
cannot poll; `GET /auth/login` does not set it), which is what lets the flow work cross-origin where the
`SameSite=Lax` session cookie would not be sent. Login-CSRF is defended by a
double-submit nonce cookie (`rtdb-oauth-csrf`, value = the `state` token;
`SameSite=None;HttpOnly`, 10-min) set at `/begin` and constant-time-verified at
`/callback` (disable via `RTDB_OAUTH_LOGIN_CSRF=false`); the CORS layer sets
`Access-Control-Allow-Credentials` so cross-origin SDK consumers can store it,
and the ts-client sends `credentials:"include"` on `/begin`.

### Anonymous auth and the anon→real merge

**Anonymous auth** (`POST /auth/anonymous`, gated
`RTDB_AUTH_ANONYMOUS_ENABLED` default off, plus a per-db toggle —
`GET|PATCH /admin/db/{db}/anonymous-access`, SEC-103 — that must also allow
it): mints an ephemeral `rtdb_auth.users` row (`anonymous = TRUE`, no email) +
session, returning the session token in the body and setting the same HttpOnly
cookie as OAuth. An anonymous user is a `Principal::User` with
`anonymous = true` and `email = None` — `authorize` bypasses the per-db
allowlist for it (the boot gate is its authorization), and per-row
`ownerField` stamps its `user_id` so it owns its own drafts/cursors.

The anon→real merge on a later OAuth sign-in is shipped (FM-27): `/begin`
resolves the caller's anon session server-side (never caller-supplied) into
`oauth_states.anon_user_id`, and the callback merges synchronously via
`merge::merge_users` — per-database principal-bearing doc restamps each inside
that db's committer turn (`CommitterRequest::RunMergeUsers`, op-feed/audit/
webhook taps with `source = "merge"`), storage blob owner swap, session
re-point (an open WS or stored SDK token promotes to the real principal on its
next op), then a guarded anon-row delete; every step is idempotent, and any
interruption is recovered by signing in again. A quiesced database that holds
the anonymous user's rows or blobs is left untouched: the others merge, the
merge answers `READ_ONLY` before the session re-point and the delete; the
sign-in itself still succeeds (RT-618). A later sign-in retries only if it
begins with the anonymous session token, so a client that has switched to the
real session needs `POST /admin/merge-users`.
The merge also hands the guest's scheduled jobs and workflow runs to the target
account, which can then cancel and signal them. A quiesced database holding only
such a job or run answers `READ_ONLY` and keeps the guest, and a job claimed just
before the hand-over may fire once more as the old user. An open `/sync` socket
re-reads its session before every frame that authorizes and on every ping tick,
and rebinds its subscriptions and presence members to the new user.
The per-database pass runs again after the session re-point and before the guest
delete, and copies the guest's live idempotency keys to the target user. A guest
write still waiting when its session is re-pointed answers `OVERLOADED` so the
client retries. A file upload, or a separate schedule or workflow request, in
flight across the second pass is not covered.
Soft-deleted rows are restamped but not published or logged (RT-617). `POST /admin/merge-users` (typed
confirm, 404 on a missing anon row) runs the merge synchronously as the
operator escape hatch; `rtdb_merge_docs_total` counts restamped docs. The
per-db iteration skips registry rows whose backing schema is gone (one bulk
`information_schema.schemata` probe) — leaked rows from aborted runs would
otherwise cost a committer spawn each and surface their missing `meta`
relation as an INTERNAL merge failure. The same torn shape is answered
`NOT_FOUND` everywhere else too: `db::load_schema` maps a missing backing
schema (3F000/42P01 on `meta`) to "no schema", so every schema-loading arm
reports the db as absent rather than a generic 500. Spec:
[`superpowers/specs/2026-08-14-anon-merge-design.md`](superpowers/specs/2026-08-14-anon-merge-design.md).
ts-client exposes it as `useRtDbAuth().signInAnonymous()`; rust/python clients
are machine-side and out of scope. See FEATURE_MATRIX #35.

A merge submits to a database's committer only when something there needs it,
so it does not start a committer, scheduler and reaper for every database.
`merge::restamp_needed` skips one when the anonymous user owns no row and no
file there, no committer is running for it here or on another replica, and the
change log head is the same before and after those reads. The row check uses
the committer arm's own predicate (`principal_predicate`). A database with files
of theirs, a storage table without `owner_id`, or a missing change head goes
through the committer, and a failed check aborts the merge.

### Active session management

`admin/sessions.rs`, part of the FEATURE_MATRIX Admin control plane row:
`GET /admin/sessions` lists every live interactive session
(OAuth/anonymous/admin-key); `DELETE /admin/sessions` (by `user`, or
`?expired=true` to sweep every expired row from both the `sessions` and
`admin_sessions` tables — untouched expired rows are never reaped otherwise,
since lazy deletion fires only when that session is used again) and
`DELETE /admin/sessions/{token_hash}` (by single session) revoke — and because
`authorize` re-runs on every Subscribe/Mutate, revocation takes effect on the
**next op** over an already-open connection (no force-disconnect needed). A
push carries data without any client frame, so open subscriptions are
re-authorized on the fan-out path instead (SEC-301): every `fan_out` batch runs
one `push_still_authorized` check per unique credential of the subscriptions it
re-runs (not per subscription),
and a revoked, expired, de-admined, de-allowlisted or anonymous-disabled
subscriber is dropped before publication. Revocation therefore takes effect on
open subscriptions at the next fan-out that re-runs one of the credential's
subscriptions, with no per-op wait. A transient Postgres failure suppresses that pass's pushes but keeps the
subscription. The admin dashboard mirrors this at `/sessions`;
`list_sessions`/`revoke_session`/`revoke_user_sessions`/`revoke_expired_sessions`
mirror into all client SDKs and the `rtdb sessions list|revoke` CLI.

### Host machine authorization

An optional, versioned **host capability** rides on a machine-token row as
nullable JSON (`rtdb_auth.machine_tokens.capability`; NULL preserves the exact
legacy authority — no behavior change for existing credentials). Its shape is
`{"type":"parMeshV1","host":"<host>"}` (`core/src/host_capability.rs`),
deserialized by hand so an unknown type tag, an unknown property, or a
malformed host fails closed. The host follows par-mesh's component grammar
`^[a-z0-9][a-z0-9-_]{0,31}$`. The capability is carried from bearer resolution
into `Principal::Machine`, `PrincipalCtx`, forwarded transactions, and stored
subscription contexts; a restricted token cannot become an admin, and
`readOnly`/`tables` scoping composes without broadening it.

`auth/host_policy.rs` is the single, pure policy module — given a
`PrincipalCtx`, a table, and document values it decides visibility and
mutation rights, with no I/O of its own. Read visibility is compiled into SQL
(`host_policy::sql_visibility` returns a WHERE fragment for `messages`
describing well-formed routing plus recipient/sender-host visibility; the
`agents` directory is visible to every scoped host) **before** limits,
aggregation, distinct, search, and ranking — the server never fetches
unscoped rows and filters results afterward. Point reads and transaction
preconditions (`expectFields`/`expectVersion`/`expectAbsent`) run the
equivalent check, so an invisible row is indistinguishable from absent.
Write rules run **inside the serialized transaction** against the actual
current row and the candidate resulting row (`host_policy::insert`/`patch`),
so a denial rolls back all earlier steps. A `parMeshV1` token reaches only the
`agents`/`messages` contract (missing or incompatible schema fields fail
closed); every non-document surface — schedules, workflows (nested and
standalone), presence, storage, change feeds — is denied at the surface gate.
Each refusal is built by `host_policy::denied`, which names the capability type
and host and then the surface that credential may use; the WebSocket frame
guard in `ws.rs` shares it instead of a private literal. A client that
presented the wrong credential (an ambient `RTDB_TOKEN` from another tool's
dotenv) therefore reads a configuration fault, not a transient one. The
`FORBIDDEN` code and the leading clause
`operation is not permitted by host capability` are unchanged.

Live revocation reuses the existing machine-token revocation/expiry gate on
every REST and WS operation; for subscriptions, a restricted credential's
liveness is re-checked on the push path (`subs/liveness.rs`'s `host_may_push` /
`authorize_host_push`), so a revoked or expired token stops receiving data
pushes, not just new-request acceptance. Under `RTDB_MULTI_INSTANCE`,
forwarded writes carry the capability and the lease owner enforces the same
policy in `execute_txn` — which is why **all replicas must run this version
before restricted credentials are issued**: an older owner would deserialize
and ignore the unknown field, executing forwarded writes unrestricted (see
"Forwarding a write to the owner" and `deploy/README.md`).
A token's `owner` scope and `insertValues` rules carry the same requirement: an
older owner drops the field it does not know and runs the forwarded write
unrestricted.

The mutation replay cache is now **generation v2** (`mutation_cache_v2`):
identities encode the structured authorization identity
(`[host_capability, tables, key]`) rather than the legacy raw `mut_id` string,
so a credential's restriction set is part of the idempotency identity. Old
cache rows are never read by this generation; upgrade all replicas in one
window and quiesce client retries across it, or accept possible one-time
double-application of in-flight legacy retries within the configured TTL
(default five minutes).

## File storage

HTTP-only and bypasses the committer (`storage.rs`, `http_api/storage.rs`): per-db
`bytea` blobs in a `storage` side table — streamed uploads (ENH-021) land as
1 MiB chunks in a companion `storage_chunks` table with the `storage` row's
`bytes` left NULL; legacy blobs keep inline bytes, and reads probe chunks
first — plus a global `rtdb.storage_index(id →
db)` for opaque public-serve resolution. Upload (`POST /api/storage/{db}`) and
the authed routes carry `{db}` in the path (raw bodies can't carry it; session
principals aren't db-scoped) and reuse the `bearer → resolve_bearer →
authorize` triple. **`GET /storage/{id}` is the one unauthenticated route**
(public bearer URL, Convex parity). Storage writes via `storage::put`
directly — never the committer — because blobs don't touch document tables or
subscriptions.

A streamed upload holds no connection or lock while it waits for the body
(RT-614). Each full 1 MiB is committed in its own short transaction, under the
shared quiesce key, as a `storage_chunks` row with `staged_at` set; no
`storage` row names it, so no route can reach it. Finalize takes the key
exclusively, rechecks quiesce, the admission epoch and the storage cap, and
writes the last chunk, the metadata row and the index row. A rejected or
disconnected upload deletes its staged rows; a sweep (at `ensure_table` and at
an upload's first staged chunk) removes the rows a crash left, from uploads whose
newest chunk is older than 15 minutes (a live upload refreshes its newest chunk
when 5 minutes pass without staging one). A body that sends nothing for 60 seconds is abandoned. Downloads of
chunked blobs read one chunk per statement, so a slow client holds no
connection. A chunk is read only when the response asks for it; a socket write
that stalls for 60 seconds closes the connection, and a blob deleted
mid-download aborts the response (RT-615).

Dedup is a lookup per (sha256, owner) under the exclusive quiesce key, served
by a non-unique index: an account merge can leave two blobs with the same pair,
and both ids stay readable (RT-616).

- **On-the-fly image transforms** (ENH-014, `image_transform.rs`) are a
  READ-TIME capability on both serve routes
  (`?w=&h=&fit=cover|contain|scale-down&q=&format=jpeg|png|auto`), gated by
  `RTDB_IMAGE_*` boot config (`RTDB_IMAGE_TRANSFORMS_ENABLED` kill switch,
  `RTDB_IMAGE_MAX_DIM`/`RTDB_IMAGE_MAX_PIXELS` decode caps — the pixel cap
  is a source pixel count, checked against the image header before any
  pixel is decoded, so a grayscale source does not decode to four times it
  (RT-027); the 4-bytes-per-pixel `max_alloc` stays as a second guard, and the
  same cap bounds the intermediate of a `fit=cover` render (when scaling the
  whole source would exceed it, the centred source window is cropped first);
  `RTDB_IMAGE_CACHE_BYTES`, `RTDB_IMAGE_CONCURRENCY`,
  `RTDB_IMAGE_DEFAULT_QUALITY`); a request with no transform params is a
  zero-overhead passthrough. Every storage response's `Cache-Control` is
  set by how the request was authorized (`public_cache_control` /
  `AUTHED_PRIVATE` in `http_api/storage.rs`): the unsigned opaque URL is
  `public, max-age=31536000, immutable`; a signed URL is `public,
  max-age=<seconds left on its signature>`, rounded down; the
  bearer-authed serve is `private, max-age=60`. The same header lands on
  the plain serve, on `Range` replies and on transformed renders. The old
  one-year header on every serve kept a signed URL fresh in caches for a
  year after `exp`, and `public` on an `Authorization`-bearing response
  let a shared cache replay it without the token (RT-029).
- **Signed, time-limited URLs** (ENH-017) are an additive capability on that
  public route: when `?exp=&sig=` are present the route HMAC-verifies (key
  derived from `admin_key`) and enforces expiry (403 on failure); absent,
  behavior is unchanged. A cache may keep the response only until `exp`. A
  bearer-authorized
  `GET /api/storage/{db}/{id}/signed-url` mints them.
- **Owner-scoped tokens** (PA-008) reach only blobs whose `owner_id` is their
  scope or their own `machine:{token_id}`, on every authed route
  (`enforce_scoped_blob`). `storage::list` applies the same rule in SQL, so
  paging counts visible rows only.
- **HTTP `Range` requests** (ENH-016, `serve_bytes` in `http_api/storage.rs`):
  `Range: bytes=...` → `206 Partial Content` with `Content-Range`/
  `Content-Length` + `Accept-Ranges: bytes`; out-of-bounds → `416 Range Not
  Satisfiable`; no/ignored range → `200` full body. Single-range only
  (multipart/non-`bytes`/malformed ranges are ignored per RFC 7233); Range is
  skipped for on-the-fly image transforms (cache-keyed whole renders). A
  transform request on a blob that is not a supported image (judged from its
  first bytes) or fails to decode, and an ignored `Range`, are served like a
  plain fetch, chunk by chunk. An honored range on a chunked blob also streams, one
  covering chunk per statement, with `Content-Length` set to the range length (a
  blob deleted mid-reply aborts the body). A legacy inline blob reads only the
  slice.

## Per-database resource quotas

ENH-011, `quota.rs`: three optional **global** caps on `HotConfig` —
`maxTablesPerDb`, `maxStorageBytesPerDb`, `maxSubsPerDb` (all `0` =
unlimited, default off) — enforced **hard** so one db cannot crowd the rest on
a shared instance.

- **Tables**: `SchemaDef::check_table_quota` at the admin push-schema handler
  + `handle_migrate` + `snapshot::import_lines` (import-db and clone-db,
  checked before any DDL) (**not** in `ddl::push_schema`, which the test
  harness's `fresh_db` calls regardless of caps).
- **Subs**: `SubscriptionManager::count_for_db` checked at the top of
  `handle_subscribe` — before the initial query runs, not only before
  `register` — so a refused subscribe costs no query and ships no result
  (`SubscribeErr`, connection stays open).
- **Storage**: a per-db usage cache (`quota::UsageCache`,
  `Arc<RwLock<HashMap>>` on `AppState` + cloned into `CommitterCtx`) measured
  by `UsageCache::measure`: document tables count their on-disk size
  (`SUM(pg_total_relation_size)`: heap + indexes + TOAST) and blobs count their
  logical bytes (`SUM(size)` over the `storage` table, RT-005). Framework
  bookkeeping tables (`meta`/`mutation_cache_v2`/legacy `mutations`/
  `scheduled_txns`/`schema_history`/`workflows`/`changes`/`change_head`) and the
  blob tables' physical size are excluded. `RTDB_QUOTA_CACHE_TTL_SECS`
  default 60 doubles as the warmer interval. Enforced at
  `handle_mutate`/`handle_scheduled`/`handle_migrate`/`handle_workflow_advance`
  entry before
  `execute_txn` (so an over-cap write commits nothing partial) as a **cheap
  stale-read** — `enforce` uses any cached reading (fresh *or* stale) and runs
  **no** `pg_total_relation_size` scan on the serialized committer turn; the
  only inline measure is a one-time cold start before the cache is seeded
  (ARC-004). A per-db background warmer task (`run_quota_warmer`, spawned
  alongside the committer/scheduler/reaper/cleanup, self-terminating on db
  removal) plus a best-effort `tokio::spawn` post-commit/post-put refresh
  keep the reading current — both are fire-and-forget, never block the client
  or the committer turn, and only re-measure + write the cache (never a
  document write); the warmer skips its tick entirely when no storage cap is
  configured (default off). Under `RTDB_MULTI_INSTANCE` one task per process
  (`SubHeartbeat::run`), not the warmer, rewrites this replica's
  `rtdb.sub_registry` row for every database with a subscription shard, owner or
  not and zero counts included, at least every 60 s; it garbage-collects once per
  pass and deletes the instance's rows on a clean stop. A killed replica's rows
  count until the 180 s stale window passes. That registry is what makes the
  subscription cap db-global: each check sums the other instances' fresh rows. The `upload_handler`
  path uses `current_usage` (TTL-bounded, measure-on-miss) for the exact
  `used + blob > cap` figure
  since it is per-HTTP-request, not the serialized committer. That baseline only
  rejects early: the upload's finalize transaction re-measures under the
  exclusive quiesce key before committing, so overlapping uploads, on any
  replica, cannot each pass against the same pre-commit figure (RT-005,
  RT-126). The staged bytes of unfinished uploads are held to the same cap on
  their own. `delete-db`
  evicts the entry. `handle_mutate` skips the check for a transaction whose
  every step is a `delete`, a `deleteByQuery` or a read-only precondition
  (`expect*`): it cannot grow the db, and refusing it left an over-cap db no
  per-row way back under the cap (RT-026). The scheduled arm and each
  workflow step skip it for the same transactions.
- **Snapshot import** (`import-db`, `clone-db`): `snapshot::import_lines`
  takes the caps as an `ImportQuotas`, read once from hot config by the
  handler. Tables are checked on the snapshot's schema before the schema
  push. Storage can use neither the cache nor the stale-read: the import
  writes document tables directly, and relation sizes are physical, so only
  the connection doing the writing sees its uncommitted rows. The target is
  measured inside the open import transaction (`UsageCache::measure_in`) at
  every stamp boundary (1,000 rows / 8 MiB) and once more before commit; at
  or over the cap the transaction rolls back, so an over-cap replay is cut
  off after one batch (the staging before it stops at four times the storage
  cap). A passing import seeds the usage cache with that final
  reading, since no committer tap refreshes it.

The counter mixes two bases on purpose. Blobs count logical bytes, the same
basis the `GET /api/storage/{db}` listing reports: the on-disk size
undercounts TOAST-compressed chunks (a compressible 400 KB blob occupies about
140 KB), which let sequential uploads pass the cap. Document tables count disk
truth, because there is no per-row logical size column, so
`pg_total_relation_size` counts heap rows, every index, TOAST, and page bloat.
Deleting a blob lowers the counter as soon as the next measurement runs. For
document tables how fast the counter follows a delete depends on the table: on
a small db the dead tail truncates and the counter drops within one cache-TTL
window, while on a large interleaved table autovacuum reuses dead pages in
place without shrinking the files, so reclamation there is slow
(`VACUUM FULL`-class rewrite territory). Size the cap for steady-state disk,
and do not expect a prune on a big long-lived table to move the counter
promptly.

The production Postgres image (`pgvector/pgvector:pg17` in
`docker-compose.yml`) is pinned **by digest**, deliberately: upstream
refreshed the floating tag on 2026-12-08 to a pgvector 1.0.0/Postgres
Trixie build whose vector and plan semantics differ (hybrid union lost
zero-vector rows; a scalar-query parity counterexample diverged), so the
digest holds the deployed stack on the verified 0.8.5 build until the
1.0.0 migration is evaluated and landed on purpose. The dev database in
`docker-compose.dev.yml` (`make dev-db-up`) still tracks the floating tag.

**No admin bypass** — `PrincipalCtx` cannot distinguish admin from a machine
token at the committer (both arrive as `PrincipalCtx::bypass()`,
`user_id == None`), so quotas apply uniformly to every principal; raise the
cap via `PATCH /admin/config` (instant, no restart) for a large op. An
over-cap scheduled fire is a failed fire: a cron or interval job goes to its next
window with `lastError` set, and a one-shot ends in `error`. Over-cap is `QUOTA_EXCEEDED` (HTTP 507);
metric `rtdb_quota_rejections_total{kind=tables|storage|subs}` with a per-db
breakdown on the `/admin/metrics` JSON only (never the Prometheus scrape —
per-db labels would blow up cardinality). `db_stats` exposes quota+usage;
mirrored across all six clients (`HotConfig`/`HotConfigPatch` +
`QUOTA_EXCEEDED`).

## Realtime presence

`presence/`. Presence is deliberately the one live subsystem that does **not**
go through the committer: it is transient, in-memory, and connection-bound.
Nothing is persisted, so nothing needs serializing against document writes.

A room is a `(db, room)` pair holding one entry per `/sync` connection. State
arrives on the `presenceState` frame, is broadcast over each connection's
existing `out_tx`, and disappears when the connection closes — the WS lifecycle
is the only membership authority. Entries may also carry a `ttlMs` so a
connection that stops refreshing ages out without disconnecting.

Every dimension is bounded by boot-only `PresenceConfig` fields
(`RTDB_PRESENCE_*`): state bytes per member, members per room, rooms per
connection, bytes per room, broadcast interval, updates per second, and maximum
TTL. Presence is on by default (`RTDB_PRESENCE_ENABLED`); when disabled the
frames answer `FORBIDDEN` ("presence not enabled").

Under `RTDB_MULTI_INSTANCE` each replica republishes its **full** local
membership for a room on `rtdb_presence` at a configured cadence. A full
snapshot rather than a delta, because a snapshot is idempotent and needs no
reconciliation, and rooms are capped small enough for it to stay cheap. A
snapshot of 7500 bytes or more is split into parts sent by one statement, and the
listener ingests only a complete message. Each snapshot carries a per-process
sequence number taken under the room shard lock, and a replica ignores one older
than what it holds. A separate beat task republishes rooms, up to 256 per
`pg_notify` statement, and publishes TTL expiries. The members-per-room limit
counts the members connected to one replica, so a room can hold that many per
replica and all of them are broadcast.

Client-facing broadcasts are incremental for connections that negotiated
protocol version 3 or newer: after a connection's first full `PresenceSnapshot`
for a room, each flush diffs the room against a shared per-room baseline and
sends a `PresenceDelta` (`joined`/`left`/`stateChanged`, plus a per-room
`seq` that only proves delta-to-delta contiguity). The ARC-013 version gate
(`protocol::PRESENCE_DELTA_MIN_VERSION`) is what makes the frame safe to
deploy: a connection that omitted `protocolVersion` or negotiated below 3
keeps receiving full snapshots, so the delta can never reach an SDK that
predates it. A client that sees a `seq` gap re-joins the room to force a
fresh snapshot.

## Wire contract and clients

`server/src/protocol.rs`, `ts-client/src/protocol.ts`,
`rust-client/src/wire.rs`, `python-client/src/par_rt_db/wire.py`,
`swift-client/Sources/ParRtDbClient/Wire.swift` (query/txn wire structs in
`Query.swift`/`Mutation.swift` alongside it), `go-client/wire/`, and
`kotlin-client/src/main/kotlin/dev/parrtdb/wire/` are seven implementations of
the same protocol and must stay byte-identical (serde tags and field names).
The casing is deliberately non-uniform and load-bearing — match the protocol
files exactly (see the spec). Since ARC-004 the Rust-side txn vocabulary
(`Step`/`Transaction`) is defined once in the shared `core` crate and
re-exported by both `server/src/dsl.rs` and `rust-client/src/mutation.rs`, so
that subset cannot drift between the two Rust surfaces. Since ARC-008 (stage
1) the WS envelope vocabulary (`ClientMessage`/`ServerMessage`,
`PROTOCOL_VERSION`, presence/workflow payload types) is likewise single-sourced
in `core/src/envelope.rs` and re-exported by `server/src/protocol.rs` and
`rust-client/src/wire.rs` (`ServerMessage` is generic over each crate's error
and change-op types); the five non-Rust wire modules remain hand-maintained
mirrors. The SDKs are no-codegen: a schema object is both pushed to the server
and the source of inferred types.
The Rust client ports the TS SDK (design at
[`superpowers/specs/2026-07-22-rust-client-design.md`](superpowers/specs/2026-07-22-rust-client-design.md));
its `http`, reactive `ws`, and `admin` features all ship, plus
index/`mutate_with_retry` helpers and `.filter()`/`.search()`/`.fields()`
builders. The
Python client ships the wire contract and schema/mutation/query DSL today
(design at
[`superpowers/specs/2026-07-25-python-client-design.md`](superpowers/specs/2026-07-25-python-client-design.md));
its HTTP/admin/storage surfaces ship (a sync `httpx` client —
`pip install par-rt-db[http]`), as does the reactive `ws` surface
(`RtDbClient` async over `/sync` — `pip install par-rt-db[ws]`; live
`subscribe` + at-most-once `mutate` + schedule ops), optimistic updates, and
an in-memory test harness — the six clients are now at feature parity.
`FEATURE_MATRIX.md` tracks parity vs. Convex.

### The semantics corpus

"Byte-identical" is a claim, and `wire-corpus/` is what tests it. Each case in
`wire-corpus/semantics/` is a JSON description of a schema, a sequence of
operations, and the expected outcome, and **seven runners execute every case**:
the real server against Postgres, and the six clients' in-memory engines
(TypeScript, Rust, Python, Swift, Go, Kotlin). A behavior that differs between any two of
them fails the corpus rather than surfacing later as a client bug.

The corpus is what makes the "mirror every server change in all six clients"
rule enforceable instead of aspirational, so every behavior-changing change
ships with a case. `wire-corpus/README.md` states that authoring rule and the
case format. `wire-corpus/golden-vector.json` separately pins the exact wire
encoding of representative frames, catching a serde-tag or casing drift that a
semantics case would not.

### The spec-table corpus

Where the semantics corpus pins *behavior* end to end, `wire-corpus/spec/`
pins the *decision tables* behind it (ENH-052). Family 1,
`wire-corpus/spec/index-column-types.json`, is generated by calling the server's own
`indexed_column_type` over one representative per `FieldType` variant, so the
committed table cannot disagree with the code that owns the semantics; a
`checkall` leg (`gen-spec-index-column-types-check`) regenerates and diffs it,
and each of the seven runners (server plus the six client in-memory engines)
asserts its own port of the mapping against every row — which is how the
mapping's empty-union row exposed and fixed a subtle divergence in four of the
six client ports on its first run. A mapping change regenerates the table in
the same change (`wire-corpus/README.md` "Spec-table corpus"). Family 2,
`wire-corpus/spec/computed-stamping.json`, applies the same pattern to computed-field
stamping (ENH-028): the table is generated by running the server's own
`stamp_computed` over representatives of the closed `ValueExpr` grammar and
the stamping-layer rules, and every client engine's `stampComputed` port
asserts itself against every row. Family 3,
`wire-corpus/spec/aggregate-terminals.json`, applies it to the aggregate terminal's
reduction: the server's aggregate SQL hands the reduction to Postgres, so the
table is generated from a reference reduction in `server/src/spec_corpus/mod.rs`
that encodes the wire-visible rules that SQL relies on (null skipping, count
over rows, int64 decimal-string sums, f64 averages, group keys ascending with
NULL last), whose equivalence to the Postgres-backed execution is pinned by
`query_test.rs`, `aggregate_having_test.rs`, and the `aggregate-*` semantics
cases; every client engine's aggregate port asserts itself against every row —
which is how the family exposed and fixed an inverted boolean ordering in the
swift engine's shared index-value comparator on its first run. Family 4,
`wire-corpus/spec/pagination.json`, applies the pattern to the
btree paginate terminal's keyset walk: the server's paginate SQL hands the
resume predicate to Postgres, so the table is generated from a reference walk
in `server/src/spec_corpus/pagination.rs` that encodes the wire-visible rules
that SQL relies on (the OR-of-AND resume predicate with its prefix-equal and
past-end branches, asc NULLS LAST / desc NULLS FIRST, insertion-order
tie-breaks, the truncate-before-mint order, int64 columns sorting numerically
through decimal strings, the cursor arity/kind rejections, and the null-safe
resume over a NULL sort group — a null index cursor value binds nothing:
prefix `IS NULL`, asc boundary `FALSE`, desc boundary `IS NOT NULL`, the
server-side gap this family's run surfaced and fixed), whose equivalence
to the Postgres-backed execution is pinned by the existing pagination suites;
cursor values are carried RAW with engine-neutral tiebreaker extremes so no
engine-private clock or id participates, and every client engine's
`paginateResult` port asserts itself against every row. Family 5,
`wire-corpus/spec/validation.json`, applies the pattern to push-schema validation: the
input matrix (`server/src/spec_corpus/spec_corpus_validation_rows.json`) enumerates one
representative per validation rule the wire outcome distinguishes, and the
generator computes every row's outcome by running the server's own
`SchemaDef::validate` over it — the decision function IS the generator — so a
rule change flips the pinned row automatically; each reject row violates
exactly one rule, keeping cascade ordering out of the picture. Every client
engine's `pushSchema` path asserts the same accept/reject outcome with the
same code, which is how the family caught the rust engine shipping no
push-time `onDelete` validation at all while the other five mirrors
implemented the FM-33 rules. Five further families follow the same
generate-and-diff pattern, each with its own `gen-spec-<name>` target and a
`checkall` leg: `wire-corpus/spec/cursor-encoding.json` (the production
`pagination::encode_cursor`/`decode_cursor` codec),
`wire-corpus/spec/patch-semantics.json` (`txn::apply_patch`),
`wire-corpus/spec/search-modes.json` (search-query admission through the
production query compiler), `wire-corpus/spec/counter-ops.json` (the
`adjustCounter` helpers), and `wire-corpus/spec/filter-operators.json`
(`query::compile_query` filter admission). `wire-corpus/README.md` ("Spec-table
corpus") carries each family's row inventory.

## Admin surface and the op-feed tap

### The publish_taps enforcement point

Durable document mutations publish through the committer's single enforcement
point — the `publish_taps` helper (`committer/taps.rs`) — called from
**ten** `handle_*` arms:

| Arm | `source` | Emits DocOps | Notes |
| --- | --- | --- | --- |
| `handle_mutate` | `"mutate"` | yes | The ordinary write path, WS and HTTP alike. Audit + webhook taps are written IN the txn (ENH-047) |
| `handle_scheduled` | `"scheduled"` | yes | Scheduler-claimed jobs. Audit + webhook taps in-txn |
| `handle_workflow_advance` | `"workflow"` | yes | Durable workflow step commits. Audit + webhook taps in-txn |
| `handle_migrate` | `"migrate"` | yes | Schema migrate DDL + DML — best-effort post-commit taps |
| `handle_reaper` | `"ttl"` | yes | TTL deletes are durable writes, `owner = None` — best-effort post-commit taps |
| `handle_purge` | `"purge"` | yes | Admin purge of insertOnly rows (`POST /admin/db/{db}/purge`, confirm-token handshake) — durable writes, `owner = None`, forwardable to the lease owner. The audit row is committed IN the txn and is unconditional (written even when `RTDB_AUDIT_LOG_ENABLED` is off), the webhook tap is best-effort post-commit |
| `handle_bulk_delete_chunk` | `"bulk"` | yes | One 500-row slice of a background bulk delete (`POST /api/bulk/delete`, ARC-005) — `owner` is the submitting principal's user id (`None` for a machine token), best-effort post-commit taps. `handle_bulk_delete_start` is a read-only id freeze and publishes nothing |
| `handle_merge_users` | `"merge"` | yes | The anon→real merge's committed doc restamps — best-effort post-commit taps |
| `handle_push_schema` | `"push"` | no | `docop_taps = false`: fan-out + cross-replica invalidation only — DDL/backfills emit no DocOps, so no op-feed/audit/webhook taps. Re-runs the subscriptions of backfilled tables and of tables whose declaration changed, on peers too (a peer drops its cached schema first) |
| `handle_restore_schema` | `"restore"` | no | Same shape as push, for schema-history restore |

ENH-047 splits the audit and webhook taps by arm. The mutate, scheduled, and
workflow arms call `execute_txn_with_side`, which runs
`audit::write_audit_rows_on` and `webhook::enqueue_for_ops_on` on the write's
OPEN transaction (next to the change-feed stamp) and then
`publish_taps_skip_side_writes` skips those two taps post-commit. The
guarantee is the outbox one: the audit/webhook rows commit or roll back
together with the documents, so a crash between commit and enqueue can no
longer lose them, and a rolled-back write publishes nothing. The intended
semantics change: an audit or webhook insert failure now FAILS the whole
write — both tables are server-owned globals ensured at boot, so a failure
means Postgres is unhealthy and the write would likely have failed anyway.
The ttl/migrate/merge arms keep the best-effort post-commit discipline (a
failure is warned, never propagated): their per-row/per-batch transaction
loops make an in-transaction failure ambiguous at arm level (a merge row
conflict skips only that row; a reaper batch fails wholesale). The op-feed
`publish`, subscription `fan_out`, and the cross-replica NOTIFYs stay
post-commit on every arm — they are in-memory and must observe only
committed writes.


### The change log is stamped in-transaction, not via a tap

The durable per-db change feed (`GET /api/db/{db}/changes`, the seq-cursor
primitive for HTTP-only clients — see
`docs/superpowers/specs/2026-09-19-change-feed-design.md`) is deliberately
**not** a `publish_taps` tap: `publish_taps` runs after the commit and is
failure-tolerant by design, while the feed requires each change row to commit
or roll back with its write — a post-commit append could lose rows in a crash,
which the feed's "never silent data loss" contract forbids. Instead
`change_log::append` runs on the OPEN transaction before its commit at every
document-write seam: inside `execute_txn` (mutate/scheduled/workflow), inside
new per-row/per-batch transactions in the reaper and merge arms (which
otherwise run autocommit statements), inside the migrate arm's existing
transaction, and inside the snapshot import's transaction (so an import into a
live db is observable). The append advances the per-db `change_head` counter
row — transactional, so retained seqs are gap-free and the `CURSOR_EXPIRED`
contract is exact — and inserts one net row per written `(table, id)`. The
migrate arm keeps its own rows (`migrate/log.rs`): its tap `WriteSet` carries
no document ids, which is what forces the table-level fan-out re-run, so each
directive records the previous owner before it runs and the post-images are
read back from the final tables. A schema restore logs a delete per live row of
each table it drops (`change_log::insert_table_deletes`, one `INSERT … SELECT`
ahead of the `DROP TABLE`).
A WebSocket feed that has read the log to its head advances its cursor to the
head, so a trim cannot expire a connected quiet feed.
A page read is bounded by bytes as well as rows (`change_log::PAGE_BYTES`;
`ws_feed` passes its frame budget). The query walks the candidate seqs one at a
time and stops at the bound, so rows past the cut are neither detoasted nor
sent. It sums the JSON text length, which costs rendering each returned
document once more in Postgres: `pg_column_size` is the compressed size and
would bound nothing in the server. `Page::more`, not the op count, says whether
the log was read to its end.
Retention (`changeLogMaxRows`, trimmed by the per-db cleanup loop) keeps the
newest rows only, so an empty `changes` table still means "nothing was ever
committed". The trim deletes in batches, each its own transaction fenced
against quiesce, and skips a quiesced database, because removing rows turns
servable cursors into `CURSOR_EXPIRED`. The idempotency sweep in the same loop
is not fenced: it removes only expired rows, which replay already ignores.

### The WebSocket change-feed channel reads the durable log, not the ring

`feedSubscribe` on `/sync` (`ws_feed.rs`) pushes the change log to machine-token
consumers. Two replay sources were possible, and the channel uses the durable
`changes` table:

- **Op-feed ring (rejected for replay).** `op_feed::OpFeed` holds the last 500
  events per process, assigns its own `(feedEpoch, seq)` as events enter the
  ring, resets on restart, and drops events for a lagging broadcast receiver.
  Its `seq` is not the change log's `seq`, so a consumer cursor from it would
  be meaningless after a restart and could silently skip events. It is built
  for the dashboard's "recent activity" view, which tolerates loss.
- **Durable change log (chosen).** Replay bound equals the retention window
  (`changeLogMaxRows`, default 100 000), the same bound the HTTP feed uses, so
  the two paths agree on what `CURSOR_EXPIRED` means and a consumer can resync
  from one to the other. Cursors survive restarts and failover because they are
  log seqs, and `feedEpoch` is the log's `logId`, which detects a database
  recreated under the same name.

Mechanics. Each `feedSubscribe` spawns one task per feed, owned by the
connection and aborted on `feedUnsubscribe` or disconnect. The task validates
the cursor (epoch match, not ahead of head, not before the oldest retained
row), then loops: read a page of up to 500 ops after the cursor
(`change_log::read_page_tables`, `table_name = ANY($tables)` over the
`(table_name, seq)` index), drop rows the token's allowlist forbids, send a
`feedEvents` frame, and advance the cursor. A frame stops at about 768 KB of
ops, so a page of large documents is sent over several iterations, each behind
the same ack wait, authorization and allowlist re-read; an op over half of
`MAX_OUT_BYTES` goes out with `doc: null`, since no frame could carry it. It sleeps on the op-feed broadcast
as a wake-up hint (which also carries peer-replica writes under
`RTDB_MULTI_INSTANCE`) with a 1 s poll as the backstop. A feed wakes only for
events of its own database (a lagged receiver also wakes it) and drains queued
events, so one page read answers a burst; other databases' events do not restart
the poll timer. So a missed broadcast
costs latency, never correctness. `head` is read before each page so an empty
frame's `head` is a safe resume cursor. The sender pauses once 2 000 ops are
unacknowledged, or 4 MB of frames, and resumes on `feedAck`. Principal authorization is re-run per
batch, so a revoked token ends the stream with a `feedErr`. The channel never
writes, so the single-committer invariant is untouched. The first frame after
subscribe is always sent (possibly with no ops) so clients learn `feedEpoch`.

Any future code path that commits a document txn must call `publish_taps` too,
or the op-feed (and `/admin/stream`) will silently miss those writes. Add new
tap sites to this table.

Since ARC-005 the committer is a module rather than one file, and the rule is
enforced structurally: each arm lives in `committer/arms/<name>.rs`,
`publish_taps` is `pub(in crate::committer)` in `committer/taps.rs`, and `execute_txn` is
called only from inside `arms/`. The rest of the module is `mod.rs` (the
`Committers` handle, `CommitterRequest`, `CommitterCtx`, `run_committer`),
`registry.rs` (the per-db channel registry and the `channel_for` spawn path),
`lease.rs` (the ownership lease), `forwarding.rs` (Stage 4c origin-side glue),
`quiesce.rs` (the per-db quiesce barrier), and `supervisor.rs` (idle
reclamation + quota warmer). The split was a pure
move — no behavior changed.

- **`/admin/stream` auth**: the WS upgrade gate accepts the admin bearer from
  the `Authorization` header (CLI/automation) **or** the
  `Sec-WebSocket-Protocol: rtdb-admin.<token>` subprotocol (the browser
  dashboard — browsers can't set headers on a WS handshake); both funnel
  through `authenticate_admin` (`admin/mod.rs`), preserving the constant-time
  admin-key compare and the OAuth-admin-allowlist check.
- **Durable audit log**: when `RTDB_AUDIT_LOG_ENABLED` (boot, default off) is
  set, one `rtdb.audit_log` row per `DocOp`
  (`ts_ms, db, table, op, doc_id, principal=owner, source`) is committed
  IN the write's transaction on the mutate/scheduled/workflow paths (ENH-047,
  see the tap table above) — so the audit trail inherits the op-feed's "every
  durable write publishes here" guarantee AND atomicity with the write; the
  ttl/migrate/merge arms write best-effort post-commit. `bootstrap` creates
  the table on every deployment, because a purge records its rows there even
  with auditing off (RT-560); nothing else does then, and
  `GET /admin/audit?db=&limit=&offset=` reads it (empty when disabled).
  `RTDB_AUDIT_LOG_RETENTION_DAYS` (default 0, keep forever) starts an hourly
  server-wide sweep from `main` (`audit::sweep_expired`): batched deletes with
  `SKIP LOCKED`, walking the `(db, ts_ms)` index one `db` at a time, so it needs
  no new index and every replica may run it.
- **Webhook/event delivery**: when `RTDB_WEBHOOKS_ENABLED` (boot, default off)
  is set, one `rtdb.webhook_deliveries` (outbox) row
  per matching `DocOp` (per `rtdb.webhooks` row filtered by db/table/events)
  is committed IN the write's transaction on the mutate/scheduled/workflow
  paths (ENH-047; the other arms best-effort post-commit), and a boot worker
  drains the outbox via reqwest POSTs with exponential
  backoff (at-least-once); admin CRUD at `/admin/db/{db}/webhooks`.
  A request error, any 5xx, 408 or 429 gets 20 attempts (the last about 64
  minutes after the first); any other non-2xx answer, and a payload that cannot be
  encoded, gets 6. Later events of the same webhook wait behind a retrying row.
  Deliveries connect directly and ignore proxy variables, so the connect-time
  address check always runs.
  Deliveries to different webhooks run concurrently (one task per webhook, up
  to 32 at a time) while one webhook's rows stay in order. A webhook with
  `enabled=false` is skipped, so its queued rows stay pending until it is
  re-enabled. Each POST carries `X-Rtdb-Delivery-Id` (the outbox row id),
  stable across retries, as the receiver's dedupe key. The payload's `owner` is
  the acting user, as in the op feed and the audit log, not the row's
  `ownerField` value: a receiver that needs the row owner reads the document.
  Delivery re-applies the
  URL policy, so with `RTDB_WEBHOOK_ALLOW_HTTP=false` an existing http or
  private-IP webhook fails with "delivery blocked" instead of being called.

### Admin CSRF

Dashboard admin requests authenticate with an HttpOnly session cookie, so
mutating admin routes need a CSRF defense: a readable `rtdb-admin-csrf` cookie
whose value the dashboard echoes back in the `X-Rtdb-Csrf` header
(double-submit). `admin_csrf_guard` requires the match on mutating methods.
Bearer-token callers (CLI, automation, machine clients) send no cookie at all,
so the defense does not apply to them and they are not asked for a nonce.

`require_admin_mw` also **self-heals** a session that predates the CSRF
deployment: a browser holding a valid session cookie but no `rtdb-admin-csrf`
cookie is issued one on its next request rather than being logged out.
`/admin/login`, `/admin/logout`, and `/admin/stream` are exempt — the first two
mint or clear credentials, and the stream's WS upgrade authenticates inline.

### Admin document access

`admin/docs.rs`, `ws.rs`: a dashboard admin reads/writes documents across
every database via `POST /admin/db/{db}/query|mutate` (`owner=None`,
bypassing per-row `ownerField`) and over `/sync`, where an admin (`is_admin`
at the handshake) bypasses the per-db `authorize` and subscribes/mutates with
`owner=None`. Machine tokens and non-admins are unchanged;
`auth::authorize`/`owner_of` are untouched.

The admin-only `RTDB_MAX_AFFECTED_DOCS` (boot `Config`, default 100)
guardrail rejects an over-cap mutation before the committer — an
over-cap write never becomes durable. The bound is worst-case affected
documents (`worst_case_affected`), not raw step count: per-id steps
(`Insert`/`Patch`/`Replace`/`Delete`/`Undelete`/`Upsert`) count 1 doc each,
control-flow steps (`Schedule`/`CancelSchedule`/`StartWorkflow`/`CancelWorkflow`)
count 0, and each predicate-driven `PatchByQuery`/`DeleteByQuery` step counts up to
its `limit` (default and ceiling `MAX_BY_QUERY_ROWS = 1000`). An over-budget
transaction rejects with `BadRequest` before reaching the committer turn. The admin query
route also accepts `includeDeleted: true` (an internal `execute_query` param, NOT a wire
`Query` field) so an operator can see soft-deleted rows.

## Backups and restore

`backup.rs`, `admin/backups.rs`. ARC-002: `POST /admin/import-db` requires an
**empty** target database — a non-empty target is rejected up front with
`CONFLICT` (`admin/dbs.rs::import_db` checks before any write), because an
import replays documents with their original ids and could otherwise collide
with or silently overwrite live rows. Clone-db and backup restore already
target fresh databases, so they are unaffected. The manual `POST /admin/backup` trigger
spawns one `pg_dump` **outside the committer** (a read — same as the cron
task) and is gated by an `AppState` `backup_running` flag (a second call while
running → 409). `POST /admin/restore` restores a dump into a **fresh
`rtdb_restored_<stamp>` Postgres DB** via `createdb` + `pg_restore
--no-owner --no-privileges` — the database the server runs on is never touched,
so the single-writer invariant is preserved and there are no locks/races. After a
cutover the server runs on an `rtdb_restored_` database, so a target equal to the
database in `RTDB_DATABASE_URL` answers `409` before any subprocess runs. The
restore runs in its own task, so a client disconnect does not cut it short. A
server stop does: the restore is cancelled with the other background tasks, its
`pg_restore` child is killed and the target it made is dropped (`restore
interrupted by shutdown; target dropped`). Only the `restore completed` log line
proves a finished restore; a crash or a `kill -9` leaves the target as it was
until the next restore of the same dump replaces it. Any other existing
target of the same name is pre-dropped, so retrying the same dump is an idempotent
drop-and-recreate; when the drop cannot run (a connection still open on the
target), the route 409s naming the manual recovery step.
`GET|DELETE /admin/backups/{name}` download/delete a dump; all name-bearing
routes pass `backup::validate_dump_name` (path-traversal guard). Restore
requires a typed `confirm == name`. **`CREATEDB` privilege** is required on
the DB role (new — the server previously only ran `CREATE SCHEMA`/
`CREATE EXTENSION`). Credentials travel via `PG*` env, never argv.

The dump carries the source deployment's `rtdb_config` hot-config row, which
would override the target's env on every boot. Restore therefore replaces the
restored database's `rtdb_config` row with the live database's row, or removes
it when the live database has none, so a restored deployment keeps its own hot
config (`deploy/README.md` has the operator-facing text).

## Hot config and dynamic CORS

`config/` (hot config defined in `config/hot.rs`, constructed into `AppState` by `state.rs`). Ten settings — `allowed_origins`, `session_ttl_days`,
`max_file_size`, `idempotency_ttl_ms`, `change_log_max_rows`, the two HTTP rate-limit ceilings
(`per_token_rpm`/`per_db_rpm`), plus the three ENH-011 quota caps
(`maxTablesPerDb`/`maxStorageBytesPerDb`/`maxSubsPerDb`) — are
runtime-mutable, held on `AppState` as `Arc<ArcSwap<HotConfig>>` and
persisted in a single-row
`rtdb_config` table. Boot seeds from env when no row exists; a malformed row
warns and falls back to env rather than blocking startup. The env seed itself
is held to boot-knob rules — an unparseable knob, or a value the PATCH handler
would reject, fails startup naming the variable (RT-021) — and when a row is
overlaid on it, boot logs a WARN per env knob the row overrides (IMP-003), and `/healthz` lists the same names in `hot_overridden`. A
Postgres credential rejection at boot (SQLSTATE `28P01`/`28000`) exits with a message naming
`RTDB_DATABASE_URL` rather than the raw driver text (`db/connect.rs`).
Every consumer
reads `state.runtime.hot.load()` (the committer reads `idempotency_ttl_ms` live at
mutate-dedup time via the same shared `Arc`); `PATCH /admin/config` validates
+ persists + swaps live (no restart). Under `RTDB_MULTI_INSTANCE` the patch
path additionally single-flights on `runtime.config_lock`, re-reads the
authoritative persisted row while holding it, and publishes the `rtdb_config`
NOTIFY channel; a sibling listener reloads the row into the local `ArcSwap`
on every notification and every listener (re)connect (ARC-201), retrying a
reload that fails until it succeeds — so a patch on one replica converges the
others without restart, and a sequenced patch chain never reverts an earlier
patch (two replicas patching in the same instant remains a documented
residual: the reload happens at lock-acquire, not under a cross-replica CAS).
Every cross-replica listener (write-set, config, schema, op-feed, presence,
forward) runs on one driver, `notify::run_pg_listener`, which polls
`PgListener::try_recv` with eager reconnect switched off: sqlx 0.9's `recv`
reconnects on its own without reporting the loss, and only a reported loss
brings the loop back round to run the listener's `on_connect(reconnected)`
step. Each listener supplies only that step and its notification handler: the
write-set listener re-fans-out its subscriptions, the config listener reloads
the hot row, the schema listener drops the whole `SchemaCache` (which also
carries a 300 s TTL as a backstop), and the op-feed, presence and forward
listeners only log, because their loss is bounded elsewhere or best-effort.
A `LISTEN` connection quiet for 15 s is probed with `SELECT 1` (5 s timeout), so
one that goes silent without a close is noticed within about 20 s and
reconnected.
`rtdb_listener_reconnects_total{listener}` counts reconnects per listener and
`rtdb_listener_connected{listener}` reports whether each holds a live connection
(see Degradation watchdogs). The `CorsLayer` is built once but its
origin check is an `AllowOrigin::predicate` that re-reads live
`allowed_origins` per request. `GET /admin/config` is structurally redacted —
`admin_key`, OAuth secrets, and `database_url` are configured-bools, never
values.

## Static SPA hosting

`lib.rs`. When `RTDB_STATIC_DIR` (boot `Config`, `Option<String>`) is set and
the dir exists, a `tower-http` `ServeDir` (with a `ServeFile` `index.html`
SPA fallback) is mounted as the router's **last** `fallback_service` — it only
handles paths no registered route matches, so it can never shadow `/healthz`,
`/privacy`, `/metrics`, `/api/*`, `/admin/*`, `/sync`, or `/auth/*`
(`/metrics` is content-negotiated: a browser `Accept: text/html` is served the
SPA `index.html`, any other client gets the admin-gated Prometheus text
exposition — SEC-205 scopes the export (it carries `rtdb_build_info`) like
`/admin/metrics` — see `prometheus_metrics_handler`). Unset/empty/non-existent
dir ⇒ API-only.

Whether a path belongs to an API namespace (`/api`, `/admin`, `/auth`,
`/share`, `/storage/`) is decided on a normalized form: percent-decoded once,
lowercased, with empty and dot segments resolved, so `/API/query`,
`/api%2fquery`, `//api/query` and `/x/../api/query` get the JSON `NOT_FOUND`
rather than the SPA. The static service only reads, so any method other than
GET and HEAD on a non-API path answers the JSON `METHOD_NOT_ALLOWED` envelope
with `Allow: GET, HEAD`.

A `from_fn` middleware sets `Cache-Control` from the response and wraps only
the `ServeDir`, never the API routes: `text/html` responses (so a new deploy's
index.html is always fetched), `/version.json` and any non-success response
are `no-cache`, and every other successful asset is `immutable`. Same-origin ⇒ the dashboard needs no `allowed_origins` entry. In the
docker deploy the SPA is **baked into the image** (the `dashboard` build stage
in `Dockerfile` runs the bun/vite build and copies `dist/` to
`/app/dashboard-dist`, which `RTDB_STATIC_DIR` points at) — so a frontend
change ships like any server change, through an image rebuild and a
server container recreate (CD image deploy, or `make deploy`'s on-host
`BUILDX_BUILDER=par-rt-db-builder docker compose up -d --build`); it is not
a live-mounted volume.

The dashboard build also writes a `version.json` next to `index.html`
(`dashboard/vite.config.ts`). Its version is the UTC build stamp alone (for example
`20270101T022332Z`). `version.json` and the bundle are served without a
credential and the exact build commit is admin-only (`/healthz`, `/metrics`), so
the `dashboard` stage does not receive the `RTDB_BUILD_COMMIT` build arg. The
stamp only has to change between deploys. In production builds the
console fetches `/version.json` once at startup and every five minutes, and on
a mismatch shows a dismissible "New version available · Reload" chip
(`dashboard/src/lib/versionWatch.ts`). `version.json` is
served `no-cache` by the cache middleware, and the check still fetches it with
`cache: "no-store"` and a `?t=` stamp.

## Performance characteristics

**Capacity boundary: one serialized write budget per database.** The measured
~149 commits/s below is a per-db sustained number, not a fleet-wide ceiling.
Different databases have independent committers and scale across databases
(and across lease owners under multi-instance), but adding replicas does not
increase one hot database's write budget. See the deploy runbook's
[capacity-planning section](../deploy/README.md#capacity-planning-the-per-database-write-budget)
for the operational budget and bulk-maintenance guidance.

ENH-033 added a two-layer benchmark harness: criterion micro-benchmarks over
the pure hot paths (`server/benches/`, `rust-client/benches/`, run via
`make bench-micro`) and a black-box load script (`scripts/bench/load.ts`, run
via `make bench`) that drives real running servers over HTTP + WS. See
[CONTRIBUTING.md's Benchmarks section](../CONTRIBUTING.md#benchmarks) for how
to run either.

The numbers below are quoted from `bench/baseline.json`, the median of 3
real runs captured 2026-08-25 against the live deployed instance
(`RTDB_BUILD_COMMIT=3ab8b13`), run directly on the deploy host against
`127.0.0.1:8300` (no Cloudflare tunnel) with the `bench` database reset to
empty before the series. Scenario (c) is not represented — the production
deploy is a single instance, so multi-instance forward/takeover has no real
number here; a two-instance `make bench-baseline` run on a dev machine would
be needed to capture it. The three runs were not independent trials: the
`bench` database was reused and grew across them (writes from run 1 were
still present for run 2, and so on), so scenario (d)'s turn-hold-time and the
subscription rerun counts trend upward run over run — the median partly
absorbs that, but a future baseline recapture should reset the database
before each run it wants to be comparable, not just once before the series:

| Scenario | Metric | Baseline value (median of 3) |
| --- | --- | --- |
| (a) sustained writes, 8 writers / 30s | commits/s | 149.1 |
| (a) sustained writes | commit latency p50 / p99 | 42.9 ms / 169.1 ms |
| (b) subscription fan-out, 8 subscribers | write-to-update latency p50 / p99 | 14.1 ms / 84.2 ms |
| (d) bulk `deleteByQuery`, 5k rows, 100 subscribers | turn hold time | 3418.6 ms |
| (d) subscription rerun ratio | reruns / (reruns + skips) | 0.84 |

The scenario (d) numbers were the most actionable finding here: a 3.4s
committer-turn hold on one bulk delete blocks every other write to that
database for the same window (single-writer committer, see above), and an
0.84 rerun ratio means most of the 100 subscriptions paid the full rerun
path rather than an indexed/ordered skip. This was filed as ARC-006's
`pg_notify`-per-op hotspot, but that specific op-feed NOTIFY fan-out
(`notify::publish_ops`, `committer/taps.rs`) was already spawned off the
turn — the actual cost was `subs::fan_out_inner` awaiting each affected
subscription's re-run query **sequentially**, one Postgres round-trip at a
time (ENH-034). Fixed by restructuring `fan_out_inner` into decide/execute/
apply passes, running the independent re-runs concurrently via
`buffer_unordered` bounded at `FAN_OUT_CONCURRENCY` (16, well under
`RTDB_POOL_MAX_CONNECTIONS`'s default of 75). A same-machine A/B bench
(scenario a+d, 3 trials each) measured turn-hold p50 dropping from ~2050ms
to ~1500ms (~27%) with no regression to scenario a's commit throughput.

A regression beyond 15% on any metric (latency up, throughput down) is
checked manually with `scripts/bench/compare.ts` — no CI job runs benchmarks
(GitHub-hosted runners are noisy shared hardware, not comparable run to run).
Runs happen only from the operator's dev machine or the deploy host (the deploy
host, run there against `127.0.0.1:8300` to skip the tunnel) — see
[CONTRIBUTING.md's Benchmarks section](../CONTRIBUTING.md#benchmarks).

**ARC-005 background bulk delete.** The remedy for the scenario-(d) finding
itself: `POST /api/bulk/delete` splits a large delete across committer turns
so no single turn monopolizes the write budget. The first turn freezes the
filter's matching ids (read-only, per-row auth of the submitting caller, cap
100k); a per-op driver feeds 500-row slices (`BULK_DELETE_CHUNK_ROWS`) to the
`RunBulkDeleteChunk` committer arm, so each turn's hold is bounded to roughly
a 500-row cascade plus its subscription re-runs, and interactive writes
interleave between chunk turns. Measured on the development host with 100
subscribers (2026-11-12): the 5k-row `deleteByQuery` transaction the audit
profiled holds the turn a median 882.6ms (post-ENH-034; the documented
3418.6ms baseline predates it), while the bulk path's per-chunk holds stay an
order of magnitude under that. Measured at the bulk-path tip (scenario e,
same host, 3 trials, 2026-11-12): the full 5k-row op completes in a median
1172.1ms of wall time (~33% over the single-turn shape — the price of
splitting), while interactive writes submitted during the op complete at
p50 ≈ 80ms / p99 ≈ 131ms — the write that lands mid-delete no longer waits
out the whole delete — and subscribers receive ~2 pushes per chunk
(21 total across the op) instead of one end-of-turn flood. (Bench-script
note, inherited from scenario d: rows are tagged with `Date.now() * 1e6`
seeds, which exceed JS's safe-integer range, so ~2% of seeds round outside
the delete filter's window — both paths lose the same ~115 rows, so the
comparison is unaffected.)

### Degradation watchdogs

Two background monitors, plus a listener-health rule evaluated on each `/healthz`
request, turn a stall into a signal an operator can alert on.
All only **detect**: nothing sheds load, closes connections, or restarts the
process. Shedding stays a separate decision pending a confirmed capture window
(see [`FLAP_CAPTURE.md`](FLAP_CAPTURE.md)).

| Watchdog | Module | Rule | `/healthz` `degraded_reason` |
| --- | --- | --- | --- |
| Committer queue-wait | `watchdog.rs` | Samples the committer queue gauges every 10s. Six consecutive samples (60s) with queue-wait p99 at or above 5s set the flag. | `committer_queue_sustained_wait` |
| Pool probe | `pool_watch.rs` | Once a second, a bounded acquire plus `SELECT 1` through the main pool. Three consecutive probes that wait 2s or longer, or fail, set the flag. | `pool_stalled` |
| Listener health (multi-instance only) | `health.rs`, state kept by `notify::run_pg_listener` | The shared LISTEN driver records each loop's connected flag and the time of its last change. A loop disconnected for longer than `RTDB_LISTENER_DOWN_DEGRADED_MS` (default 30000) trips the rule on the next `/healthz` request. | `listener_disconnected` |

The pool probe is bounded at 5s, so it holds at most one pool slot for at most
five seconds and cannot exhaust the pool it is measuring. It also WARN-logs every
probe slower than 1s, which leaves a trace in the container logs for a stall that
would otherwise log nothing. Only probes of 2s or longer, or failed probes, count
toward the flag. Each flag clears on the first sample or probe that no longer
meets its rule.

`/healthz` stays HTTP 200 and `status: "ok"` while a watchdog flag is set. Only an
unreachable Postgres returns 503. The route doubles as the container
healthcheck and the liveness probe, and a restart would not cure a stalled
Postgres or a deep committer backlog, so tying the status code to a flag would
turn a degraded-but-serving process into a restart loop. Consumers read
`degraded_reason` (the primary reason, pool stall first because a Postgres I/O
stall trips the pool flag before the committer backlog builds), the
`degraded_reasons` array (every tripped reason), `pool_probe_wait_us`,
`committer_queue_wait_p99_us` and `committer_queue_depth`. These fields are
additive: new reasons arrive as new values, never by reshaping the body.

`/healthz` also carries `hot_overridden`, the `RTDB_*` names of hot knobs that are set in env but
not in effect because the persisted `rtdb_config` row pins a different value. It reuses
`overridden_env_knobs`, the detection behind the boot WARN (IMP-003), so the two cannot
disagree, and carries names only because the route is unauthenticated and some env values are
secrets. The field is omitted when no knob is overridden.

Under `RTDB_MULTI_INSTANCE=true`, `/healthz` also carries a `listeners` map keyed by
loop (`write_set`, `config`, `schema`, `op_feed`, `presence`, `forward`) with
`connected`, `since_ms` (unix milliseconds of the last change) and `reconnects`. A
loop appears once its task starts and counts as disconnected until its first
successful `LISTEN`, so a listener that never connects trips the rule too. A
single-instance deploy runs no listener, so the field is omitted and the body is
unchanged. Unlike the two monitors, this rule has no background task and no
flag: it reads the driver's state on demand, so it clears the moment the loop
reconnects. The scrape carries `rtdb_listener_connected{listener}` and
`rtdb_listener_reconnects_total{listener}`; `rtdb_notify_write_set_reconnects_total`
remains for one release as a deprecated alias of the write-set series.

Metrics on the `/metrics` scrape: `rtdb_committer_degraded`,
`rtdb_committer_degraded_transitions_total`, `rtdb_pool_probe_wait_us`,
`rtdb_pool_probe_slow_total`, `rtdb_pool_probe_failures_total`,
`rtdb_pool_stalled` and `rtdb_pool_stalled_transitions_total`. Alert guidance and
the Postgres checkpoint tuning that accompanies the pool watchdog are in the
[Monitoring section of the deploy runbook](../deploy/README.md#monitoring).
