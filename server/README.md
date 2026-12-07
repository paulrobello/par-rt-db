# rtdb-server

The **par-rt-db** realtime document database server — a self-hosted,
Convex-inspired document DB in Rust (axum/tokio + Postgres 17). Clients send a
declarative JSON DSL (typed queries and atomic multi-step transactions) over
WebSocket (`/sync`) or one-shot HTTP; the server executes them and pushes live
query updates on change. One instance hosts many named databases. There is no
embedded JS runtime and no per-app server code — this one generic binary serves
every app.

This directory holds the `rtdb-server` binary. Six client SDKs live
alongside it: [`../ts-client/`](../ts-client) (browser/Node),
[`../rust-client/`](../rust-client) (Rust),
[`../python-client/`](../python-client) (Python — wire + DSL + sync HTTP/admin/storage
+ reactive WS, all shipped), [`../swift-client/`](../swift-client)
(`ParRtDbClient`/`ParRtDbUI`, Darwin-only),
[`../go-client/`](../go-client) (Go), and
[`../kotlin-client/`](../kotlin-client) (Kotlin/JVM + Android). An operator dashboard SPA
([`../dashboard/`](../dashboard)) is served same-origin by the server when
`RTDB_STATIC_DIR` is set, and the [`../cli/`](../cli) package wraps
`par-rt-db-client` as the `rtdb` operator/CI binary. A [`../core/`](../core)
crate holds the wire vocabulary shared by the server and the Rust client, so a
drift between them is a compile error rather than a wire-corpus failure. See
the
[root README](../README.md) for the project overview and
[`../CLAUDE.md`](../CLAUDE.md) for contributor guidance. The protocol and
semantics are defined by the root README, [`../FEATURE_MATRIX.md`](../FEATURE_MATRIX.md),
and the [`../wire-corpus/`](../wire-corpus/README.md) semantics corpus; the
[2026-07-21 design spec](../docs/superpowers/specs/2026-07-21-par-rt-db-design.md)
is a historical record of the original design.

## Stack

- **axum 0.8** + **tokio** — HTTP and WebSocket transports, graceful shutdown.
- **sqlx 0.8** + **Postgres 17** — storage: one typed column per indexed field,
  documents stored as `doc jsonb` (system fields merged in at read time).
- **tracing** — structured logs.
- Auth: multi-provider OAuth trait (`auth/provider/`) — six providers ship
  behind it: GitHub (`auth/github.rs`), Google (`auth/google.rs`),
  GitLab (`auth/gitlab.rs`), Microsoft / Entra ID v2 (`auth/microsoft.rs`),
  Apple (`auth/apple.rs`, ES256 JWT `client_secret` + `response_mode=form_post`),
  and a generic OIDC provider (`auth/oidc.rs`). Cross-provider same-email logins
  link to one user by email (Apple additionally keys on its stable `sub`); a
  per-database email allowlist gates database access; the admin key is compared
  constant-time. Login-CSRF is defended by the `rtdb-oauth-csrf` double-submit
  cookie (`RTDB_OAUTH_LOGIN_CSRF=false` to disable). See
  [`../docs/OAUTH_SETUP.md`](../docs/OAUTH_SETUP.md) and FEATURE_MATRIX #14.
- Per-row authorization (FEATURE_MATRIX #20): a table may declare any of three
  opt-in rules — `ownerField` (owner-only), `collaboratorsField` (owner OR
  collaborator), and `authorize` (a general `FilterExpr` predicate over doc
  fields plus `$user`/`$email` principal markers). Enforced server-side on
  query, mutate, and subscription re-run; machine tokens and scheduled jobs
  bypass per-row rules. See
  [`../docs/superpowers/specs/2026-08-02-per-row-auth-predicate-dsl-design.md`](../docs/superpowers/specs/2026-08-02-per-row-auth-predicate-dsl-design.md).
- Field-level default values (FEATURE_MATRIX #32): a table may declare
  `defaults`, a map of field name → literal JSON value (additive wire key,
  omitted when empty). Push-validated (key must be a declared field, value
  non-null and type-correct) and stamped onto a **new** document that omits
  the key — insert / replace / upsert-insert only; `patch` never re-applies,
  and the ttl / owner / authorize stamps win over a defaults entry on the same
  field. Migrate maintains the map (`renameField` re-keys; `dropField` /
  `changeType` drop the entry). See
  [`../docs/superpowers/specs/2026-08-16-field-defaults-design.md`](../docs/superpowers/specs/2026-08-16-field-defaults-design.md).
- Computed fields (FEATURE_MATRIX #39, ENH-028): a table may declare
  `computed`, a map of field name → typed `ValueExpr` (additive wire key,
  omitted when empty; the closed grammar lives in `src/value_expr.rs` — the
  same one migrate `evalExpr` uses). The server re-derives every entry on
  **every write** (insert / patch / replace / upsert both branches /
  `patchByQuery` / cascade setNull, plus the anon→real merge restamp) into both the doc body and
  the typed column, so computed fields are indexable; a client-supplied value
  never survives (dropped before validation), a `null` result leaves the key
  absent, `Now()` is epoch-ms, and a runtime evaluation error fails the whole
  write atomically (`BAD_REQUEST` naming the field). Push-time validation in
  `schema/computed.rs::validate_computed` (declared non-stamped keys; declared,
  non-computed references; no `$user`/`$email` markers in `Case` `when` filters;
  static result kind acceptable to the field type; no computed field referenced
  by the table's `authorize` predicate). Push/restore backfill re-derives
  existing rows when entries are added or changed (no `_version` bump), and
  removing an entry leaves stored values as ordinary client-writable fields.
  Migrate: `renameField` rewrites the expression and re-stamps, `dropField` on
  a referenced field is rejected, and `evalExpr`/`setDefault`/`changeType`
  rewrites feeding a computed input re-stamp dependents in the same migrate.
  Integration tests in `tests/computed_test.rs`; corpus cases
  `wire-corpus/semantics/computed-*.json`.
- Cascade delete + soft delete (FEATURE_MATRIX #33): an `id` field may
  declare `onDelete: cascade|restrict|setNull` (top-level or one `optional`
  deep) and a table may declare `softDelete`. Enforced in the app layer
  inside `execute_txn` (`delete_row_cascade`) — deliberately not SQL FKs, so
  every cascaded/stamped/nulled row records its own `DocOp`/`WriteSet` entry
  and subscriptions/op-feed/audit/webhooks fire per row. `Delete` on a
  `softDelete` table stamps `deleted_at` instead of removing the row; reads
  filter soft-deleted docs on every terminal (incl. `get`/search/vector),
  unique indexes exclude soft-deleted rows, and an `undelete` step restores
  (idempotent). One shared per-initiating-step budget (`MAX_CASCADE_ROWS`,
  10_000) turns an over-budget cascade into a rolled-back `CONFLICT`; the
  TTL reaper always hard-deletes. The admin query route accepts
  `includeDeleted: true` to see soft-deleted rows. See
  [`../docs/superpowers/specs/2026-08-16-cascade-delete-soft-delete-design.md`](../docs/superpowers/specs/2026-08-16-cascade-delete-soft-delete-design.md).

## Layout

Paths below are relative to `server/src/` (this directory's `src/`).

| Area | Files |
| --- | --- |
| Correctness core (serialized writes + subscription fan-out) | `src/committer/` (`mod.rs` — lease + dispatch; `lease.rs`, `forwarding.rs`, `supervisor.rs`, `taps.rs`; `arms/` — one file per committer request arm: `mutate.rs`, `subscribe.rs`, `scheduled.rs`, `workflow.rs`, `reaper.rs`, `migrate.rs`, `schema.rs`, `merge.rs`), `src/subs/` (`mod.rs`, `decide.rs`, `liveness.rs`, `read_set.rs`) |
| Cross-replica write forwarding (ENH-022 Stage 4c) | `src/forward.rs` (spools a non-owner write into the `rtdb_auth.forward_queue` table when the local replica doesn't hold the write lease; `src/db/` owns the table DDL) |
| Scheduled / cron transactions | `src/scheduler.rs` (+ the `RunScheduled` arm in `src/committer/arms/scheduled.rs`) |
| Durable declarative workflows (FM-29) | `src/workflows.rs` (+ the `RunWorkflowAdvance` arm in `src/committer/arms/workflow_advance.rs`; scheduler polls both tables) |
| TTL reaper | `src/reaper.rs` (+ the `RunReaper` arm in `src/committer/arms/reaper.rs`) |
| Schema migration (destructive transforms) | `src/migrate/` (+ the `RunMigrate` arm in `src/committer/arms/migrate.rs`) |
| Schema change history + restore | `src/schema_history.rs`, `src/schema_diff.rs` (+ the `RunRestoreSchema` arm in `src/committer/arms/schema.rs`) |
| File storage (blobs) | `src/storage.rs` (+ the storage routes in `src/http_api/storage.rs`) |
| On-the-fly image transforms (ENH-014) | `src/image_transform.rs` (read-time, both serve routes; `moka` cache + decode semaphore + pixel cap; `RTDB_IMAGE_*` knobs) |
| Per-database resource quotas (ENH-011) | `src/quota.rs` (three global caps on `HotConfig`; tables/subs/storage enforcement; `QUOTA_EXCEEDED` 507) |
| Realtime presence (ENH-015) | `src/presence/` (in-memory, connection-bound, not committer-bound; `RTDB_PRESENCE_*` knobs) |
| Audit log (when `RTDB_AUDIT_LOG_ENABLED=true`) | `src/audit.rs` (best-effort row per `DocOp` at the committer tap sites) |
| Webhook outbox (when `RTDB_WEBHOOKS_ENABLED=true`) | `src/webhook.rs` (per-`DocOp` outbox row drained by a boot worker; at-least-once) |
| Backup lifecycle (when `RTDB_BACKUP_ENABLED=true`) | `src/backup.rs` (manual `pg_dump` trigger + dump list/download/delete; `pg_restore --no-owner --no-privileges` into a fresh `rtdb_restored_<stamp>` DB) |
| Rate limiter (per-token + per-db fixed window) | `src/rate_limit.rs` (`RTDB_RATE_LIMIT_PER_TOKEN_RPM` / `RTDB_RATE_LIMIT_PER_DB_RPM`, 0 = off; hot-configurable via `PATCH /admin/config` — `perTokenRpm`/`perDbRpm` — the per-IP guards stay boot-pinned) |
| OpenTelemetry / OTLP tracing (ENH-018, opt-in) | `src/tracing_setup.rs` (subscriber init + `OtelGuard` flush); span instrumentation in `src/committer/`/`src/subs/`/`src/query/`/`src/txn/`. The `otel` cargo feature (default off) gates the deps + subscriber; `RTDB_OTEL_ENABLED` (default false) gates it at runtime. `committer.mutate` carries `queue_wait_ms`. |
| Query introspection (ENH-019) | `POST /admin/db/{db}/explain` (re-compiles a Query JSON via `compile_query`, returns `{sql, params, terminal, warnings}` — no rows) and `GET /admin/slow-queries` (bounded ring of queries that exceeded `RTDB_SLOW_QUERY_MS`). Ring + `SlowQueryRecord` in `src/metrics/`; slow-query recording in `src/http_api/data.rs`; explain + list endpoints in `src/admin/observability.rs`. `RTDB_SLOW_QUERY_MS=0` (default) disables; `RTDB_SLOW_QUERY_LOG_PARAMS=false` (default) keeps document content out of the log. |
| Mutation-log dedup (idempotency) | `src/mutation_log.rs` |
| Op feed (in-memory ring + `/admin/stream`) | `src/op_feed.rs` |
| Snapshot export/import | `src/snapshot.rs` |
| Metrics | `src/metrics/` |
| Composition root | `src/state.rs` (ordered builders that assemble `AppState` from the pool, `Config` and `HotConfig`) |
| Background bulk delete (ARC-005) | `src/bulk/` (op registry and chunk vocabulary; the `RunBulkDeleteChunk` arm in `src/committer/arms/bulk.rs`; routes in `src/http_api/bulk.rs`) |
| Durable change-feed WebSocket push | `src/ws_feed.rs` (`feedSubscribe` reads the durable `changes` log, using the op-feed only as a wake-up) |
| Schema-DDL admission gate | `src/schema_gate.rs` (bounds concurrent schema-DDL passes and serializes them against `pg_dump` backups) |
| OpenAPI description | `src/openapi.rs` (hand-maintained OpenAPI 3.1 document served at `GET /openapi.json`) |
| Hot config + dynamic CORS | `src/config/` (hot row in `src/config/hot.rs`; `Arc<ArcSwap<HotConfig>>` on `AppState`) |
| Health | `src/health.rs` |
| Committer write-path watchdog | `src/watchdog.rs` (samples queue-wait p99 every 10s; six high samples flip `degraded_reason: committer_queue_sustained_wait` on `/healthz`; detection only) |
| Pool-stall watchdog | `src/pool_watch.rs` (1s bounded acquire + `SELECT 1` probe; three stall-grade probes flip `degraded_reason: pool_stalled`; detection only) |
| Schema model + validation | `src/schema/` |
| Computed-field expression grammar + evaluation (ENH-028) | `src/value_expr.rs` (shared by push validation, the write-path stamp in `src/txn/`, push/restore backfill, and migrate re-stamps in `src/migrate/`) |
| Schema → Postgres DDL | `src/ddl.rs` |
| Write / read paths | `src/txn/` (`mod.rs`, `row_ops.rs`, `stamp.rs`, `auth.rs`, `steps.rs`, `cascade.rs`), `src/query/` (`mod.rs` compile + dispatch, `filter.rs`, `terminals.rs`, `search.rs`, `row_auth.rs`) |
| Pagination (cursor keyset) | `src/pagination.rs` |
| Wire messages + query/txn DSL types | `src/protocol.rs`, `src/dsl.rs` (pure wire/DSL types shared by protocol/txn/query — zero SQL) |
| Error envelope | `src/error.rs` |
| Transports | `src/ws.rs` (reactive), `src/http_api/` (one-shot — `mod.rs` router, `data.rs`, `bulk.rs`, `schedule.rs`, `workflow.rs`, `changes.rs`, `storage.rs`, `share.rs`) |
| Durable change feed (FM-27) | `src/change_log.rs` (per-db op log behind `GET /api/db/{db}/changes`; retention via the `change_log_max_rows` hot setting) |
| Graceful shutdown | `src/shutdown.rs` (bounded drain race, `RTDB_SHUTDOWN_DRAIN_MS`) |
| Admin control plane | `src/admin/` — `mod.rs` (shared core + assembled router) + fourteen per-domain submodules (`login`, `dbs`, `schema_ops`, `tokens`, `docs`, `schedules`, `storage_ops`, `webhooks`, `backups`, `settings`, `observability`, `sessions`, `merge`, `workflows`); all `/admin/*` routes + `/admin/stream` WS. `sessions` is the active-session management surface (`GET/DELETE /admin/sessions`, per-user + per-token-hash revocation; revocation takes effect on the next op over an already-open connection). |
| Signed, time-limited storage URLs (ENH-017) | `src/signed_url.rs` (HMAC over `admin_key`, `?exp=&sig=` verified on `GET /storage/{id}`) |
| Database bootstrap + admin SQL | `src/db/` (create/drop database, `storage_index`, the `rtdb_auth` schema) |
| Cross-replica fan-out (ENH-022) | `src/notify.rs` (`pg_notify` on the `rtdb_ops` channel; per-process LISTEN mirrors peer replicas into the local op-feed ring) |
| Privacy policy | `src/privacy.rs` (serves `GET /privacy` from `src/static/privacy.html`, the only file `src/static/` holds) |
| Static SPA serving | `src/lib.rs` (`ServeDir`/`ServeFile` mounted as the router's last-resort fallback, reading `RTDB_STATIC_DIR`; hashed assets get an immutable `Cache-Control`, `index.html` gets `no-cache`) |
| Auth (six OAuth providers + sessions + machine tokens + anonymous) | `src/auth/` — `mod.rs`, `provider/` (trait + dispatcher + route arms), `github.rs`, `google.rs`, `gitlab.rs`, `microsoft.rs` (Entra ID/Azure AD v2), `apple.rs` (ES256 JWT `client_secret` + `form_post`), `oidc.rs` (generic), `session.rs`, `tokens.rs`, `cookie.rs`, `jwks.rs` (JWKS fetch/cache for OIDC discovery). Anonymous auth (`POST /auth/anonymous`, gated `RTDB_AUTH_ANONYMOUS_ENABLED` default off) mints an ephemeral `Principal::User` (`anonymous = true`, `email = None`) that bypasses the per-db allowlist via its boot gate and owns its own documents via per-row `ownerField`. On a later OAuth sign-in, the anon footprint is merged into the real account (`src/merge.rs` — doc restamps in the committer, storage owner swap, session re-point, guarded anon-row delete); `POST /admin/merge-users` is the operator escape hatch. |

The read path compiles a db-side `filter()` predicate DSL to SQL, a full-text
`search` query terminal backed by a generated tsvector column + GIN index,
ranked by `ts_rank`, and a `vectorSearch` terminal backed by pgvector — a
write-maintained `vector(N)` column with an HNSW index using the declared
metric's opclass (`vector_cosine_ops` for cosine (default), `vector_l2_ops` for
L2, `vector_ip_ops` for inner-product), ranked by that metric's distance
operator and carrying an optional full `FilterExpr` (the same predicate DSL
`.filter()` accepts). Embeddings are client-supplied (no server-side
generation); the Postgres image is `pgvector/pgvector:pg17`. The `search`
terminal also takes an optional `mode: "trgm"` (FM-30): substring/autocomplete
matching via `pg_trgm` — case-insensitive `ILIKE '%q%'` over the index's text
fields, ranked by `similarity()`, composing with `filter` and `take`. A
search index carries its GIN trigram index (`tg_<table>_<index>`) beside its
tsvector GIN only when the schema declares `trgm: true` on that index —
opt-in per index, create-time-only; an index that omits the flag pays no
extra storage, and `mode: "trgm"` against it is a `BAD_REQUEST` naming the
missing declaration. Creation uses `IF NOT EXISTS`, so re-push is idempotent,
and an index that predates the flag is grandfathered to `trgm: true` on its
next `push_schema` when the push still omits it, so existing deployments keep
working unchanged; the tradeoff is roughly double that index's storage over
the tsvector GIN alone. `mode` omitted (or `"tsquery"`) is today's
full-text behavior, unchanged — except that query text is now parsed as
websearch syntax (FM-31, `websearch_to_tsquery`): quoted phrases require
adjacency, a bare `or` unions alternatives, `-term` excludes. An optional
`snippet: true` (FM-31, tsquery mode only) attaches a `_searchSnippet` string
to each hit — a `ts_headline` fragment with matched terms wrapped in `<mark>`,
server-fixed word bounds (`MaxWords=35`, `MinWords=15`); `snippet` with
`mode: "trgm"` is a `BAD_REQUEST`.

## HTTP surface

Top-level routes registered in `src/lib.rs` / `src/http_api/` (the full
endpoint table, including `/sync`, `/auth/*`, `/admin/*`, and storage, lives in
the [root README](../README.md#endpoints)):

- `GET /healthz` — liveness + Postgres reachability.
- `GET /metrics` — unauthenticated Prometheus text-exposition scrape endpoint
  (aggregate-only; content-negotiated so a browser is served the SPA instead
  when `RTDB_STATIC_DIR` is set).
- `GET /privacy` — the privacy-policy page served from `src/privacy.rs`.
- `POST /api/query`, `POST /api/query-batch` — one-shot query and length-aligned
  multi-query fan-out (auth and owner resolution run once per batch request).
- `POST /api/mutate` — one-shot transactions (both transports route through the
  committer, so subscriptions fire either way).

Most `RTDB_*` knobs name-dropped in this README have a row with their type,
default, and meaning in the [root README's Configuration section](../README.md#configuration).
A few groups (`RTDB_RATE_LIMIT_*`, `RTDB_IMAGE_*`, `RTDB_PRESENCE_*`) are
documented in that README's prose near the feature they configure instead of
in the table — search the root README for the exact variable name if it isn't
in the Configuration table.

## Scheduling

Per-database scheduled/cron transactions live in `src/scheduler.rs`. Each
database gets a `scheduled_txns` side table (sibling of `mutations`) holding
`(due_at, txn)` rows of declarative `Transaction`s — not code — created in
`db::create_database` and lazily by `scheduler::ensure_table`. A per-db timer
task (`scheduler::run_scheduler`, spawned alongside the committer in
`Committers::channel_for`) claims due rows and enqueues each as a
`CommitterRequest::RunScheduled`; the committer's `RunScheduled` arm
(`handle_scheduled`) executes it via the normal `execute_txn` + `subs.fan_out`
path and finalizes the row, so the single-writer invariant is intact. The
scheduler task only writes the side table (claim/reset) — it never executes
transactions itself.

`when` is one-shot (`afterMs`/`runAt`), a 5-field cron expression (UTC,
min-first, via the `croner` crate), or a fixed `interval` (`everyMs`,
first fire one interval from now; a missed window from downtime or a pause is
skipped, never backfilled — each fire re-arms from its actual fire time, like
cron). Delivery is **at-least-once**: a crash
between commit and finalize is recovered by `reset_running` on startup, so apps
should write idempotent scheduled txns. A past-due one-shot fires immediately
(catch-up); cron **skips** missed windows with no backfill. WS surface:
`Schedule` / `CancelSchedule` / `PauseSchedule` / `ResumeSchedule` /
`ListSchedules`. HTTP surface: `POST /api/schedule`,
`POST /api/schedule/{id}/{cancel,pause,resume}`, `POST /api/schedules`.

## Durable workflows

Durable declarative workflows (FM-29) live in `src/workflows.rs`. A run is a
row in a per-db `workflows` side table snapshotting its `WorkflowSpec`: a
`name` plus an ordered list of steps, each either an ordinary declarative
`Transaction` or an `awaitSignal {name, timeoutMs?}` wait (exactly one of the
two per step), with an optional `retry` policy (`StepRetry` — `maxAttempts`
counts TOTAL attempts, default 3; `initialRetryMs` default 1000 doubling to a
`maxRetryMs` cap of 60000) and an optional `sleepBeforeMs` gate before the
step. The per-db scheduler polls this table alongside `scheduled_txns` and
enqueues due runs as `CommitterRequest::RunWorkflowAdvance`; the committer's
arm (`handle_workflow_advance`) executes the current step's txn via the normal
`execute_txn` + `subs.fan_out` path and publishes through the tap sites with
`source = "workflow"` — op-feed, audit, and webhooks see every step. The
single-writer invariant is intact (the scheduler only claims and enqueues).

An `awaitSignal` step is an approval gate: instead of a txn it parks the run
in a non-terminal `waiting` state until an out-of-band signal with a matching
name is delivered, or the optional `timeoutMs` fires. The advance arm handles
the parked step inside its existing branch structure — `waited_since` is the
discriminator (NULL = first arrival, so park; set and gate expired = timeout,
which counts as a failed attempt routed into the step's `retry`, re-parked
with a fresh full `timeoutMs`, no backoff; a present `signal_payload` = the
signal won, consumed atomically with the step boundary). Claim and wake
(`claim_due`/`next_due`) admit `waiting` rows, whose `sleep_until` is the
timeout gate. Signal delivery (`workflows::deliver_signal`) is one
conditional side-table UPDATE flipping a `waiting` row to `pending` with the
latest-wins payload — the exact precedent of `workflows::cancel`, called from
the HTTP/WS/admin handlers. `awaitSignal` steps write no documents: **no new
committer arm, no new tap site**. While waiting, `WorkflowInfo` carries
`waitingFor`/`waitedSince` (omitted otherwise); the delivered payload is
recorded verbatim on the step outcome (`signal`).

Semantics: steps fire as the **system (bypass) principal** — per-row
`ownerField`/`authorize` rules don't apply to workflow writes, like scheduled
jobs — so a scoped machine token is confined at **submit time**: all four
start surfaces (the txn step, WS `startWorkflow` frame, `POST /api/workflows`,
admin create) run `authorize_spec_tables`, a recursive table-allowlist check
over every step's txn. Delivery is **at-least-once per step**: a crash
mid-advance leaves the row `running`, recovered by `reset_running` at
scheduler startup — write idempotent step txns. A step that exhausts its
retries marks the run `failed` (terminal; `lastError` carries the final
error). Cold-db liveness: every workflows surface ensures the side table
inline, and the three standalone start surfaces call
`Committers::ensure_spawned` + `ensure_table` before insert, so a workflow
started on a db with no live per-db tasks both starts and advances.

Surfaces: txn steps `startWorkflow`/`cancelWorkflow` (the run row inserts on
the open sqlx tx, atomic with the txn's writes); WS frames
`startWorkflow`/`cancelWorkflow`/`listWorkflows`/`signalWorkflow` (replies
`startWorkflowOk`/`startWorkflowErr`/`workflowAck`/`listWorkflowsOk` —
`signalWorkflow` reuses `workflowAck`, whose `error` carries the full
`{code, message}` envelope); HTTP `POST
/api/workflows`, `POST /api/workflows/list` (capped at 100), `POST
/api/workflows/{id}/cancel`, `POST /api/workflows/{id}/signal` (body
`{db, name, payload?}` → `{"delivered": true}`; payload capped at 64 KiB
serialized; typed 404 unknown id / 409 not-waiting or name-mismatch); admin
`GET|POST /admin/db/{db}/workflows`,
`GET /admin/db/{db}/workflows/{id}` (full row + step-outcome trail),
`POST /admin/db/{db}/workflows/{id}/cancel`, `POST
/admin/db/{db}/workflows/{id}/signal` (body `{name, payload?}` → `{ok}`),
`DELETE /admin/db/{db}/workflows/{id}`.

## File storage

Per-database blob storage lives in `src/storage.rs`. Each database gets a
`storage` side table (`bytea`, TOAST-managed) holding each file's bytes plus
`{sha256, size, content_type, created_at}`; a global `rtdb.storage_index(id →
db_name)` resolves the unauthenticated public serve URL to the owning database.

Bytes are written via `storage::put` **directly, not through the committer** —
blobs don't touch document tables or subscriptions, so the single-writer
invariant is unaffected. Storage is not reactive, so there are **no WS
variants** — the surface is HTTP only:

- `POST /api/storage/{db}` — bearer, raw body, `Content-Type` → `{ id, sha256, size, contentType }`. The route disables axum's 2 MiB default and enforces `RTDB_MAX_FILE_SIZE` (default 50 MiB); overflow is `BadRequest`.
- `GET /storage/{id}` — **unauthenticated** public serve (anyone with the opaque uuid-v7 URL; revoke by delete). Convex parity.
- `GET /api/storage/{db}/{id}` — authed serve (caller-db-scoped).
- `DELETE /api/storage/{db}/{id}` — bearer → `{ ok: true }` (idempotent; revokes the public URL).
- `GET /api/storage/{db}/{id}/metadata` — bearer → `{ id, sha256, size, contentType?, creationTime }`.

Both serve routes honor HTTP `Range` requests (`serve_bytes` in `http_api/storage.rs`):
`Range: bytes=...` → `206 Partial Content` with `Content-Range`/`Content-Length`
plus `Accept-Ranges: bytes`; an out-of-bounds range → `416 Range Not Satisfiable`
(`Content-Range: bytes */<total>`); no/ignored range → `200` full body as before.
Single-range only (multipart/non-`bytes`/malformed ranges are ignored per RFC
7233). On-the-fly image transforms are cache-keyed whole renders, so `Range` is
skipped there. Read-path only — no committer, protocol, or WS change.

### Signed, time-limited URLs

`GET /api/storage/{db}/{id}/signed-url?ttlSeconds=3600` (bearer-authorized for
`{db}`) mints a URL that grants read access to one blob until an absolute
expiry (default 1h, max 7d). The URL is `GET /storage/{id}?exp=<unix-ms>&sig=<hex>`,
verified by an HMAC key derived from `admin_key` — no DB lookup, and a request
with no `exp`/`sig` still serves publicly as before. Signature verification
failure returns 403 `FORBIDDEN`.

`{db}` is in the path because the raw upload/serve bodies can't carry it and
session principals aren't db-scoped. The table is created eagerly in
`db::create_database` and lazily via `storage::ensure_table` at committer
startup (mirrors `mutations`/`scheduled_txns`).

## Develop

The `make` targets below run **from the repo root** (they coordinate all ten
packages — see the root `Makefile` for the full target list):

```sh
make dev-db-up        # start dev Postgres on 127.0.0.1:55434 (required for tests)
make dev-db-down      # stop it
make dev-db-clean     # drop leaked test databases (pattern-scoped, safe)
make test             # dev-db-up, then the full test suite
make checkall         # the full gate: env-drift-check, dockerfile-stub-check, backup-persistence-check, hostname-leak-check, cli-docs-check, docs-api, fmt-check, lint, typecheck, test, rust-client-check-features
make fmt              # apply formatting
make lint             # clippy + biome + ruff + go vet, -D warnings
make typecheck        # cargo check + tsc + pyright + go vet
```

Run cargo directly from this directory: `cargo build`, `cargo clippy --all-targets
--all-features -- -D warnings`, or a single test by name
(`cargo test --test main txn_test::upsert_multiple_matches`). All integration
tests are one binary — `tests/main.rs` with `autotests = false` — with the test
files as modules under `tests/` (e.g. `txn_test`, `query_test`,
`subs_test`, `oauth_test`, `workflows_test`, `cascade_test`): run one file with
`cargo test --test main txn_test::`, and a new test file needs a `mod` line in
`tests/main.rs`.

Tests share one Postgres instance and isolate by creating uniquely-named
databases (`t<uuid>`) — never assume exclusive access, and never drop a database
or schema you didn't create.

## Invariants

The committer is the correctness core: every write for a database flows through
one serialized committer task, and subscriptions are re-evaluated under that same
serialization. `execute_txn`/`execute_query` run under READ COMMITTED with no row
locking — the one exception is `adjustCounter`, which takes `SELECT … FOR UPDATE`
on its counter row (`txn/steps.rs`). Never call `execute_txn` outside the
committer, and never add a second
concurrent writer. Every SQL identifier is validated and double-quoted, every
value goes through a `$n` bind, and every failure is the `RtDbError` envelope
`{code, message}` (500s carry a generic message). No `unwrap()`/`expect()`
outside `#[cfg(test)]`. Full list in [`../CLAUDE.md`](../CLAUDE.md).

## Deploy

In production the server runs as plain `docker compose` on a standalone Docker host,
reached through a Cloudflare tunnel. Production stack and runbook:
[`../Dockerfile`](../Dockerfile), [`../docker-compose.yml`](../docker-compose.yml),
[`../deploy/README.md`](../deploy/README.md). Build on the x86_64 host, not from
an arm64 Mac.
