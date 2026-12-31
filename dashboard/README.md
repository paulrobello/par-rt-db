# par-rt-db dashboard

The operator console SPA for par-rt-db — a dark, realtime **par-mem ops cockpit**
console: data browser, schema viewer, live metrics, the operation feed, and hot
config. Served same-origin by the server from `RTDB_STATIC_DIR` in production.

Visual world: [`../DESIGN.md`](../DESIGN.md). Product: [`../PRODUCT.md`](../PRODUCT.md).

## Stack

Vite + React + TypeScript, managed with **bun**. Hand-authored, token-driven CSS
(no Tailwind / shadcn — the world mandates bespoke components).

## Develop

The SPA talks to a par-rt-db backend. In dev, Vite proxies `/api`, `/admin`,
`/sync`, `/auth`, `/storage`, `/healthz` to the backend so the OAuth session
cookie and the `/sync` + `/admin/stream` WebSockets behave same-origin.

```bash
make install          # bun install + build the linked @parcom/par-rt-db SDK
make dev              # vite on http://127.0.0.1:8310
```

The dashboard imports `@parcom/par-rt-db` from the ts-client's build output
(`ts-client/dist`, gitignored). `make install`'s `bun install` runs this
package's `prepare` hook, which builds the SDK first; if `dist/` is ever
missing or stale at gate time, the repo's `ts-dist-preflight` leg fails loudly
naming the fix (`make ts-client-build`).

Point at a different backend (default `http://127.0.0.1:8300`):

```bash
RTDB_BACKEND=http://127.0.0.1:8300 make dev
# or against the live instance (CORS/cookie caveats apply):
RTDB_BACKEND=https://rtdb.example.com make dev
```

Run a local backend to develop against:

```bash
make -C .. dev-db-up   # dev Postgres on 127.0.0.1:55434
# 0: the dev database is shared with the tests; do not run their scheduled jobs.
cd ../server && RTDB_WAKE_SWEEP_INTERVAL_SECS=0 cargo run
```

## Build

```bash
make build            # builds the linked SDK, then vite build → dist/
```

`dist/` is what gets mounted at `RTDB_STATIC_DIR` on the server (hashed assets
→ immutable cache; `index.html` → no-cache). See the root `CLAUDE.md` "Dashboard
SPA" note for how the router serves it as the last fallback route.

### Icons and PWA manifest

The favicon / PWA icon suite in `public/` is generated, not hand-edited:
`python3 scripts/gen-icons.py` (needs `rsvg-convert` + Pillow) regenerates every
file from the SVG master in `scripts/gen-icons.py`. The suite covers
`favicon.svg` / `favicon.ico` / PNG favicons, `apple-touch-icon.png`,
`icons/icon-{192,512}.png`, and the maskable 512; `public/manifest.webmanifest`
makes the console installable. Head tags live in `index.html`.

## Verify

```bash
make typecheck && make lint && make fmt-check && make test
```

The repo-wide gate is `make -C .. checkall`.

## Operator guide

The console is the operator UI for a running par-rt-db instance — same-origin
when served by the server from `RTDB_STATIC_DIR`, or via the Vite dev proxy
against any backend. Everything below is operator-facing; for dev/build see the
sections above.

### Logging in

Two login methods exist — **admin key** and **OAuth** — both funneled through
`authenticate_admin` on the server; each is detailed below.

Both paths set an HttpOnly `rtdb_session` cookie — `POST /admin/login` for the
admin key, the OAuth callback for a session token — so no dashboard credential
is ever readable from JavaScript (`SEC-001`). The browser sends the cookie on
same-origin requests, including the `/admin/stream` and `/sync` WebSocket
upgrades, and admin requests carry a matching `X-Rtdb-Csrf` header read from
the (non-HttpOnly) `rtdb-admin-csrf` cookie.

- **Admin key** — paste a value of `RTDB_ADMIN_KEY` (the boot env var set on
  the server). Covers the control plane (databases, schema, metrics, op feed,
  config, admins) via the HTTP `/admin/*` API. The admin-key cookie is **not**
  accepted on `/sync`, so the **data browser falls back to stream-driven
  refresh with polling** (see below) instead of subscribing.
- **OAuth (GitHub / Google / GitLab / Microsoft / Apple / OIDC)** — sign in
  with an account whose email is on the `RTDB_ADMIN_EMAILS` allowlist (or has
  been added via the Admins page since boot). Available providers are those
  whose env-var pairs are set on the server (each is independently optional).
  The session cookie issued by `/auth/*` **is** accepted on `/sync`, so the
  **data browser subscribes for true realtime**.

The two methods differ only in how the data browser reads documents; the op
feed, metrics, and database list stream over the same `/admin/stream`
WebSocket either way, authenticated by the same session cookie (no
subprotocol involved).

For the non-OAuth data browser, a matching op frame on `/admin/stream`
triggers a refresh within the stream's push latency; a 2-second poll only
arms as a fallback while the stream is not `"connected"` (`ARC-123`), so a
dropped socket doesn't silently stale the view.

Because the session lives in an HttpOnly cookie, the dashboard restores it on
reload: on mount it calls `GET /auth/me`, which resolves an OAuth session from
the cookie automatically. Admin-key sessions have no resolvable identity, so a
reload re-prompts for the key. Sign out clears local state and, for OAuth,
best-effort calls `POST /auth/logout` (admin key: `POST /admin/logout`) to
expire the cookie server-side.

### The dashboard surfaces

Top-level nav (left rail) plus the per-database pages reached by drilling into
a database. Twenty-one routes mirror the admin API surface:

| Surface | Path | What it does |
| --- | --- | --- |
| **Databases** | `/` | List, create, clone, and delete databases; drill into one for stats, schema, storage, schedules, webhooks, audit, and backups. |
| **Database overview** | `/dbs/:db` | Per-database stats (row counts, storage size, quota usage), recent ops, and quick links. |
| **Schema** | `/dbs/:db/schema` | The pushed schema for one database (tables, fields, indexes, `ownerField`/`collaboratorsField`/`authorize`, `ttl`). |
| **Schema history** | `/dbs/:db/schema/history` | Newest-first schema snapshots; diff against the current shape; restore-confirm to reconcile. |
| **Migrate** | `/dbs/:db/migrate` | Guided destructive-shape migrate (dry-run → review → apply); see [Schema migration](#schema-migration-guided) below. |
| **Data browser** | `/dbs/:db/tables/:table` | Live documents in one table. OAuth = realtime over `/sync`; admin-key = stream-driven refresh with a 2-second poll fallback (see [Logging in](#logging-in)). Insert/patch/delete under the `RTDB_MAX_AFFECTED_DOCS` cap. |
| **Metrics** | `/metrics` | Server-wide gauges (queries, mutations, uploads, pool size/idle, uptime) + quota-rejection counters (`rtdb_quota_rejections_total{kind=tables\|storage\|subs}`). |
| **Op feed** | `/ops` | Newest-first document operations across all databases (`GET /admin/ops/recent`). Also streamed live into the right rail. |
| **Scheduled jobs** | `/scheduled` | Lists scheduled/cron jobs across databases; cancel/pause/resume controls. |
| **Workflows** | `/workflows` | Durable workflow runs across databases — per-step timeline, status filters (incl. `waiting` and `stuck`: terminal `failed` or a non-terminal run burning retries; it reads up to 500 runs of each of `failed`, `pending` and `running`, and says so when one of those lists is full), cancel, start-from-spec, and a send-signal form on `waiting` rows (name prefilled from `waitingFor`, optional JSON payload — releases an `awaitSignal` step via the admin signal route). Auto-refreshes on step boundaries. |
| **Storage** | `/storage` | Per-database blob browser; size, sha256, contentType, createdAt; delete/revoke. |
| **Subscriptions** | `/subscriptions` | Live-query inspector — every active subscription across databases with its read-set class and skip/re-run counters. |
| **Slow queries** | `/slow-queries` | Bounded ring of queries that exceeded `RTDB_SLOW_QUERY_MS` (time, db, table, terminal, duration; expand for SQL + params). An inline explain panel compiles a Query JSON DSL to its SQL plan + bind values + compile-time warnings (`POST /admin/db/{db}/explain`, `GET /admin/slow-queries`). |
| **Sessions** | `/sessions` | Active interactive sessions (OAuth/anonymous/admin-key) across the instance — filter by `user`, revoke a single session or every session for a user (`GET/DELETE /admin/sessions`). `token_hash` is a non-reversible sha256 digest. |
| **Tokens** | `/tokens` | Per-database machine tokens (mint with optional `expiresAt`/`readOnly`/`tables` scoping, revoke, list — no secrets returned). |
| **Webhooks** | `/webhooks` | Per-database webhook CRUD + recent delivery attempts (outbox drain). Requires `RTDB_WEBHOOKS_ENABLED=true`. |
| **Query console** | `/console` | Free-form admin query/mutate against any database (`POST /admin/db/{db}/query\|mutate`, `owner=None`). |
| **Config** | `/config` | Hot knobs (`allowed_origins`, `session_ttl_days`, `max_file_size`, `idempotency_ttl_ms`, `max_tables_per_db`, `max_storage_bytes_per_db`, `max_subs_per_db`), server build info, and provider configuration status. PATCH persists + swaps live (no restart). |
| **Admins** | `/admins` | Manage the OAuth admin allowlist (`RTDB_ADMIN_EMAILS` + any runtime additions). |
| **Audit** | `/audit` | Durable audit log viewer (`ts_ms, db, table, op, doc_id, principal, source`). Requires `RTDB_AUDIT_LOG_ENABLED=true`. |
| **Backups** | `/backups` | Manual `pg_dump` trigger + dump list, download, delete, and restore into a fresh `rtdb_restored_<stamp>` DB. Requires `RTDB_BACKUP_ENABLED=true`. |

### Schema migration (guided)

Destructive/type-changing schema transformations (rename, type coercion, removal,
default backfill) are a deliberate admin operation separate from the additive
schema push. The dashboard's migrate flow is **dry-run-first**: you compose a
directives list, preview the per-directive report (affected rows, cast failures,
sample before/after) and the derived resulting schema, then apply the same bytes
once you've reviewed them.

The flow lives beside the schema viewer on a database. Directives cover
`renameField`/`renameTable` (no data loss), `changeType` (closed cast matrix +
optional `default` for atomic-fail-vs-substitute), `dropField`/`dropTable`/
`dropIndex`, `setDefault` (one-time backfill), and `evalExpr` (typed `ValueExpr`
form — a scoped doc rewrite of one table's `doc` jsonb; the legacy raw-SQL
form is root-admin-key only and is refused for a dashboard session). Because the
server runs the migrate inside the committer's serialized turn, live queries
re-run and push, and the op feed / audit log / webhook outbox all fire on the
rewrite — the same guarantees as a regular mutation. A snapshot of the reviewed
directives is locked at preview time so Apply can't send unpreviewed bytes. See
the design spec at
[`../docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md`](../docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md).

### The mutation cap

Mutations submitted from the data browser are bounded by `RTDB_MAX_AFFECTED_DOCS`
(server boot config, default **100**), which counts the worst-case number of
documents a transaction could touch — not the raw step count. Per-id steps
(`insert`/`patch`/`replace`/`delete`/`expectVersion`/`expectAbsent`/`upsert`)
count one document each; `schedule`/`cancelSchedule` steps count zero (they
touch no documents); each `patchByQuery`/`deleteByQuery` step counts up to
its `limit` (default and ceiling `MAX_BY_QUERY_ROWS = 1000`). An over-budget
transaction is rejected **before** the committer — an over-cap write never
becomes durable. Non-admin mutations are bounded by `MAX_STEPS = 1024` (step
count), `MAX_BY_QUERY_STEPS_PER_TXN = 16`, and a per-transaction aggregate
budget of `MAX_AFFECTED_ROWS_PER_TXN = 10000` rows (SEC-104); none of those are
affected by this knob. Raise `RTDB_MAX_AFFECTED_DOCS` only if a documented
workflow legitimately needs a larger single-transaction footprint.
