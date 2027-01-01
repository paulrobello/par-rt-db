# @parcom/par-rt-db

TypeScript client for [par-rt-db](../README.md). Speaks the server's declarative
query/transaction protocol over WebSocket (reactive) and HTTP (one-shot). No codegen —
your schema is a TypeScript object that is both pushed to the server and the source of
inferred types.

## Table of Contents

- [Install](#install)
- [Define a schema (once, shared by app + admin)](#define-a-schema-once-shared-by-app-admin)
- [React](#react)
  - [Authentication & token storage](#authentication-token-storage)
- [Node / CLI](#node-cli)
- [React Native / Expo](#react-native-expo)
- [Offline mutation queue](#offline-mutation-queue)
- [Row-field guards](#row-field-guards)
- [Index-guard equality arity](#index-guard-equality-arity)
- [Transaction deadlines](#transaction-deadlines)
- [Scheduling](#scheduling)
- [Durable workflows](#durable-workflows)
- [Cascade delete & soft delete](#cascade-delete-soft-delete)
- [Search](#search)
- [Realtime presence](#realtime-presence)
- [Change feed](#change-feed)
- [Schema migration](#schema-migration)
- [File storage](#file-storage)
- [Errors](#errors)
- [In-memory test client](#in-memory-test-client)
- [API reference](#api-reference)
- [Development](#development)

## Install

Install the stable release from npm:

```sh
npm install @parcom/par-rt-db
```

For a checkout or unreleased change, consume it as a file dependency built from source.

Add it to your app's `package.json`:

```json
{
  "dependencies": {
    "@parcom/par-rt-db": "file:../ts-client"
  }
}
```

Then build the package and install:

```sh
cd ts-client && bun install && bun run build
cd .. && bun install
```

Inside this repo, packages that depend on the client (for example the
dashboard) use a bun workspace dependency instead — `"@parcom/par-rt-db":
"workspace:*"` — resolved to `ts-client/dist` by the root `bun install`.

## Define a schema (once, shared by app + admin)

```ts
import { defineSchema, defineTable, t } from "@parcom/par-rt-db";

export const schema = defineSchema({
  items: defineTable({
    projectId: t.id("projects"),
    title: t.string(),
    status: t.union(t.literal("backlog"), t.literal("done")),
    order: t.number(),
  }).index("by_project", ["projectId"]),
});
```

A table can declare opt-in per-row authorization (server-enforced on read,
mutate, and subscription re-run; machine tokens bypass):

- `.ownerField("userId")` — names a declared, string-compatible field holding
  the owner's `user_id`.
- `.collaboratorsField("memberIds")` — names an array-of-strings field; a
  principal reads/mutates a row if they own it **or** are listed in it.
- `.authorize(expr)` — a general `FilterExpr` predicate over doc fields plus
  `$user`/`$email` principal markers (e.g. `.authorize({ op: "eq", field:
  "userId", value: { $user: true } })`).
- `.ttl("expiresAt")` — declares a document-TTL field; the server's per-db
  reaper deletes rows whose field value is past. The optional second argument
  (`defaultDurationMs`) stamps the field at insert time when a document omits
  it. An expiry blocked by an `onDelete: "restrict"` child deletes nothing, in
  `InMemoryRtDbClient` as on the server.
- `.defaults({ status: "backlog" })` — declares field-level default values,
  stamped onto a **new** document that omits the key (insert / replace
  / upsert-insert only; `patch` never re-applies — clearing a field stays
  cleared).
- `.updatedAtField("updatedAt")` — declares a server-stamped last-write field:
  names a declared `number` or `int64` field the server stamps with
  the current epoch-ms on every version-bumping write (insert, patch, replace,
  upsert both branches, patchByQuery, cascade setNull), overwriting any
  client-supplied value — a JSON number on `number`, a decimal string on
  `int64`. The field is optional in the insert/replace input type (omission is
  accepted and stamped; read types keep it required). Must differ from
  `ttl.field`; no index required.
- `.autoIncrementField("num")` — declares a server-assigned per-table
  monotonic counter: names a declared `int64` field the server stamps
  with the next sequence value on insert (and upsert's insert branch) as a
  decimal string, overwriting any client-supplied value (a `defaults` entry
  on the field loses to the stamp). Optional in the insert input type —
  omission is accepted and assigned. Immutable after insert — a patch or
  replace that changes the stored value is rejected; round-tripping the
  equal value is allowed, and a replace that omits the field keeps the
  stored one. Must be `int64` exactly and differ from `ttl.field` and
  `updatedAtField`; legal in a unique index (the ticket-number guarantee).
  Gaps are possible on rolled-back transactions.
- `.computed(name, expr)` — declares a server-computed field: the
  server re-evaluates `expr` on every write (insert, patch, replace, upsert
  both branches, patchByQuery, cascade setNull) and stores the result,
  overwriting any client-supplied value. A null result REMOVES the key, so an
  optional computed field is absent when its expression yields null. Build
  `expr` with the `ve` helper namespace (below); the value lands in a typed
  column, so a computed field is indexable and orderable like any other.
  Push-time-validated: the key must be a declared, non-stamped field
  (not `ownerField`/`collaboratorsField`/`autoIncrementField`), referenced
  fields must be declared and non-computed, and a statically-known result
  kind must fit the field's type (wrap arithmetic in `ve.cast(..., "toString")`
  to store into an `int64` field).

The `ve` namespace builds the expression grammar for `.computed(...)`
(and migrate's typed `evalExprTyped`): `ve.field(name)` reads a declared field as
text (numbers become `"42"`-style strings), `ve.literal(v)` is any JSON
literal, `ve.concat(...parts)` skips null parts, `ve.add/sub/mul/div` do
IEEE-double arithmetic with null propagation, `ve.coalesce(...parts)`,
`ve.lower/upper/trim(value)` (trim strips spaces only), `ve.cast(value, to)`
with `to` one of `"toString" | "toNumber" | "toInt64" | "toBoolean"`,
`ve.now()` (epoch-ms), and `ve.case(whens, otherwise)` where each `when` is
the same `FilterExpr` DSL `.filter()` queries use.

```ts
import { defineSchema, defineTable, t, ve } from "@parcom/par-rt-db";

export const schema = defineSchema({
  users: defineTable({
    first: t.string(),
    last: t.string(),
    handle: t.string(),
    fullName: t.string(), // computed — never written by the client
    slug: t.string(), // computed — never written by the client
  })
    .index("by_fullName", ["fullName"]) // the computed column is indexable
    .computed("fullName", ve.concat(ve.field("first"), ve.literal(" "), ve.field("last")))
    .computed("slug", ve.lower(ve.trim(ve.field("handle")))),
});
```

Push it with the admin client (admin key required):

```ts
import { RtDbAdminClient } from "@parcom/par-rt-db";
const admin = new RtDbAdminClient({ url: "https://rtdb.example.com", adminKey: process.env.RTDB_ADMIN_KEY! });
await admin.createDb("kanban");
await admin.pushSchema("kanban", schema);
```

## React

```tsx
import { RtDbClient } from "@parcom/par-rt-db";
import { RtDbProvider, useQuery, useMutation } from "@parcom/par-rt-db/react";
import { createApi } from "@parcom/par-rt-db";
import { schema } from "./schema";

const client = new RtDbClient({ url: "wss://rtdb.example.com", db: "kanban", getToken: () => localStorage.getItem("rtdb-session-token") });
const api = createApi(schema);

// RtDbProvider is required around any component using the hooks. `authBaseUrl`
// is the server's HTTP origin, used for the OAuth sign-in popup and logout
// (any of the server's configured providers: GitHub/Google/GitLab/Microsoft/Apple/OIDC).
function App() {
  return (
    <RtDbProvider client={client} authBaseUrl="https://rtdb.example.com">
      <Board projectId="p1" />
    </RtDbProvider>
  );
}

function Board({ projectId }: { projectId: string }) {
  const items = useQuery(api.items.query().withIndex("by_project", [projectId]).collect());
  const mutate = useMutation();
  // items is Doc<typeof schema, "items">[] | undefined
}
```

```ts
// Point read by id: `get` is on the table surface (`api.<table>.get(id)`),
// not on the query builder that `api.<table>.query()` returns.
const item = await client.query(api.items.get(itemId)); // Doc<typeof schema, "items"> | null
```

### Authentication & token storage

The server's recommended auth mode is **cookie mode**: after OAuth sign-in the
server sets an HttpOnly `rtdb_session` cookie that the browser attaches
automatically, and `useRtDbAuth()` / `RtDbProvider` send `credentials: "include"`
on auth requests. JS can never read the cookie, and the cookie-mode sign-in
begins with `mode=cookie` so the completion poll's response body
carries no token either — no script-readable copy of the credential exists at
any point, so an XSS or malicious
extension cannot lift the session token — this is the default and the safest
option for browser apps.

In token mode `getToken` is asked again on every dial, including automatic
redials and `connect()`, until `setToken()` pins a credential. If it rejects or
throws on a redial the client reuses the last token it got.

The `getToken` option shown above (reading a token out of `localStorage`) is an
**opt-in alternative** for non-browser clients or advanced setups where you
mint and persist a machine/session token yourself. It is a tradeoff: a token in
`localStorage` is readable by any JS running in your origin, so it is
 XSS-exfiltrable. Do not use `getToken` + `localStorage` in a browser app
unless you have a specific reason and have audited your CSP / dependency
surface; prefer cookie mode. Token mode is XSS-exposed in the same way: when
`RtDbProvider` runs without cookie mode it hydrates the session token from, and
persists it back to, `localStorage` (`TOKEN_STORAGE_KEY`), so script running in
your origin can read a long-lived credential. Machine tokens minted via the admin API are the
right choice for server-to-server (`Node / CLI`) callers, where `localStorage`
does not apply.

For a credential-less guest, `useRtDbAuth().signInAnonymous()` (or a plain
`POST /auth/anonymous` outside React — see
[React Native / Expo](#react-native-expo)) mints an ephemeral anonymous
session — the POST carries a JSON body `{"db": <database>}` naming a registered
database whose anonymous-access toggle is on, and is further gated by the
server's `RTDB_AUTH_ANONYMOUS_ENABLED` boot flag (default off ⇒ `403`). It sets the same HttpOnly cookie **and** returns the plaintext
session token for the SDK/bearer path; an anonymous user owns its own documents
via per-row `ownerField`. The admin client (`RtDbAdminClient`) additionally
exposes the active-session management surface — `listSessions({ user?, limit? })`
and `revokeSession(tokenHash)` / `revokeUserSessions(userId)` — mirroring
`GET/DELETE /admin/sessions`, plus `mergeUsers(anonUserId, realUserId)` — the
operator escape hatch that merges an anonymous user into a real one — mirroring
`POST /admin/merge-users` (the typed `confirm == realUserId` guard is applied
for you).

#### OAuth sessions with a durable revoke capability

The sign-in helpers resolve the session token only. When your app also needs
to revoke the session later — server-side logout, unbind, or a "sign out
everywhere" control — begin the flow with `signInWithOAuthSession(baseUrl,
provider)` (from `@parcom/par-rt-db/react`): it uses the server's bearer
delivery (`mode=bearer`, the server sets no cookie) and resolves an
`OAuthSessionCapability`:

```ts
const cap = await signInWithOAuthSession("https://rtdb.example.com", "google");
client.setToken(cap.token);
// Keep cap.sessionId + cap.revokeSecret somewhere reachable; when you need to
// fence the session durably:
await revokeOAuthSession(baseUrl, cap.sessionId, cap.revokeSecret);
```

`sessionId` + `revokeSecret` are the two halves of the durable revoke
capability (delivered once each — `revokeSecret` rides the begin response,
`sessionId` + `expiresAt` ride the completion poll), and `expiresAt` is the
server-time bound for the revoke-retry rule documented on
`revokeOAuthSession`. The default `signInWith*` helpers stay token-only and
unchanged.

#### The `unreachable` auth state

A cookie-mode app served from an origin the server has not allowlisted gets
its WS upgrade rejected with HTTP 403 — which the browser surfaces only as a
close code 1006, indistinguishable from a server outage. To bound that blind
spot, `getAuthState()` / `onAuthChange` expose a fourth state,
`"unreachable"`: after `authUnreachableAfterAttempts` consecutive socket
closes during the auth handshake (default 5; `authUnreachableAfterAttempts: 0`
disables the signal), the state flips from the eternal `"authenticating"` to
`"unreachable"` so the app can render "sign-in unavailable" instead of a
spinner. The client keeps retrying in the background — the state is a
signal, not a stop — and an `authOk`, a credential rejection, or a fresh
`connect()` / `setToken()` clears it.

Each attempt has 15 seconds to reach `authOk`, counting the time `getToken`
takes. A token callback that has not settled, or a socket that stays silent,
fails the attempt, which is retried with backoff like any other close and
counts toward `"unreachable"`. A token that arrives late is ignored and
`getToken` is called again, so finish an interactive prompt that can take
longer than that before calling `connect()`.

A handshake `authErr` is a credential rejection only for `UNAUTHORIZED` and
`FORBIDDEN` (as is a `4401` close): the client lands `"unauthenticated"` and
stops reconnecting. Calls still queued at that point reject too, so none runs
under a later credential. Any other code (rate limit, unknown database, unsupported
protocol version, ...) is transient: the client redials with backoff, and the
attempt counts toward `"unreachable"`.

### Server limits and reconnects

The server closes a connection that sends more than 200 frames in 10 seconds or
a frame over 64 KiB. The client handles both:

- It counts every frame of a session (replay, live calls, pings) and sends no
  more than 150 per 11 seconds. Further frames wait in call order and go out as
  the window frees. Heartbeat pings never wait, and below the limit nothing is
  delayed.
- A waiting call has not been sent: `close()` rejects it, and after a dropped
  connection it goes out on the next session like any queued call. With
  `offlineQueue` it shows in `getOfflineQueueStatus()` and can expire. A waiting
  `updatePresence` is replaced by a newer one for the same room.
- A call whose frame exceeds 64 KiB fails with `BAD_REQUEST` before anything is
  registered or queued: `mutate`, the schedule and workflow methods reject,
  while `subscribe`, `subscribeChanges`, `presence` and `updatePresence` throw.
  The React hooks never throw this from an effect: they log it with
  `console.error` and stay empty. The `updatePresence` that `usePresence`
  returns does throw.

The reconnect backoff restarts only after a session has lasted 5 seconds.

A `subscribeErr` with `RATE_LIMITED`, `INTERNAL` or `OVERLOADED` is retried with
that backoff.
Any other code ends the subscription and reaches the optional third argument,
`subscribe(query, onUpdate, onError)`. A listener that throws is logged with
`console.error` and does not stop the client.

## Node / CLI

```ts
import { RtDbHttpClient, createApi, mutation } from "@parcom/par-rt-db";
import { schema } from "./schema";

const db = new RtDbHttpClient({ url: "https://rtdb.example.com", db: "kanban", token: process.env.RTDB_TOKEN! });
const api = createApi(schema);
const rows = await db.query(api.items.query().withIndex("by_project", ["p1"]).collect());
// Many queries in one round trip (`POST /api/query-batch`) — outcomes align with the
// input order; a per-query error is that slot's { ok: false, error } and never throws:
const [top, recent] = await db.batchQuery([
  api.items.query().withIndex("by_project", ["p1"]).take(5).json,
  api.items.query().order("desc").take(5).json,
]);
// N independent transactions in one round trip (`POST /api/mutate-batch`) — per-entry
// isolation (deliberately not atomic); each slot is `{ok, results}` or `{ok: false, error}`,
// and each entry may carry its own `idempotencyKey`:
const batch = await db.mutateBatch([
  { txn: mutation().insert("items", { projectId: "p1", title: "a", status: "backlog", order: 1 }).build(), idempotencyKey: "k1" },
  { txn: mutation().delete("items", "i1").build() },
]);
// An insert step returns `{ id }` (not a bare string); patch/delete/expect* return null.
const [{ id }] = (await db.mutate(
  mutation().insert("items", { projectId: "p1", title: "x", status: "backlog", order: 1 }).build(),
)) as [{ id: string }];
```

An `idempotencyKey` makes a mutation safe to retry. The server fingerprints the
transaction: while the key is live (5 minutes by default), the same key with the
same transaction replays the first result, and the same key with a different
transaction applies nothing and fails with `IDEMPOTENCY_MISMATCH` (HTTP 409).
`mutate()` throws it, `mutateBatch()` returns it in that entry's slot, and
`InMemoryRtDbClient` behaves the same way, except that its keys never expire.

Beyond the `collect`/`take` queries above, the builder carries `first()`,
`unique()`, `count()`, `distinct()`, `aggregate(op, groupBy?)`, and
`paginate(cursor, n)` — plus `.filter(expr)`, an `eq`/`neq`/`gt`/`gte`/`lt`/
`lte`/`in`/`contains`/`exists`/`and`/`or`/`not` predicate over declared fields
that narrows the matching set server-side. A filter value whose JSON kind
contradicts the declared field type (a number against a string field) is
rejected with `BAD_REQUEST` — on the server and in `InMemoryRtDbClient` alike —
instead of silently matching nothing. One more op exists but is not on this
list: `patchByQuery`/`deleteByQuery` step filters additionally accept the
execution-time-relative `olderThan` op —
`{ op: "olderThan", field: "completedAt", ms: 604800000 }` — matching rows
whose epoch-ms field is strictly older than `now − ms`, with the cutoff derived
from the clock **at each execution** (a scheduled txn carrying it stays fresh
on every fire). It is by-query-only — `.filter()`, `authorize` predicates,
partial-index `where` predicates, and computed `case` whens reject it — and
requires a declared `number`/`int64` field with `ms >= 0`; `InMemoryRtDbClient`
evaluates it against its injected `now` clock. `.fields(...names)` projects
each result doc to the listed fields (system fields
`_id`/`_creationTime`/`_version` are always kept; `.fields()` with no args is
an ids-only view; unknown names are `BAD_REQUEST`) — it composes with every
doc-bearing terminal, and a projected subscription stays silent when a write
changes only non-projected fields. `.lookup({field, table, as, cap?})` adds a
server-side lookup expansion spec: the server (and the in-memory harness)
resolves the declared `Id`/`Optional<Id>`/`Array<Id>` field into the
referenced document(s) under the `as` key on each result doc — N+1-free joins
in one round trip, with per-row authorization applied on the server. Legal
with every doc-returning terminal; `count`/`distinct`/`aggregate` reject it;
`.fields()` may name the alias.

```ts
// given .index("by_project_status", ["projectId", "status"]) — distinct and
// aggregate read the index field AFTER the eq prefix:
const statuses = await db.query(
  api.items.query().withIndex("by_project_status", ["p1"]).distinct(),
);
// → ["backlog", "done"] — unique values, ascending, nulls included and sorted last
const perStatus = await db.query(
  api.items.query().withIndex("by_project_status", ["p1"]).aggregate("count", true),
);
// → { key, value }[] ordered by key: rows missing the group field form one
//   key:null group (sorted last); null aggregate values are skipped (SQL
//   semantics), so a group whose values are all null returns value:null.
```

## React Native / Expo

The core clients run on React Native (Hermes) with **no polyfills** — the
reactive `RtDbClient` uses RN's global `WebSocket`, `fetch`, and `setTimeout`
directly, and every browser-only API (`localStorage`, `document`, `window`) sits
behind a `typeof` guard so importing is safe. Smoke-tested end-to-end in an
Expo iOS app (connect → subscribe → mutate → live push) against a local server.

```tsx
import * as SecureStore from "expo-secure-store";
import { RtDbClient } from "@parcom/par-rt-db";

const client = new RtDbClient({
  url: "wss://rtdb.example.com",
  db: "kanban",
  // There is no localStorage in RN — keep the session token in the keychain.
  getToken: () => SecureStore.getItemAsync("rtdb-token"),
});
```

Per surface:

- **Reactive client (`RtDbClient`)** — works as-is. The `webSocketFactory` /
  `setTimeoutImpl` / `clearTimeoutImpl` options exist for substituting
  platform-specific transports, but RN's globals satisfy the defaults. JS timers
  pause while the app is backgrounded, so the heartbeat stalls; the client's
  existing reconnect-with-backoff recovers the socket when the app foregrounds.
- **HTTP client (`RtDbHttpClient`)** — works as-is. Pass `Uint8Array` or
  `ArrayBuffer` to `upload()` (RN's `fetch` handles both; `Blob` works where
  RN's Blob polyfill is present, `ReadableStream` does not exist in RN).
- **Auth** — anonymous sign-in is a plain `fetch("…/auth/anonymous", { method:
  "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ db }) })`
  (the body names the database); store the returned `{ token }` in `expo-secure-store` and feed it
  back via `getToken` (this is exactly what `useRtDbAuth().signInAnonymous()`
  does in the browser). The provider-OAuth helpers in `react` use
  `window.open`, which RN does not have — open
  `${url}/auth/{provider}/begin?origin=` with `openAuthSessionAsync` from
  `expo-web-browser` and poll `GET /auth/state?state=` (the `state` token from
  the begin response) until it returns the session token — the same poll the
  browser SDK performs.
- **Admin client (`RtDbAdminClient`)** — bearer mode (`adminKey`) works; the
  cookie/CSRF mode is browser-only (no `document` in RN). Don't embed the admin
  key in an app — keep admin calls server-side or in the CLI.

The `react` entry (`useQuery` / `useMutation` / `usePresence` /
`usePaginatedQuery` hooks) imports clean under RN (it depends only on `react`),
so the hooks are usable in an Expo app; only the popup-based OAuth helpers
within it are browser-only, per the auth bullet above.

## Offline mutation queue

Opt-in on the reactive `RtDbClient` (off by default — the default mutate
contract is unchanged):

```ts
const db = new RtDbClient({
  url: "https://rtdb.example.com",
  db: "kanban",
  getToken: () => token,
  offlineQueue: true,           // enable the queue
  offlineQueueTtlMs: 300_000,   // optional; default 5 minutes
});
```

While the option is on, a `mutate()` issued when the client cannot dispatch —
not yet authenticated, or the connection is down — is queued instead of riding
the ordinary pre-auth buffer, and an in-flight mutation whose connection drops
before it was acknowledged is re-queued for replay instead of rejecting.
`mutate()` promises stay pending while queued and resolve with the replayed
commit's step results; they reject only when an entry expires from the queue,
the client is `close()`d, `setToken()` resets the credential, or the server
rejects it. A server-side
`mutateErr` is never re-queued — the server already evaluated and refused it.

On the next successful handshake the queue replays in original call order,
each mutation carrying its ORIGINAL idempotency key — the caller's, or one
minted automatically (`off-…`) when none was supplied — so the server's
[idempotency dedup table](../FEATURE_MATRIX.md) prevents double-applies.
Entries older than `offlineQueueTtlMs` (default 300_000 ms, matching the
server's default idempotency-key dedup TTL, so an entry is never replayed
after the server would have forgotten its key) are pruned and rejected at the
next enqueue, `getOfflineQueueStatus()` read, or reconnect — there is no
background timer. The queue is memory-only; entries do not survive a page or
app restart.

Queue depth and age are observable:

```ts
const { depth, oldestAgeMs } = db.getOfflineQueueStatus();
// { depth: 2, oldestAgeMs: 5000 } — null oldestAgeMs when empty
```

## Row-field guards

Transactions support `.expectFields(table, id, expected)` with `FieldExpectationJson` assertions. The guard checks selected values without writing the live row or advancing its version. Unasserted fields may change. See [the shared contract](../docs/transaction-field-guards.md) for paths, bounds, visibility, deadlines and replay behavior.

## Index-guard equality arity

`.expectAbsent(table, index, eq)` and `.upsert({ index, eq, ... })` require **full-index equality**: `eq` carries exactly one value per declared index field, in declaration order. Unlike `.withIndex()` queries, an `eq` prefix is not accepted — the server rejects an arity mismatch with `BAD_REQUEST` before any step runs:

```ts
// schema: .index("by_room_actor", ["roomKey", "epoch", "actorId"]) — nonunique
mutation().expectAbsent("messages", "by_room_actor", ["room-7", 3, "u-42"]); // ok
mutation().expectAbsent("messages", "by_room_actor", ["room-7", 3]);
// BAD_REQUEST: index 'by_room_actor' expects 3 eq value(s), got 2
```

To guard on a shorter key, declare a second nonunique index over exactly those
fields and pass all of its values.

## Transaction deadlines

Transactions support `.expectBefore(deadlineMs)` to require the authoritative clock to precede an exclusive epoch-ms deadline at execution and the final commit decision. Expiry rolls back all effects with `PRECONDITION_FAILED`. Pair a stored lease deadline with version/ownership guards. The in-memory engine uses its injected clock. See [transaction deadlines](../docs/transaction-deadlines.md).

## Scheduling

Both the reactive `RtDbClient` (WS) and the one-shot `RtDbHttpClient` expose
scheduled/cron transactions:

```ts
// Schedule a txn — `when` is afterMs / runAt (one-shot), cron (5-field, UTC, min-first), or interval (everyMs).
const { id } = await db.schedule(
  mutation().insert("tasks", { title: "deferred", done: false }).build(),
  { type: "afterMs", ms: 60_000 },
);
await db.cancelSchedule(id);      // …or pauseSchedule(id) / resumeSchedule(id)
const jobs = await db.listSchedules();   // ScheduleInfo[]
```

The server validates the `cron` expression and resolves `due_at`; the client
does no schedule arithmetic. Delivery is at-least-once, so scheduled txns
should be idempotent. The in-memory test client (`InMemoryRtDbClient`) mirrors
the store and exposes a timer-less `tick(nowMs?)` that fires due jobs
synchronously in unit tests.

## Durable workflows

Durable declarative workflows — multi-step txn pipelines with per-step
retry and sleeps, executed server-side and observable without holding a
connection. Both the reactive `RtDbClient` and the one-shot `RtDbHttpClient`
expose the trio, and a txn can start (or cancel) a run as a step, atomic with
its writes:

```ts
import { RtDbHttpClient, createApi, mutation } from "@parcom/par-rt-db";
import type { WorkflowSpec } from "@parcom/par-rt-db";

const db = new RtDbHttpClient({ url: "https://rtdb.example.com", db: "kanban", token: process.env.RTDB_TOKEN! });

// A spec is snapshotted verbatim per run, so step values are literals known
// at build time — there is no prior-step output referencing.
const itemId = "wi_123";

const spec: WorkflowSpec = {
  name: "onboard",
  steps: [
    { txn: mutation().insert("workItems", { title: "welcome", done: false }).build() },
    {
      txn: { steps: [{ op: "patch", table: "workItems", id: itemId, fields: { done: true } }] },
      retry: { maxAttempts: 5, initialRetryMs: 500, maxRetryMs: 30_000 },
      sleepBeforeMs: 60_000,
    },
  ],
};

const { id } = await db.startWorkflow(spec);    // HTTP client → { id }; the reactive RtDbClient resolves WorkflowInfo
await db.cancelWorkflow(id);                    // false for a missing/terminal run (a no-op, not an error)
const runs = await db.listWorkflows("running"); // WorkflowInfo[], newest first

// …or start one atomically inside a txn:
await db.mutate(mutation().insert("users", { name: "a" })
  .startWorkflow(spec).build());
```

Steps are ordinary declarative txns firing as the system principal (a scoped
machine token is confined at submit time, not per step); delivery is
at-least-once per step, so write idempotent step txns. A step that exhausts
its retries fails the run (terminal). `adminStartWorkflow` on the admin client
covers the admin route. The in-memory harness models the engine: it validates
the spec and advances runs on `tick()`, so workflow flows are testable with no
network.

A step can instead be an `awaitSignal` approval gate (exactly one of
`txn`/`awaitSignal` per step): `awaitSignal(name, timeoutMs?)` parks the run
in the non-terminal `waiting` state until `signalWorkflow(id, name, payload?)`
— on both the reactive and HTTP clients, `adminSignalWorkflow` on the admin
client — delivers a matching signal. The payload is latest-wins and is
recorded verbatim on the step outcome (`signal`); while waiting,
`WorkflowInfo` carries `waitingFor`/`waitedSince`. An optional `timeoutMs`
counts as a failed attempt through the step's `retry` (each re-wait is the
full timeout again, no backoff); omit it to wait forever — cancel is the
escape. The harness models the parked state on `tick()` too.

```ts
import { awaitSignal } from "@parcom/par-rt-db";

const spec: WorkflowSpec = {
  name: "gate",
  steps: [
    { txn: mutation().insert("workItems", { title: "review me" }).build() },
    awaitSignal("approve", 86_400_000), // parks `waiting` for up to 24h
  ],
};
await db.signalWorkflow(id, "approve", { approvedBy: "u1" }); // releases the gate
```

## Cascade delete & soft delete

Referential actions are declared on the CHILD table's id field — no
SQL FK; the server expands the cascade app-level inside the txn so every
cascaded row is a first-class op (op-feed, audit, webhooks, subscriptions):

```ts
const schema = defineSchema({
  projects: defineTable({ title: t.string() }),
  tasks: defineTable({
    title: t.string(),
    projectId: t.id("projects", { onDelete: "cascade" }), // or "restrict" / "setNull"
  })
    .index("by_project", ["projectId"]) // required: single-field, non-unique btree
    .softDelete(), // opt in per table: delete stamps deletedAt instead of removing
});

// setNull needs the optional shape: t.optional(t.id("projects", { onDelete: "setNull" }))

await db.mutate(mutation().delete("projects", projectId).build()); // cascades tasks
await db.mutate(mutation().undelete("tasks", taskId).build()); // restore a soft-deleted row
```

`onDelete` deletes children (`cascade`), blocks while a live child references
the row (`restrict`, Conflict), or clears the child's field (`setNull` — the
key is removed and the child's version bumps). One initiating delete may
cascade through at most 10,000 rows (Conflict + full rollback past that), and
self-reference cycles terminate. On a `.softDelete()` table, `delete` /
`deleteByQuery` stamp an internal `deletedAt` (+version) instead of removing:
the row is invisible to every read terminal, eq-lookup, and unique index,
per-id writes see NotFound, and `undelete` restores it (version+1, idempotent
on a live row, Conflict when a live row now holds its unique key, BadRequest
on a table without `softDelete`). A stamped row never triggers or receives a
cascade, and the TTL reaper always hard-deletes. Adding or changing
`onDelete` — and adding `softDelete` — is an additive schema push.

## Search

`.search(index, query, opts)` full-text queries a declared search index
(composes with `.take(n)`; an optional `filter` narrows results server-side).
The query text honors web-search operators (the server compiles it via
`websearch_to_tsquery`): a quoted phrase (`"exact phrase"`) requires the words
adjacent, a bare `or` unions alternatives, and `-term` excludes — plain terms
stay AND. An optional `mode: "trgm"` switches to case-insensitive
substring/autocomplete matching, and `snippet: true` (tsquery mode only —
rejected with `mode: "trgm"`) adds a `_searchSnippet` string to each hit: a
server-rendered excerpt with matched terms wrapped in `<mark>…</mark>`, its
document text HTML-escaped, so it can be rendered as HTML as is.

```ts
const hits = await db.query(
  api.notes.query().search("search_text", '"release plan" -draft', { snippet: true }).take(10),
);
// hits[0]._searchSnippet → e.g. "… the <mark>release</mark> <mark>plan</mark> is …"
```

## Realtime presence

Ephemeral "who is online right now" data (online indicators, cursors, typing)
that doesn't fit durable document queries uses the presence layer — on by
default on the server (`RTDB_PRESENCE_ENABLED`, default on), in-memory, connection-bound (the open
`/sync` WS *is* the liveness signal), and not committer-bound or persisted. The
reactive client exposes `presence` / `updatePresence` / `leavePresence`, and the
React hook `usePresence(room)` joins on mount, re-renders on every snapshot, and
leaves on unmount:

```tsx
import { usePresence } from "@parcom/par-rt-db/react";

function Cursors({ roomId }: { roomId: string }) {
  const { members, updatePresence, leavePresence } = usePresence(roomId);
  // members: PresenceMember[] — each carries { connectionId, user, state }
  return (
    <ul>
      {members.map((m) => (
        <li key={m.connectionId}>{m.user.email ?? m.user.kind}</li>
      ))}
    </ul>
  );
}
// updatePresence({ x: 120, y: 40, typing: true }) broadcasts on the next flush.
```

A presence state set with a ttl keeps what is left of it across a re-join: the
client joins with null and sends the state again with the remaining ttl. After
the ttl the state becomes null and the member stays.
 `updatePresence` refuses a `ttlMs` that is not a positive integer (zero,
negative, fractional or `NaN`) before it is cached or sent: the room's `onError`
listeners get `BAD_REQUEST` "ttl must be positive" and the last good state and
ttl stay.

Outside React, `presence(room, state, onUpdate, onError)` reports every
`presenceErr` to `onError`. The server cuts the room name an error
echoes to its cap, so a join refused for an oversize name is reported on the
joined room whose name starts with the echoed one. Before the first snapshot it may mean the join was
refused, or only that an update sent right behind it was: a snapshot that still
arrives is delivered, `leave()` and `leavePresence(room)` still leave, the room
is not replayed on reconnect, and the next `presence` call for it sends a new
join. Earlier handles stay attached and receive its snapshots, and each still
counts until it is released. As with any second join, one without `state` keeps
the published state, so pass a new `state` if the old one caused the refusal. Afterwards (a rate-limited
`updatePresence`, say) the membership and member list stay. Joining again without `state` keeps
the state already published. The hook's `leavePresence()` releases only that
component's join.

`presence()` returns a `PresenceHandle`: calling it stops listening, and its
`leave()` also releases that join, once. The room is left with its last join.
`leavePresence(room)` names only the room, so a repeated call releases another
caller's join. Use `leave()` wherever a room is shared. A join that got an early
`presenceErr` still counts until it is released.

`InMemoryRtDbClient` mirrors `PresenceRooms` so app-level presence flows are
exercisable in unit tests with no network. See FEATURE_MATRIX #25 and the
top-level [`README.md`](../README.md#realtime-presence).

## Schema migration

Destructive/type-changing schema transformations (rename, type coercion, removal,
default backfill) are a deliberate admin operation separate from the additive
`pushSchema`. Build a `Migration` and apply it (or dry-run first) via the admin
client — `POST /admin/db/{db}/migrate` runs the directives transactionally inside
the committer, so live queries, the op feed, audit, and webhooks all fire.

```ts
import { Migration } from "@parcom/par-rt-db";

const result = await admin.migrate("kanban", new Migration()
  .renameField("items", "title", "summary")
  .changeType("items", "order", { type: "string" }, "toString", "0")
  .setDefault("items", "status", "backlog")
  .dryRun()                       // preview first — returns the report + derived schema
  .build());
if (result.applied) { /* … */ }   // re-run without .dryRun() to apply
```

`changeType` takes a closed `cast` (`toString`/`toNumber`/`toInt64`/`toBoolean`);
the optional `default` substitutes for un-coercible rows (without it a single bad
value rolls the whole migrate back atomically). `evalExprTyped` (preferred) and the
legacy raw-SQL `evalExpr` are the scoped escape hatch (one table's `doc` jsonb,
no joins/DDL). The legacy form is root-admin-key only, and the server refuses it
with `400 BAD_REQUEST` unless its database role is confined — the shipped
Compose connects as the superuser. See
[`docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md`](../docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md).

## Change feed

`RtDbHttpClient.streamChanges()` wraps the durable per-db change feed
(`GET /api/db/{db}/changes`, machine tokens only) in an auto-resuming async
iterator, for HTTP-only consumers that can't hold a WebSocket open:

```ts
const feed = client.streamChanges({ since: savedCursor, pollIntervalMs: 1_000 });
for await (const op of feed) {
  processOp(op);
  savedCursor = feed.cursor; // persist wherever restart-resume durability lives
}
```

With no `since` the stream starts at the oldest op the server retains. An
explicit `since: 0` is a position and expires once the log has been trimmed.
`feed.cursor` is `undefined` until the first page when `since` was omitted.

Each poll fetches one page with `since = feed.cursor`, yields its ops one by
one, and advances `feed.cursor` to the last yielded op's `seq`; the caller
owns persisting the cursor across restarts. A failed poll retries from the
same cursor on a jittered exponential backoff (`backoffBaseMs`/`backoffMaxMs`),
so an error never skips or replays an op; an empty page waits
`pollIntervalMs`. `CURSOR_EXPIRED` (cursor older than retention) and a
mid-stream `logId` change (the db was dropped and recreated — seqs restarted)
are terminal: the error is thrown and the iteration ends, mirroring
`rtdb changes --follow` — never a silent resync. To resync, call `listChanges()`
with no `since` and keep its `head` and `logId`, re-read the data you mirror,
then stream from `since: head`. Stop by breaking out of the
`for await`, aborting `signal`, or calling `.stop()`.

Over the WebSocket, `subscribeChanges(opts, onBatch, onError)` pushes the same
feed. `changes(opts)` is its async-iterator form, which ends on `close()`. A
callback subscription is kept and resumes after the next `connect()`. A batch
whose callback threw counts as delivered: it is acked and not sent again.

## File storage

Both the one-shot `RtDbHttpClient` and the reactive `RtDbClient` (delegating to
HTTP) expose file storage; `InMemoryRtDbClient` mirrors it in memory. A
`RtDbClient` with a `ws` or `wss` url uses `http` or `https` for these calls:

```ts
const { id } = await db.upload(bytes, "image/png");   // → { id, sha256, size, contentType }
db.getUrl(id);                                         // public URL for <img src> — no fetch
db.transformUrl(id, { w: 128, fit: "cover" });         // same URL with image-transform params — no fetch
const meta = await db.getFileMetadata(id);             // { id, sha256, size, contentType?, creationTime }
const { url, expiresAt } = await db.getSignedUrl(id, 3600);  // signed, time-limited public URL
await db.deleteFile(id);                               // revokes the public URL
```

`upload` POSTs raw bytes to `POST /api/storage/{db}` (the client injects its own
db); `getUrl` returns `${url}/storage/${id}` for the browser to fetch with no
token; `getSignedUrl` calls `GET /api/storage/{db}/{id}/signed-url?ttlSeconds=`
to mint an HMAC-signed, time-limited public URL. Storage is HTTP-only (no
reactive updates).

## Errors

Every failure, over WebSocket, HTTP or the in-memory client, is thrown as an
`RtDbError` with a stable `code` (the `RtDbErrorCode` union, generated from
`wire-corpus/error-codes.json`) and a human-readable `message`. `retryAfter`
(seconds to wait) is set on `RATE_LIMITED` only, and `status` carries the HTTP
status when the error came from an HTTP response.

```ts
import { RtDbError } from "@parcom/par-rt-db";

try {
  await db.mutate(mutation().delete("items", "i1").build());
} catch (err) {
  if (err instanceof RtDbError && err.code === "RATE_LIMITED") {
    await new Promise((r) => setTimeout(r, (err.retryAfter ?? 1) * 1000));
  } else if (err instanceof RtDbError && err.code === "PRECONDITION_FAILED") {
    // an expectVersion / expectAbsent / expectFields / expectBefore guard failed
  } else {
    throw err;
  }
}
```

Codes: `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, `SCHEMA_VIOLATION`,
`PRECONDITION_FAILED`, `BAD_REQUEST`, `INTERNAL`, `RATE_LIMITED`, `CONFLICT`,
`QUOTA_EXCEEDED`, `UNSUPPORTED_PROTOCOL`, `CURSOR_EXPIRED`, `READ_ONLY` and
`OVERLOADED`. `retryOnPrecondition` is a bounded helper for read-modify-write
loops and the SDK's only automatic retry. A request that exceeds
`requestTimeoutMs` throws `RtDbDeadlineError`, a separate client-local class
that does not extend `RtDbError`. The deadline covers the
response body, except that a successful `exportDbStream` or `downloadBackup`
reply is under it only until its headers arrive.

When the server rejects the credential of a `RtDbClient`, its waiting
mutation, schedule and workflow calls fail with `UNAUTHORIZED` or `FORBIDDEN`.
A call that was already sent may still have been applied. `close()`,
`setToken()` and a dropped connection fail calls with `INTERNAL`.

## In-memory test client

`InMemoryRtDbClient` (`src/in_memory/`) is an in-memory implementation of the
client surface for unit tests — no server, no Postgres. It mirrors the schema,
query, and transaction semantics, including cursor pagination, so app code can
exercise the full DSL against it directly. Storage is partially mirrored:
`upload`, `deleteFile`, `getFileMetadata`, and `getUrl` work in memory
(`getUrl` returns a synthetic URL); the transform and signed-URL variants do
not.

`RtDbClient` also accepts an opt-in `optimisticUpdates` option that applies
mutations to local state before the server confirms them.
The next `queryUpdate` replaces the overlay; a confirmation that no
`queryUpdate` preceded (a replayed idempotency key) reverts it.

## API reference

The generated API reference covers every exported TypeScript and React symbol:
run `make ts-client-doc` from the repository root, then open
`docs-api/index.html`. The walkthroughs above remain the
recommended starting point for common client, query, migration, admin, and
React-hook flows.
Published reference: https://paulrobello.github.io/par-rt-db/ts/

## Development

The full gate runs from the **repo root** and covers all packages; see
[Verification gates](../README.md#verification-gates) for what each stage
checks and how the packages fit together.

```sh
# from the repo root — fmt-check + lint + typecheck + test across all packages
make checkall
make env-drift-check   # confirms RTDB_* keys stay in sync across .env.example, compose, and source
```

`ts-client` also has its own `Makefile` with the same standard targets
(`fmt`, `fmt-check`, `lint`, `typecheck`, `test`, `build`, `checkall`) scoped
to this package, for iterating without the full gate. Its live-server
integration suite is opt-in and separate from `make test` — it needs a
running server (`RTDB_TEST_SERVER_URL` + `RTDB_TEST_ADMIN_KEY`):

```sh
# from ts-client/
make test-integration
```

A separate manual gate runs the reactive client under the **bun** runtime —
the cookie-less `setToken()` + `connect()` shape used by scripts and CLIs —
provisioning its own database and performing one `mutate()` round trip over
the live socket (the regression gate for the cookie-mode dial fix):

```sh
# from ts-client/ — needs a running server
RTDB_TEST_SERVER_URL=http://127.0.0.1:8300 RTDB_TEST_ADMIN_KEY=... make test-bun
```
