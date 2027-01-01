# swift-client — ParRtDbClient

Swift client for [par-rt-db](../README.md): the fifth implementation of the wire
contract (after the server, ts-client, rust-client, and python-client). One
UI-free core package (`ParRtDbClient` — wire types, query/mutation/schema DSLs,
one-shot HTTP client, admin client + migrate DSL, reactive WebSocket client)
plus a thin SwiftUI package (`ParRtDbUI` — an `@Observable LiveQuery` wrapper).
Design and scope:
[docs/superpowers/specs/2026-08-18-swift-client-design.md](../docs/superpowers/specs/2026-08-18-swift-client-design.md).

## Table of Contents

- [Requirements](#requirements)
- [Installation (Swift Package Manager)](#installation-swift-package-manager)
- [Quick start](#quick-start)
  - [One-shot HTTP: query + mutate](#one-shot-http-query-mutate)
  - [Reactive: `RtDbClient` + `LiveQuery` in SwiftUI](#reactive-rtdbclient-livequery-in-swiftui)
- [DSL examples](#dsl-examples)
  - [Query DSL (`TableQuery`)](#query-dsl-tablequery)
  - [Mutation DSL (`MutationBuilder`)](#mutation-dsl-mutationbuilder)
  - [Durable workflows](#durable-workflows)
  - [Schema DSL (`SchemaBuilder`)](#schema-dsl-schemabuilder)
    - [Computed fields (`ValueExpr`)](#computed-fields-valueexpr)
- [Transaction deadlines](#transaction-deadlines)
- [Storage](#storage)
- [Admin client](#admin-client)
- [Error handling](#error-handling)
- [In-memory engine](#in-memory-engine)
- [API reference](#api-reference)
- [Testing](#testing)
- [Coverage: v1 surfaces vs deferred](#coverage-v1-surfaces-vs-deferred)
- [License](#license)

## Requirements

- Swift 6 (Swift concurrency in strict mode; `swift-tools-version:6.0`)
- iOS 17+ / macOS 14+ (the `@Observable` macro requires it)
- Zero third-party runtime dependencies — Foundation (+ `Observation` in `ParRtDbUI`) only. The `swift-docc-plugin` (1.5.0+) is a dev-only dependency for building the documentation archive, not a runtime link.
- Building/linting from the repo: `swiftformat` and `swiftlint` on PATH
  (`brew install swiftformat swiftlint`)

## Installation (Swift Package Manager)

The package is published from this repository by git tag. Depend on an exact
release version from Swift Package Manager (the corresponding git tag is
`vX.Y.Z`):

```swift
// in your Package.swift
dependencies: [
    .package(url: "https://github.com/paulrobello/par-rt-db", exact: "X.Y.Z"),
],
targets: [
    .target(name: "MyApp", dependencies: [
        .product(name: "ParRtDbClient", package: "par-rt-db"),
        .product(name: "ParRtDbUI", package: "par-rt-db"),   // if you use LiveQuery
    ]),
],
```

Replace `X.Y.Z` with the release version you want, for example `1.0.2`;
SwiftPM resolves it against the corresponding `v1.0.2` tag. In an Xcode app
project, choose File → Add Package Dependencies…, paste
`https://github.com/paulrobello/par-rt-db`, and select the exact release tag.

For local development, point SwiftPM at a checkout instead of a tag. The path
must be the repository root (where the package manifest now lives):

```swift
dependencies: [
    .package(path: "../par-rt-db"),
],
targets: [
    .target(name: "MyApp", dependencies: [
        .product(name: "ParRtDbClient", package: "par-rt-db"),
        .product(name: "ParRtDbUI", package: "par-rt-db"),   // if you use LiveQuery
    ]),
],
```

## Quick start

### One-shot HTTP: query + mutate

`RtDbHttpClient` is an actor — one instance per database, bearer-token
authorized. Queries are built with `TableQuery`, decoded either as the raw
`JSONValue` payload or into your own `Codable` model via `run(_:as:)`.

```swift
import ParRtDbClient

struct TaskDoc: Codable, Sendable, Identifiable {
    var _id: String
    var title: String
    var done: Bool
    var priority: Double?
    var id: String { _id }
}

let http = RtDbHttpClient(url: "https://rtdb.example.com", db: "myapp", token: token)

// Typed query: the query's own terminal picks the decode shape.
let openTasks = try TableQuery("tasks")
    .withIndex("by_done")
    .eq(.bool(false))
    .order(.asc)
    .take(20)
    .build()
let tasks: [TaskDoc] = try await http.run(openTasks, as: [TaskDoc].self)

// Point read, decoded (nil when absent) — or use http.get(_:_) for the raw JSONValue?.
let got = try TableQuery("tasks").get(id).build()
let doc: TaskDoc? = try await http.run(got, as: TaskDoc?.self)

let txn = try MutationBuilder()
    .insert("tasks", ["title": .string("Buy milk"), "done": .bool(false)])
    .build()
let results: [StepResult] = try await http.mutate(txn)   // one result per step
```

### Reactive: `RtDbClient` + `LiveQuery` in SwiftUI

`RtDbClient` (also an actor) owns one `/sync` WebSocket: it authenticates,
heartbeats, reconnects with jittered backoff, replays subscriptions after
reconnect, and deduplicates subscriptions by canonical query shape — multiple
`subscribe` calls for the same shape share one server subscription.

A rejected credential is terminal: after a `4401` close, or a handshake
`authErr` with code `UNAUTHORIZED` or `FORBIDDEN`, the client moves to `.closed`
and never redials. An `authErr` with any other code (rate limit, unknown
database, unsupported protocol version, and so on) is transient: the client
moves to `.reconnecting` and redials on the normal backoff. Calls that a
rejection fails carry `UNAUTHORIZED` or `FORBIDDEN` (a bare `4401` is
`UNAUTHORIZED`); a call already sent may still have been applied.

The reconnect backoff restarts from its base only after a session has stayed
authenticated for 5 seconds, so a server that accepts and then drops is redialed
at a growing delay.

The server accepts frames up to 64 KiB. A larger call, subscription, presence
join or update, or change feed is refused locally with `.badRequest` and is
never registered or queued; an oversize token closes the client.

The server closes a connection that sends more than 200 frames in 10 s. The
client counts every frame it sends, and once 150 went out in the last 11 s
further frames wait, in call order, until the window frees; below that nothing
is delayed, and heartbeats never wait. A reconnect replays its registrations
ahead of the queued calls under the same budget. A call still waiting when the
connection drops was never sent, so it goes out on the next session. Cancelling
the task of a call that has not been sent withdraws it, including from the
offline queue.

```swift
import ParRtDbClient
import ParRtDbUI
import SwiftUI

let client = RtDbClient(
    url: "https://rtdb.example.com",          // http(s):// is converted to ws(s):// + /sync
    db: "myapp",
    getToken: { await TokenStore.shared.rtdbToken() },   // re-fetched on every (re)connect
    transportFactory: { _ in URLSessionWebSocketTransport() }
)
await client.connect()
```

`LiveQuery<T>` (from `ParRtDbUI`) pumps one subscription's snapshots into
observable state on the main actor:

```swift
struct TaskListView: View {
    @State private var live: LiveQuery<[TaskDoc]>

    init(client: RtDbClient, query: Query) {
        _live = State(initialValue: LiveQuery(client: client, query: query))
    }

    var body: some View {
        switch live.state {
        case .pending:
            ProgressView()
        case .failed(let error):
            ContentUnavailableView("Query failed", systemImage: "exclamationmark.triangle",
                                   description: Text(error.message))
        case .value(let tasks):
            List(tasks) { task in Label(task.title, systemImage: task.done ? "checkmark.circle" : "circle") }
        }
    }
}

// Usage: TaskListView(
//     client: client,
//     query: try TableQuery("tasks").withIndex("by_done").eq(.bool(false)).build()
// )
```

For non-SwiftUI callers, use the subscription handle directly:

```swift
let sub: Subscription<[TaskDoc]> = try await client.subscribe(openTasks, as: [TaskDoc].self)
for await snapshot in sub.stream {
    switch snapshot {
    case .pending: break                       // never yielded by stream, only in `current`
    case .value(let docs): print(docs)
    case .failed(let error): print(error)
    }
}
await sub.cancel()     // refcounted: the server unsubscribes when the last handle drops
```

Mutations, scheduling, and workflows also run over the WS client
(`mutate(_:idempotencyKey:)`, `schedule(_:when:)`, `cancelSchedule(_:)`,
`pauseSchedule(_:)`, `resumeSchedule(_:)`, `listSchedules()`,
`startWorkflow(_:)`, `cancelWorkflow(_:)`, `signalWorkflow(_:name:payload:)`,
`listWorkflows()`).

Presence rooms (ENH-015): `presence(room:state:)` joins (or attaches to) a
room and returns a `PresenceHandle` whose `current`/`stream` carry
`PresenceSnapshot` — `.pending` until the first `presenceSnapshot`, then
`.members([PresenceMember])`, or `.rejected` on a `presenceErr` before that.
The server cuts the room name an error
echoes to its cap, so a join refused for an oversize name is rejected on the
joined room whose name starts with the echoed one. Such an error may answer
the join or an update sent behind it, so the room is kept and can be left: a later snapshot makes the membership normal, a
reconnect does not replay the room until then. Joining again sends a new join:
earlier handles return to `.pending`, share it, and each still counts until it
is released, so a caller that joins again without `leave()` holds two. A join
without `state` keeps the published one, so pass a new `state` if the old one
caused the refusal. A later `presenceErr` (for example `RATE_LIMITED` on a burst of updates) is
yielded on `stream` as `.rejected` while the membership stands and `current`
keeps the member list. An `updatePresence` refused locally is reported the same
way.
Joined rooms replay with their freshest state on every reconnect;
`updatePresence(room:state:ttlMs:)` broadcasts a new per-connection state
(`ttlMs` heartbeats the state; nil means no expiry) and
`leavePresence(room:)` leaves the room by name, whoever joined it.
`PresenceHandle.leave()` releases only that join, and the room is left when no
other join holds it. Stopping a handle's stream only stops listening.

A presence state set with a ttl keeps what is left of it across a re-join: the
client joins with null and sends the state again with the remaining ttl. After
the ttl the state becomes null and the member stays.
 `updatePresence(room:state:ttlMs:)` refuses a `ttlMs` of zero before it is
cached or sent, reported like an `updatePresence` refused locally, and the last
good state and ttl stay.

```swift
let room = await client.presence(room: "doc:1", state: .object(["mode": .string("edit")]))
if case .members(let members) = room.current { print(members.map(\.connectionId)) }
await client.updatePresence(room: "doc:1", state: .object(["mode": .string("view")]))
await client.leavePresence(room: "doc:1")
```

Optimistic updates (off by default — `RtDbClientConfig.optimisticUpdates`):
with the flag on, every `mutate` overlays its projected effect on each
matching subscription immediately (synthetic `__optimistic__` ids for
inserts), reconciles to the authoritative `queryUpdate`, and rolls back to
the last server value on a `mutateOk` that no `queryUpdate` preceded,
`mutateErr`, a disconnect-reject, or `close()`. The
projection is conservative — only unambiguous `collect`/`take`/`get`/filter-
delete shapes overlay; everything else waits for server truth.

Offline mutation replay is opt-in (`RtDbClientConfig.offlineQueue`, default
`false`). Enable it on the WebSocket client:

```swift
var config = RtDbClientConfig()
config.offlineQueue = true
// config.offlineQueueTtlMs = 300_000 // five-minute default
let client = RtDbClient(
    url: "https://rtdb.example.com", db: "myapp",
    getToken: { await TokenStore.shared.rtdbToken() },
    config: config,
    transportFactory: { _ in URLSessionWebSocketTransport() }
)
let queue = await client.getOfflineQueueStatus()
print(queue.depth, queue.oldestAgeMs as Any) // nil age when empty
```

Offline calls and sent-but-unacknowledged mutations replay in original call
order after authentication. Each retains its original idempotency key, with a
UUID-based key minted when omitted, so the server can deduplicate retries.
Calls remain suspended until acknowledged, rejected by the server, expired, or
the client closes or the credential is rejected. Expiry is lazy on enqueue, status
reads, disconnect, and replay. Age is measured from the original call, not the
last replay. The default TTL matches the server's five-minute dedup TTL. If you
customize either TTL, keep the queue TTL no longer than the server's dedup TTL.
The queue is memory-only and is lost with the client process. HTTP mutations
are unchanged. When disabled, the existing pre-auth buffer remains, but dropped
in-flight mutations are not automatically replayed and no keys are minted.

A send that fails may still have reached the server. With either setting, the
call then fails with `connection closed before acknowledgment` unless it is a
mutation carrying an idempotency key; schedule and workflow calls never carry
one.

On the HTTP client, `changes()` without `since` starts at the oldest retained
op, while `changes(since: 0)` is a position and throws `CURSOR_EXPIRED` once the
log is trimmed. To resync after that error, call `changes()` and keep its `head`
and `logId`, re-read the mirrored data with queries, then resume from `head`.

## DSL examples

Numeric convention: the query and mutation builders take `Int` for numeric
arguments and throw `RtDbError(.badRequest)` from `build()` on values outside
the wire's `UInt32` range, while the schema DSL takes the exact wire types
(`UInt32`/`Int64`) directly.

### Query DSL (`TableQuery`)

```swift
// Index + eq prefix + range bound + order + take
let q1 = try TableQuery("items")
    .withIndex("by_priority").eq(.string("p1")).gte(.int(2)).lt(.int(10))
    .order(.desc).take(50).build()

// Every terminal is supported: get / collect / take / unique / first / count /
// distinct / aggregate (optionally grouped) / paginate / search / vectorSearch / hybridSearch
let page = try TableQuery("items").withIndex("by_priority").order(.asc)
    .paginate(cursor: nil, numItems: 20).build()
let pageResult: Paginated<TaskDoc> = try await http.run(page, as: Paginated<TaskDoc>.self)

// Full-text search; vector + hybrid search. `snippet: true` is tsquery-mode
// only, and trgm mode requires the index to have been pushed with
// `trgm: true` (otherwise the server rejects the query with `BAD_REQUEST`).
let tsquery = try TableQuery("items")
    .search("by_title", "database notes", snippet: true).build()
let trgm = try TableQuery("items")
    .search("by_title", "database notes", mode: .trgm).build()
let near = try TableQuery("items").vectorSearch("embedding", vector, limit: 10).build()
let fused = try TableQuery("items").hybridSearch("database notes", vector, limit: 10).build()

// Db-side filter predicate (eq/neq/gt/gte/lt/lte/in/or/and/not/contains/exists)
let done = try TableQuery("tasks")
    .filter(.and(exprs: [
        .eq(field: "status", value: .string("done")),
        .gt(field: "priority", value: .int(1)),
    ]))
    .build()

// Field projection: keep the listed user fields per result doc (system fields
// always kept; .fields() with no names = ids-only view; unknown = badRequest)
let titles = try TableQuery("tasks").fields("title", "status").build()

// Server-side lookup expansion: resolves a declared Id/Optional<Id>/Array<Id>
// field into the referenced document(s) under the `as` key on each result doc
// — N+1-free joins in one round trip, with per-row authorization applied on
// the server. Legal with every doc-returning terminal; count/distinct/
// aggregate reject it; .fields() may name the alias (cap: per-parent joined
// row cap for an id-array lookup, default 100, hard max 1000).
let enriched = try TableQuery("posts")
    .lookup(field: "authorId", table: "users", as: "author")
    .lookup(field: "tagIds", table: "tags", as: "tags", cap: 20)
    .build()

// Terminal-combination rules are enforced client-side at build(), with the
// server's verbatim messages (e.g. "first cannot be combined with take").
```

### Mutation DSL (`MutationBuilder`)

All 20 step ops: `insert`, `insertMany`, `patch`, `replace`, `delete`, `undelete`,
`expectVersion`, `expectFields`, `expectBefore`, `expectAbsent`, `expectNoMatch`, `upsert`, `upsertMany`, `adjustCounter` (atomic bounded
counter update — see
[`../docs/atomic-counter.md`](../docs/atomic-counter.md)), `patchByQuery`,
`deleteByQuery`, `schedule`, `cancelSchedule`, `startWorkflow`,
`cancelWorkflow`.

```swift
let txn = try MutationBuilder()
    .expectVersion("tasks", id, 3)
    .patch("tasks", id, ["done": .bool(true)])
    .insert("audit_log", ["what": .string("task_done")])
    .build()
let results = try await http.mutate(txn)

// Bulk by filter, capped at the server's per-step limit (truncated result)
let bulk = try MutationBuilder()
    .patchByQuery("tasks", filter: .eq(field: "status", value: .string("stale")),
                  patch: ["archived": .bool(true)])
    .build()

// Execution-time-relative sweep: .olderThan matches rows whose epoch-ms
// field is strictly older than now − ms, with the cutoff derived from the
// clock at each execution — a scheduled txn carrying it stays fresh on
// every fire with no client re-scheduling. By-query-only: read/query
// filters, authorize predicates, partial-index `where` predicates, and
// computed `case` whens reject it; the field must be a declared
// number/int64 field with ms >= 0.
let sweep = try MutationBuilder()
    .deleteByQuery("sessions",
                   filter: .olderThan(field: "claimExpiresAt", ms: 0))
    .build()
```

### Durable workflows

A workflow step is either a txn or an `awaitSignal` wait (exactly one per
step). `WorkflowStepSpec.awaitSignal(name:timeoutMs:retry:sleepBeforeMs:)`
builds the wait variant — an approval gate that parks the run in the
non-terminal `waiting` state until a matching signal arrives;
`signalWorkflow(_:name:payload:)` on the HTTP, WS, and admin clients delivers
it (latest-wins payload, recorded on the step outcome as `signal`; typed
NOT_FOUND/CONFLICT rejections on unknown id / not waiting / name mismatch).
An optional `timeoutMs` counts as a failed attempt through the step's
`retry` (each re-wait is the full timeout again, no backoff); nil waits
forever — cancel is the escape. While waiting, `WorkflowInfo` carries
`waitingFor`/`waitedSince`. The in-memory engine models the parked state on
`tick()` too.

```swift
let step = try WorkflowStepSpec.awaitSignal(name: "approve", timeoutMs: 86_400_000)
let runId = try await http.startWorkflow(WorkflowSpec(name: "gate", steps: [step]))
try await http.signalWorkflow(runId, name: "approve", payload: .object(["approvedBy": .string("u1")]))
```

### Schema DSL (`SchemaBuilder`)

```swift
let schema = SchemaBuilder()
    .table("projects") { t in
        t.field("name", .string)
            .field("slug", .string)
            .index("by_slug", on: ["slug"]).unique()
    }
    .table("tasks") { t in
        t.field("title", .string)
            .field("done", .boolean)
            .field("priority", .optional(.number))
            .field("project", .id("projects"))
            .field("assignee", .string)
            .field("expiresAt", .number)
            .field("updatedAt", .number)
            .index("by_done", on: ["done"])
            .index("by_project", on: ["project"])
            .index("by_expires_at", on: ["expiresAt"])   // ttl requires an index on its field
            .ttl("expiresAt", defaultDurationMs: 3_600_000)
            .updatedAtField("updatedAt")   // server stamps epoch-ms on every write
            .ownerField("assignee")
            .softDelete()
    }
    .build()

// Push is an admin route — a machine-token HTTP client gets 403.
let admin = RtDbAdminClient(url: "https://rtdb.example.com", adminKey: adminKey)
try await admin.pushSchema(db: "myapp", schema: schema)
let diff = try await admin.previewSchema(db: "myapp", schema: schema)   // advisory diff, applies nothing
```

The full `FieldType` set is supported (15 variants — including `int64`, `bytes`,
`any`, `record`, `vector`, `literal`, `union`, `array`, `object`), plus search
indexes (`searchIndex(_:on:language:)`, chain `.trgm()` to add the trigram GIN
that `mode: .trgm` search requires), vector indexes
(`vectorIndex(_:on:dimensions:filterFields:metric:)`), partial indexes
(`whereClause(_:)`), `collaboratorsField`, `authorize(_:)`, `defaults(_:)`,
`computed(_:_:)` (server re-derives the named field from a `ValueExpr` on every
write — client-supplied values never survive, and a null result removes the
key), `updatedAtField(_:)` (server stamps the named `number`/`int64` field with
epoch-ms on every write, overwriting any client value),
`autoIncrementField(_:)` (server stamps the named `int64` field with the next
per-table counter value on insert, overwriting any client value; immutable
after insert), and `onDelete` on id fields
(`.id("projects").onDelete(.cascade)`).

#### Computed fields (`ValueExpr`)

`.computed(name, expr)` declares a write-maintained derived field. The
expression grammar is the same typed `ValueExpr` the migrate `evalExprTyped`
builder uses — field reads are text extraction, arithmetic is IEEE-double with
null propagation, `concat` skips nulls, and `caseExpr` branches on the query
DSL's filters. Two examples:

```swift
.table("users") { t in
    t.field("first", .string)
        .field("last", .string)
        .field("fullName", .string)   // "Ada Lovelace" — re-derived on every write
        .index("by_fullName", on: ["fullName"])
        .computed("fullName", .concat(parts: [
            .field(field: "first"),
            .literal(value: .string(" ")),
            .field(field: "last"),
        ]))
}
.table("posts") { t in
    t.field("title", .string)
        .field("slug", .optional(.string))   // null result removes the key
        .computed("slug", .lower(value: .trim(value: .field(field: "title"))))
}
```

The expression may reference only declared NON-computed fields (push validation
rejects undeclared references, computed-on-computed chains, and a
statically-known result kind the field type does not accept — wrap arithmetic
feeding an `int64` field in `.cast(value: expr, to: .toString)`, since int64
travels as a decimal string on the wire). An evaluation error (division by
zero, a bad cast) fails the write with BAD_REQUEST naming the field. A
`renameField` migration rewrites the expression's references with the field.

## Row-field guards

Transactions support `.expectFields(table, id, expected)` with `FieldExpectation` assertions. The guard checks selected values without writing the live row or advancing its version. Unasserted fields may change. See [the shared contract](../docs/transaction-field-guards.md) for paths, bounds, visibility, deadlines and replay behavior.

## Transaction deadlines

Transactions support `.expectBefore(deadlineMs)` to require the authoritative clock to precede an exclusive epoch-ms deadline at execution and the final commit decision. Expiry rolls back all effects with `PRECONDITION_FAILED`. Pair a stored lease deadline with version/ownership guards. The in-memory engine uses its injected clock. See [transaction deadlines](../docs/transaction-deadlines.md).

## Storage

`RtDbHttpClient` carries the full file-storage surface (HTTP-only, like the
server):

```swift
let id = try await http.upload(pdfData, contentType: "application/pdf")  // -> file id
let publicUrl = http.getUrl(id)                          // no request — opaque public URL
let signed = try await http.getSignedUrl(id, ttlSeconds: 300)   // HMAC time-limited URL
let thumb = http.transformUrl(id, width: 256, fit: .cover, format: .jpeg)  // read-time image transform
let meta: JSONValue = try await http.getFileMetadata(id) // {id, sha256, size, contentType?, creationTime}
try await http.deleteFile(id)                            // idempotent; revokes the public URL
```

## Admin client

`RtDbAdminClient` (an actor, like `RtDbHttpClient`) keys the whole `/admin/*`
control plane with the instance admin key — the Swift mirror of the rust
client's admin surface: database lifecycle (create/delete/clone/export/
import), the schema plane (push/preview/get/history/restore), declarative
migrations, tokens + allowlist + admins, metrics/hot-config/op-feed/audit/
sessions/merge-users, owner-bypass admin query/mutate, explain + slow
queries, backups, webhooks + deliveries, and the admin views of workflows,
schedules, and file storage.

```swift
let admin = RtDbAdminClient(url: "https://rtdb.example.com", adminKey: adminKey)

try await admin.createDb("myapp")
try await admin.pushSchema(db: "myapp", schema: schema)

// Declarative migration: preview first, then apply.
let migration = Migration()
    .renameField("tasks", from: "done", to: "isDone")
    .setDefault("tasks", field: "priority", value: .int(0))
let directives = migration.build()
let preview = try await admin.migrateSchema(db: "myapp", directives: directives, dryRun: true)
if preview.schema.tables["tasks"] != nil {   // dry-run derives the shape, commits nothing
    _ = try await admin.migrateSchema(db: "myapp", directives: directives, dryRun: false)
}

let metrics = try await admin.metrics()            // counters, gauges, latency percentiles
let tokens = try await admin.listTokens("myapp")   // minted machine tokens

// Partial updates that can clear a field take a FieldEdit: .unchanged (the
// default), .clear (JSON null) or .set(value).
_ = try await admin.updateToken(tokens[0].id, owner: .set("alice"))
_ = try await admin.updateToken(tokens[0].id, owner: .clear)   // drops the owner scope
```

The `Migration` builder queues every directive kind — `renameField`,
`renameTable`, `changeType` (with a `Cast` + optional substitution default),
`dropField`, `dropTable`, `dropIndex`, `setDefault`, and `evalExpr` in both
the legacy raw-SQL form and the typed `ValueExpr` grammar (ENH-020 — field
reads, literals, concat/arithmetic, `coalesce`, text ops, closed casts,
`now`, and `case`/`when` branches; no raw-SQL escape). The legacy form is
root-admin-key only, and the server refuses it with `400 BAD_REQUEST` unless
its database role is confined — the shipped Compose connects as the
superuser. `build()` yields the
directives for `migrateSchema`; `buildRequest()` wraps them with the dry-run
flag.

## Error handling

Every failure is the standard `RtDbError` envelope — `{code, message}` (plus
`retryAfter` seconds on `.rateLimited`), with every `ErrorCode` in `wire-corpus/error-codes.json`. The
HTTP client decodes the envelope on any non-2xx and never leaks raw response
bodies into thrown errors; the WS client surfaces `subscribeErr`/op-error
frames the same way. A `subscribeErr` with `.rateLimited`, `.internal` or
`.overloaded` is not surfaced: the subscription stays registered and is sent
again on the same connection with the reconnect backoff. Any other code ends
it. A reply the client cannot decode (an unknown error code, an extra field
inside the error object, or a field with an unexpected shape; an extra field in
the frame itself is ignored) fails its call, subscription or feed with
`.internal`; a call that got such a success frame may have been applied. A
handshake `authErr` is not thrown: it drives the connection state (see the
reactive client section).

```swift
do {
    let tasks: [TaskDoc] = try await http.run(openTasks, as: [TaskDoc].self)
} catch let error as RtDbError {
    switch error.code {
    case .unauthorized: await TokenStore.shared.refresh()   // then retry
    case .preconditionFailed: break                          // OCC conflict — rebuild and retry
    case .rateLimited: if let wait = error.retryAfter { /* back off `wait` seconds */ }
    default: break
    }
}

// Optimistic-concurrency retry helper (also available as http.mutateWithRetry):
let result = try await retryOnPrecondition {
    try await http.mutate(rebuiltTxn)
}
```

## In-memory engine

`InMemoryRtDbClient` (`Sources/ParRtDbClient/InMemoryEngine.swift`) mirrors the
server's DSL, step-result, and system-field semantics without a network or a
database — useful for unit tests and previews. It runs the same
`wire-corpus/semantics/` and `wire-corpus/golden-vector.json` corpora as the
other four client implementations.

A TTL expiry blocked by an `onDelete` restrict child deletes nothing, including
rows its cascade reached first.

```swift
let engine = InMemoryRtDbClient()
try engine.pushSchema(schema)
let results = try engine.mutate(txn)          // synchronous — no I/O
let value = try engine.query(openTasks)        // raw JSONValue result
```

## API reference

The generated DocC reference covers the public `ParRtDbClient` API. From the
repository root, run `make swift-client-doc`, then open the generated archive
under [`docs-api`](docs-api). The examples above remain the recommended
starting point for common client, HTTP, WebSocket, and in-memory flows.
Published reference: https://paulrobello.github.io/par-rt-db/swift/


## Testing

- `swift test` from `swift-client/` (Swift Testing framework): wire-type
  round-trips, DSL builder shapes, URLProtocol-mocked HTTP + admin tests,
  fake-transport WS tests, in-memory engine tests, and `LiveQuery` main-actor
  tests.
- The wire layer runs the shared [`wire-corpus/wire-corpus.json`](../wire-corpus/wire-corpus.json)
  parity corpus (ARC-008): every message/user/schedule/query/migrate section
  must round-trip value-identically, and every `rejects_*` section must be
  rejected.
- The in-memory engine runs both behavioral corpora against every case in
  [`wire-corpus/semantics/`](../wire-corpus/semantics) (ENH-023 — per-case
  schema/seed/op/expect with `normalize` projection, `unordered` multiset
  compare, `$idRef` substitution, the `$prev` paginate sentinel, and
  error-code assertions) and every case in
  [`wire-corpus/golden-vector.json`](../wire-corpus/golden-vector.json)
  (QA-001 — over the shared seeded dataset), the same fixtures the server and
  the ts/rust/python engines execute; the server is the source of truth for
  every expected value.
- Live-server integration tests ship in the suite (`LiveIntegrationTests`):
  `httpPushQueryMutateRoundTrip` (schema push, inserts, ordered scan, count
  terminal, blob upload/serve round trip, error envelope against a real
  server) and `wsSubscribeReceivesLiveUpdate` (WS subscription fed by a
  second writer's mutation). They follow the repo convention — opt-in via the
  `RTDB_TEST_SERVER_URL` + `RTDB_TEST_ADMIN_KEY` environment variables pointing
  at a running dev server (`make dev-db-up` + `cd server && RTDB_WAKE_SWEEP_INTERVAL_SECS=0 cargo run`); unset,
  they are skipped cleanly.
- From the repository root on macOS, run `make swift-client-test` for the full
  suite or `make swift-client-checkall` for formatting, linting, building, and
  testing. The root sweeps skip Swift on Linux. The macOS CI job runs only
  `GoldenVectorTests`, not the WebSocket, change-feed, offline-queue, or
  schema tests.

## Coverage: v1 surfaces vs deferred

| Surface | Status |
| --- | --- |
| Wire types — fifth implementation of the contract | ✅ (+ `wire-corpus.json` parity runner, ARC-008) |
| Query DSL — every terminal incl. `search`/`vectorSearch`/`hybridSearch`/`paginate`/`aggregate`/`distinct` | ✅ |
| Mutation DSL — all 20 step ops (incl. `adjustCounter`), recursive step-cap enforcement | ✅ |
| Schema DSL — 15 field types, btree/search/vector/unique/partial indexes, `ownerField`/`collaboratorsField`/`authorize`, `ttl`, `updatedAtField`, `autoIncrementField`, `defaults`, `computed`, `softDelete`, `onDelete` | ✅ |
| HTTP client — query/query-batch/mutate (+ idempotency key, retry helper), schedule ops, workflow ops, change feed (`changes(since:table:limit:)`), full storage surface, `pushSchema`/`previewSchema`, `authMe` | ✅ |
| WS client — auth/reconnect/heartbeat, shared subscriptions with replay, mutate-over-WS, schedule + workflow ops | ✅ |
| Presence (ENH-015) — `presence(room:state:)` / `updatePresence(room:state:ttlMs:)` / `leavePresence(room:)`, `PresenceSnapshot` fan-out, reconnect replay of joined rooms | ✅ |
| Optimistic updates — `RtDbClientConfig.optimisticUpdates` (default off), overlay on mutate, reconcile on `queryUpdate`, rollback on a `mutateOk` that no `queryUpdate` preceded and on `mutateErr`/reject/close | ✅ |
| `ParRtDbUI` — `@Observable LiveQuery<T>` | ✅ |
| Admin client — the full `/admin/*` control plane (db CRUD/clone/export/import, schema push/preview/get/history/restore, tokens, allowlist, admins, metrics, hot config, op feed, audit, sessions, merge-users, owner-bypass query/mutate, explain, slow queries, backups, webhooks + deliveries, admin workflow/schedule/file views) | ✅ |
| Migrate DSL — `Migration` builder for every directive kind (incl. the typed `ValueExpr` evalExpr path), `Directive` wire family pinned by the corpus | ✅ |
| In-memory engine — `InMemoryRtDbClient` mirrors the server's DSL/step-result/system-field semantics; fifth runner of every case in `wire-corpus/semantics/` and `wire-corpus/golden-vector.json` | ✅ (2026-08-19) |
| OAuth login-flow helpers | Not in v1 (spec decision — the `getToken` hook is the integration seam) |

## License

MIT — see [../LICENSE](../LICENSE).
