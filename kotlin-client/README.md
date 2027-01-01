# kotlin-client

Kotlin/JVM client for [par-rt-db](../README.md) — the seventh implementation
of the par-rt-db wire contract (after TypeScript, Rust, Python, Swift, and
Go). Speaks the server's declarative query/transaction DSL over one-shot
HTTP and a reactive WebSocket (`Flow`-based subscriptions and presence), with
an admin control-plane client and an in-memory test engine. No codegen: you
build schema values that serialize to the exact server `SchemaDef`.

JVM-first: Kotlin Multiplatform is deferred. The core layers (wire, DSL,
in-memory engine, admin DTOs) are pure Kotlin + kotlinx-serialization. The
network layer (`RtDbHttpClient`, `AdminClient`, `RtDbWsClient`) runs over a
pluggable transport (`dev.parrtdb.transport`): `JdkTransport` (the default,
`java.net.http`, JVM only) or `OkHttpTransport` (OkHttp 5.x).

**Android: supported at minSdk 26.** `java.net.http` does not exist on Android
at any API level, so pass an `OkHttpTransport` to every network client. The
floor is 26 because the cursor codec uses `java.util.Base64`. OkHttp is a
`compileOnly` dependency of this library: add `com.squareup.okhttp3:okhttp:5.5.1`
(or newer 5.x) to your app.

## Contents

- [Using the client](#using-the-client)
- [Surfaces](#surfaces)
- [Examples](#examples)
- [Build](#build)
- [Tests](#tests)
- [API reference](#api-reference)

```kotlin
val transport = OkHttpTransport(okHttpClient) // your configured OkHttpClient
val db = RtDbHttpClient(baseUrl, "app", token, transport)
val admin = AdminClient(baseUrl, adminKey, transport)
val ws = RtDbWsClient(wsUrl, "app", { token }, WsOptions(), transport)
```

Custom transports implement `HttpTransport` (one buffered request/response)
and/or `WsTransport`/`WsSession`. The `java.net.http.HttpClient` constructor
overloads remain for JVM callers.

## Using the client

The library is not published to a registry yet (see
[`docs/RELEASING.md`](../docs/RELEASING.md)), so consume it from a checkout.
The project applies no publishing plugin — a Gradle composite build is the
supported path, substituting the coordinate `dev.parrtdb:par-rt-db-kotlin-client`
for the included build:

```kotlin
// settings.gradle.kts of your app
includeBuild("../par-rt-db/kotlin-client")

// build.gradle.kts of your app
dependencies {
    implementation("dev.parrtdb:par-rt-db-kotlin-client")
}
```

No extra repository declarations are needed; `mavenCentral()` covers the
library's own dependencies (kotlinx-serialization, OkHttp when you opt in).

## Surfaces

| Layer | Surface |
| --- | --- |
| `wire` | The wire vocabulary: strict-decoding JSON values, envelope types, `Query`/`FilterExpr`/`ValueExpr`, `Transaction`/`Step`, errors. Unknown fields rejected on decode, mirroring the server's `deny_unknown_fields`. |
| `dsl` | Builders: table queries, filter/value-expr constructors, `MutationBuilder`, schema DSL, cursor codec. |
| `errors` | The `ErrorCode` enum mirroring `server/src/error.rs`, `{code, message}` `RtDbError`. |
| `http` | One-shot HTTP client (queries, mutate, schedules, storage) over a pluggable transport. |
| `transport` | `HttpTransport`/`WsTransport` interfaces, `JdkTransport` (default) and `OkHttpTransport` (Android). |
| `ws` | Reactive WebSocket client over `/sync`: `Flow` live-query subscriptions, presence, mutate-over-WS. |
| `admin` | The `/admin/*` control plane: db lifecycle, schema push, tokens, admin query/mutate, workflows, schedules. |
| `inmemory` | The in-memory engine — server semantics for tests (schema validation, queries, transactions, presence, subscriptions). Schema validation is a subset: identifier formats, table and field name case collisions, `ownerField`/`collaboratorsField` types, `defaults` and the deeper vector, search-language and `trgm` rules are left to the server. |
| `corpus` | The wire-corpus runner harness: every semantics case, golden-vector case, and wire section, zero skips (see [`wire-corpus/README.md`](../wire-corpus/README.md) for current counts); the corpus test fails the build on any skip. |

## Examples

All snippets assume these imports (the DSL entry points live in
`dev.parrtdb.dsl`):

```kotlin
import dev.parrtdb.admin.AdminClient
import dev.parrtdb.dsl.*
import dev.parrtdb.http.RtDbHttpClient
import dev.parrtdb.inmemory.InMemoryClient
import dev.parrtdb.ws.RtDbWsClient
```

### Schema, query, mutate (HTTP)

```kotlin
val admin = AdminClient("http://localhost:8300", adminKey)
admin.createDb("myapp")
admin.pushSchema(
    "myapp",
    defineSchema {
        table("tasks") {
            field("title", FieldType.string())
            field("done", FieldType.boolean())
            field("owner", FieldType.optional(FieldType.string()))
            index("by_done", "done")
            index("by_owner_done", "owner", "done")
        }
        table("bookings") {
            field("room", FieldType.string())
            field("slot", FieldType.number())
        }
    },
)
val token = admin.mintToken("myapp", "app").token

val db = RtDbHttpClient("http://localhost:8300", "myapp", token)

// Index-scoped read with a post-filter and a cap.
val openTasks = db.query(
    query("tasks")
        .withIndex("by_done", false)
        .orderAsc()
        .take(10)
        .filter(Filters.eq("owner", "paul"))
        .build(),
)

// Conditional insert: expectNoMatch + insert in one builder call.
val steps = db.mutate(
    mutation()
        .insertIf("bookings", Filters.eq("room", "oval"), obj("room" to "oval", "slot" to 14))
        .build(),
)   // steps[1] is the insert's StepResult, carrying the minted id
```

### Reactive WebSocket (`Flow`)

```kotlin
val ws = RtDbWsClient("ws://localhost:8300/sync", "myapp", { token }, WsOptions())
ws.connect()

val scope = CoroutineScope(Dispatchers.Default)
scope.launch {
    // Re-emits the full result set on every server push that changes it.
    ws.subscribe(query("tasks").withIndex("by_done", false).build())
        .collect { docs -> render(docs) }
}

ws.mutate(mutation().patch("tasks", taskId, obj("done" to true)).build())
ws.close()
```

A lost connection is redialed with exponential backoff and live subscriptions are
replayed. A connection that delivers no frame for three `heartbeatMs` intervals
(at least 500 ms) counts as lost. A `heartbeatMs` of 0 disables pings and
that check. If a redial is rejected with `UNAUTHORIZED` or `FORBIDDEN`, the client
stops reconnecting: live flows fail with that `RtDbException`, later calls throw
it, and you build a new client with a valid credential. Any other `authErr` code
on a redial is retried, and so is a redial whose handshake (token fetch, dial
and auth reply together) exceeds `authTimeoutMs`; the timeout is reported
through `onError`.

A `subscribeErr` with `RATE_LIMITED`, `INTERNAL` or `OVERLOADED` is retried on the
same connection with the reconnect backoff and emits nothing. Any other code ends
the flow with an `RtDbException`.

A reply the client cannot decode (an error code or field from a newer server)
fails its call or flow with `INTERNAL`. For an error frame the
message carries the raw code and message; for a success frame the call may have
been applied.

Flows may be collected before `connect()` returns; the first session sends them.
The backoff starts over only after a session has lasted 5 s.

The server drops a connection on a frame over 64 KiB, so such a subscription,
feed, presence state or call fails with `BAD_REQUEST` before it is sent. It also
drops a connection that sends more than 200 frames in 10 s. The client counts
every frame it sends, and once 150 went out in the last 11 s further calls wait,
in call order, until the window frees; below that nothing is delayed, and
heartbeats never wait. A redial replays its registrations ahead of new calls
under the same budget. A waiting call is cancellable, and one still waiting when
the connection drops throws `WsClosedException` without having been sent.

A `presenceErr` before the first member list ends the `presence` flow and sends
`leavePresence`: the error may answer an update sent behind a join the server
accepted, so collect the room again to rejoin. The server cuts the room name an error
echoes to its cap, so a join refused for an oversize name is reported on the
joined room whose name starts with the echoed one. A later one, such as a
rate-limited update, goes to `onError` and the room stays joined.

### File storage

```kotlin
val up = db.upload("image/png", pngBytes)   // UploadResult(id, sha256, size, contentType)
val bytes = db.download(up.id)
val url = db.getSignedUrl(up.id, ttlSeconds = 300) // SignedUrl(url, expiresAt)
db.getFileMetadata(up.id)
db.deleteFile(up.id)
```

### Workflows

Data-plane client and admin twin both expose the workflow surface:

```kotlin
val spec = WorkflowSpec(
    name = "booking-cleanup",
    steps = listOf(
        WorkflowStepSpec(txn = mutation().deleteByQuery("bookings", Filters.olderThan("createdAt", 86_400_000)).build()),
        WorkflowStepSpec(awaitSignal = AwaitSignalSpec("operator-ok", timeoutMs = 60_000)),
    ),
)

val runId = db.startWorkflow(spec)                     // POST /api/workflows
val waiting = db.listWorkflows(status = WorkflowStatus.Waiting)
db.signalWorkflow(runId, "operator-ok")                // returns true when delivered

// The admin twin scopes the same surface per database:
val runs = admin.listWorkflows("myapp")
admin.cancelWorkflow("myapp", runId)
```

### Change feed

```kotlin
// Poll the durable log (data plane, machine token):
val page = db.changes(table = "tasks")                 // from the oldest retained op
val more = db.changes(since = page.nextSeq, table = "tasks")

// Admin twin under the admin gate:
val history = admin.adminChanges(db = "myapp", table = "tasks")

// Or receive it as pushed frames on an open /sync socket (resumable):
ws.watchChanges(tables = listOf("tasks")).collect { batch -> ingest(batch) }
```

`since = 0` returns `CURSOR_EXPIRED` once the log has been trimmed, so omit
`since` to read from the oldest retained op (`streamChanges` does by default).
To resync after `CURSOR_EXPIRED`, request a page without `since`, keep its `head`
and `logId`, re-read the data you mirror, then resume with `since = head`.

A presence state set with a ttl keeps what is left of it across a re-join: the
client joins with null and sends the state again with the remaining ttl. After
the ttl the state becomes null and the member stays.
 `setPresenceState` refuses a `ttlMs` of zero or less before it is cached or
sent: the error goes to `onError` (`BAD_REQUEST` "ttl must be positive") and the
last good state and ttl stay.

A change-feed frame with no ops can arrive at any time; its head is a safe
resume cursor.

### In-memory engine (tests)

`InMemoryClient` mirrors the HTTP/WS usage surface with server
semantics — no server or database needed (schema-push validation leaves the
rules listed above to the server):
A TTL expiry blocked by an `onDelete` restrict child deletes nothing, including
rows its cascade reached first.

```kotlin
val mem = InMemoryClient()
mem.pushSchema(defineSchema { table("tasks") { field("title", FieldType.string()); index("by_title", "title") } })
mem.mutate(mutation().insert("tasks", obj("title" to "write tests")).build())
val rows = mem.query(query("tasks").build())
mem.subscribeFlow(query("tasks").build()).collect { docs -> assert(docs == rows) }
mem.tick(System.currentTimeMillis())   // deterministic scheduler/TTL/presence clock
```

## Build

Requires a JDK 17+ (the build targets JVM 17 bytecode; CI builds on Temurin
21). The Gradle wrapper (9.9.1, Kotlin 2.x — exact pin in `build.gradle.kts`) bootstraps itself:

```bash
./gradlew build          # compile + test, warnings are errors
./gradlew test           # corpus + unit tests only
```

From the repo root, `make kotlin-client-checkall` runs the same legs and is
wired into `make checkall`.

## Tests

`./gradlew test` executes the wire corpus against the in-memory engine —
the same fixtures the server and the five other clients run — plus HTTP/WS
client tests against a JDK `HttpServer` and a hand-rolled RFC 6455 fake
server, and negative controls proving the corpus runner fails on wrong
expectations. No live server or database is needed.

## API reference

There is no generated reference site yet. The public API is documented with KDoc
in source under `src/main/kotlin/dev/parrtdb/`, and the examples above are the
recommended starting point.
