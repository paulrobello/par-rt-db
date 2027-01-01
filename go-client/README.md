# go-client

Go client for [par-rt-db](../README.md) — the sixth implementation of the
par-rt-db wire contract (after the TypeScript, Rust, Python, and Swift
clients). Speaks the server's declarative query/transaction DSL over one-shot
HTTP and reactive WebSocket, with an admin control-plane client and an
in-memory test engine. No codegen: you build a schema value that serializes
to the exact server `SchemaDef`, and query results decode into your own Go
types.

Module name: `github.com/paulrobello/par-rt-db/go-client` (Go 1.27+, per `go.mod`;
stdlib-only outside `wsclient` — the only external dependency is
`github.com/coder/websocket`, and the `guard_test.go` gate keeps it that
way).

## Contents

- [Packages](#packages)
- [Install](#install)
- [Quick start (HTTP)](#quick-start-http)
- [Subscribe (WebSocket)](#subscribe-websocket)
- [Admin](#admin)
- [In-memory engine (tests)](#in-memory-engine-tests)
- [Row-field guards](#row-field-guards)
- [Transaction deadlines](#transaction-deadlines)
- [Wire contract](#wire-contract)
- [API reference](#api-reference)
- [Develop](#develop)

## Packages

| Package | Surface |
| --- | --- |
| `wire` | The wire vocabulary: strict-decoding JSONValue, envelope types (client/server messages), `Query`/`FilterExpr`/`ValueExpr`, `Transaction`/`Step`, schedules, errors-adjacent shapes. Unknown fields are rejected on decode, mirroring the server's `deny_unknown_fields`. |
| `dsl` | Builders: `TableQuery`, filter/value-expr constructors, `Mutation`, schema DSL, cursor codec. |
| `errors` | Every `ErrorCode` in `wire-corpus/error-codes.json` as a constant, `{code, message}` `RtDbError`, `HTTPStatus`. |
| `httpclient` | One-shot HTTP: typed `Query[T]`/`QueryRaw`, `Mutate` (+ retry helper), `AuthMe`, schedules, storage upload/download/delete, and the exported `Call`/`RawCall` seams. |
| `wsclient` | Reactive WebSocket client over `/sync`: live-query subscriptions with snapshot channels, presence, mutate-over-WS, reconnect/backoff/dedupe. A redial rejected with `UNAUTHORIZED`/`FORBIDDEN` is terminal: subscriptions and feeds end with that error and you build a new client. Any other `authErr` code is retried with backoff. |
| `admin` | The `/admin/*` control plane: db lifecycle, schema push/preview, tokens, sessions, webhooks, backups, ops feed, admin query/mutate, workflows, schedules, storage, anonymous access. |
| `inmemory` | The in-memory engine (`inmemory.Client`) — a similar API to httpclient/wsclient (method names differ; there is no shared interface) with server semantics for tests (schema validation, queries, transactions, migrate, scheduler, presence, subscriptions). |
| `optimistic` | Optimistic-update layer: compose over any `MutationApplier` (httpclient or wsclient) with `optimistic.New`; the wsclient composition is manual (no wsclient option yet). `Value(query)` reads the overlaid result while `Apply` is in flight and otherwise the last `Observe`d one; feed `Observe` from every `queryUpdate`. |
| `internal/corpus` | The wire-corpus semantics runner harness (internal; drives the engine in the repo's corpus tests). |

The server drops a connection on a frame over 64 KiB, so `wsclient` refuses
such a subscription, feed, presence state or call with `BAD_REQUEST` before
sending it.

A `subscribeErr` with `RATE_LIMITED`, `INTERNAL` or `OVERLOADED` is retried on
the same connection with the reconnect backoff and delivers no snapshot. Any
other code is terminal: it arrives as a `SnapshotError`, and the next
`Subscribe` of the same query is sent to the server again; close the failed
handle when you replace it.

A reply the client cannot decode (a field from a newer server) fails its call,
subscription or feed with `INTERNAL`. For an error frame the
message carries the raw code and message; for a success frame the call may have
been applied.

`OnPresenceError` reports `presenceErr` frames. The server cuts the room name an error
echoes to its cap, so a join refused for an oversize name is reported on the
joined room whose name starts with the echoed one. The room stays registered and
`LeavePresence` still leaves it. An error before the first member list may
answer the join or an update sent behind it: the room is not rejoined after a
reconnect unless a member list arrives. Joining again sends a new join, and
claims not yet released stay valid and share it. A join with a nil state keeps
the published one, so pass a new state if the old one caused the refusal
(`wire.Null{}` clears it).

The server closes a connection that sends more than 200 frames in 10 s. The
client counts every frame it sends, and once 150 went out in the last 11 s
further calls wait, in call order, until the window frees. Below that nothing is
delayed, and heartbeats never wait. A redial replays its registrations ahead of
new calls under the same budget. A waiting call honours its context; one still
waiting when the connection drops fails with an error matching
`ErrConnectionLost` that says it was not sent. `Close` on a subscription or feed
does not wait, though a closing feed's batch channel closes without waiting for
any queued ack. A `LeavePresence` whose context ends while queued still sends
the leave later.

`LeavePresence` releases a room by name, whoever joined it. When several callers
share a room, or a leave may follow a refused join, use `JoinPresenceHandle` and
`Leave` the returned claim: it releases only that join, and the room is left
when no claim remains. `JoinPresence` calls share one claim. Each
`JoinPresenceHandle` call makes its own, so a caller that joins again after an
error without releasing holds two.

`httpclient.ChangesFrom` and `admin.AdminChangesFrom` take a nil `since` to read
the change log from its oldest retained op. `since=0` returns `CURSOR_EXPIRED`
once the log has been trimmed. To resync after that error, request a page with a
nil `since`, keep its `Head` and `LogID`, re-read the data you mirror, then
resume from `Head`.

`admin.PatchToken` edits a token's `tables`, `owner` and `insertValues` in one
request, each left unchanged (nil), cleared (`TablesNull`, `OwnerNull`,
`InsertValuesNull`) or replaced. Use it when granting a new table together with
its insert rule, so the token is never unrestricted on that table in between.

## Install

The nested Go module uses the `go-client/v1.0.2` tag. Install it with

```bash
go get github.com/paulrobello/par-rt-db/go-client@v1.0.2
```

For local development against a checkout, use a replace directive:

```bash
go mod edit -replace github.com/paulrobello/par-rt-db/go-client=../par-rt-db/go-client
go get github.com/paulrobello/par-rt-db/go-client
```

## Quick start (HTTP)

The client talks to a database that already has a schema and a machine token.
Provision both once with the admin client (admin key from the server's
`RTDB_ADMIN_KEY`), then use the minted token for app traffic:

```go
package main

import (
	"context"
	"fmt"

	"github.com/paulrobello/par-rt-db/go-client/admin"
	"github.com/paulrobello/par-rt-db/go-client/dsl"
	"github.com/paulrobello/par-rt-db/go-client/httpclient"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

type Item struct {
	Name string  `json:"name"`
	N    *string `json:"n"` // int64 fields travel as decimal strings
	ID   string  `json:"_id"`
}

func main() {
	ctx := context.Background()
	baseURL := "http://127.0.0.1:8300"

	// One-time provisioning: database, schema, machine token.
	adm := admin.NewAdminClient(baseURL, "admin-key")
	if _, err := adm.CreateDB(ctx, "mydb"); err != nil {
		panic(err)
	}
	schema := dsl.DefineSchema().Table("items", func(t *dsl.TableBuilder) {
		t.Field("name", dsl.Str()).Field("n", dsl.Int64()).Index("by_n", "n")
	}).Build()
	if err := adm.PushSchema(ctx, "mydb", schema); err != nil {
		panic(err)
	}
	minted, err := adm.MintToken(ctx, "mydb", "app")
	if err != nil {
		panic(err)
	}

	c := httpclient.NewClient(baseURL, "mydb", minted.Token)

	// Insert.
	if _, err := c.Mutate(ctx, wire.Transaction{Steps: []wire.Step{wire.StepInsert{
		Table: "items",
		Doc:   wire.Object{"name": wire.String("first"), "n": wire.String("7")},
	}}}, ""); err != nil {
		panic(err)
	}

	// Query (typed).
	q := dsl.NewTableQuery("items").WithIndex("by_n", wire.String("7"))
	items, err := httpclient.Query[[]Item](ctx, c, q.Build())
	if err != nil {
		panic(err)
	}
	if len(items) == 0 {
		panic("no items returned")
	}
	fmt.Println(items[0].Name)
}
```

## Subscribe (WebSocket)

```go
ws := wsclient.NewClient("ws://127.0.0.1:8300/sync", "mydb",
	func(context.Context) (string, error) { return "my-token", nil })
if err := ws.Connect(ctx); err != nil {
	panic(err)
}
defer ws.Close()

sub, err := ws.Subscribe(ctx, wire.Query{Table: "items"})
if err != nil {
	panic(err)
}
for snap := range sub.Updates() {
	fmt.Println(snap.Kind, snap.Value)
}
```

A presence state set with a ttl keeps what is left of it across a re-join: the
client joins with null and sends the state again with the remaining ttl. After
the ttl the state becomes null and the member stays.
 `UpdatePresence` returns `BAD_REQUEST` "ttl must be positive" for a zero
`ttlMs`, before it is cached or sent, so the last good state and ttl stay.

A change-feed frame with no ops can arrive at any time; its head is a safe
resume cursor, and it is not passed to the consumer.

Identical queries share one server subscription, but each `Subscribe` returns
its own handle and channel, starting with the current snapshot. Channels close
on `Subscription.Close` or `Client.Close`. Presence rooms are re-joined after a
reconnect. A call whose context ends returns at once, though its frame may still
be sent.

A connection that sends nothing for two heartbeats is dropped and redialed,
and the backoff only returns to its base after a session has lasted 5s. Each
connection attempt (token, dial, auth) is bounded at 15s, `Close` ends a
`Connect` in progress, and a second `Connect` on a running client is an error.

`Connect` retries failed attempts (token provider, dial, or a transient
`authErr` code) with exponential backoff until one succeeds or `ctx` is done,
so pass a context with a deadline to bound the wait. It returns at once only
for an `authErr` of `UNAUTHORIZED` or `FORBIDDEN`. If `ctx` ends first, the
error wraps both the context error and the last attempt's error.

A call waiting for a reply (mutate, schedule, or workflow) when the connection
drops or the client is closed fails with `wsclient.ErrConnectionLost` (test with
`errors.Is`). It is not re-sent, and the server may already have applied it, so
retry a mutation only with an idempotency key.

## Admin

```go
adm := admin.NewAdminClient("http://127.0.0.1:8300", "admin-key")
adm.CreateDB(ctx, "mydb")
adm.PushSchema(ctx, "mydb", schema)
minted, _ := adm.MintToken(ctx, "mydb", "app")
```

## In-memory engine (tests)

A similar surface with no network (method names may differ from the HTTP/WS clients; there is no shared interface): schema-push validation with the server's
`SCHEMA_VIOLATION`/`BAD_REQUEST` codes for a subset of its rules (identifier
formats, table and field name case collisions, `ownerField`/`collaboratorsField`
types, `defaults` and the deeper vector, search-language and `trgm` rules are
left to the server), the full query DSL,
atomic transactions, migrations, a deterministic `Tick`, presence, and
subscriptions. The wire-corpus semantics runner drives exactly this engine
(every semantics case, zero Go skips; see
[`wire-corpus/README.md`](../wire-corpus/README.md) for current counts), so
harness behavior is pinned to the server's. A TTL expiry blocked by an
`onDelete: restrict` child deletes nothing, including rows its cascade reached
first.

```go
c := inmemory.New(inmemory.Options{})
c.PushSchema(schema)
c.Mutate(ctx, txn, "idem-1")
rows, _ := c.Query(ctx, dsl.NewTableQuery("items"))
```

## Row-field guards

Transactions support `.ExpectFields(table, id, expected...)` with `FieldExpectation` assertions. The guard checks selected values without writing the live row or advancing its version. Unasserted fields may change. See [the shared contract](../docs/transaction-field-guards.md) for paths, bounds, visibility, deadlines and replay behavior.

## Transaction deadlines

Transactions support `.ExpectBefore(deadlineMs)` to require the authoritative clock to precede an exclusive epoch-ms deadline at execution and the final commit decision. Expiry rolls back all effects with `PRECONDITION_FAILED`. Pair a stored lease deadline with version/ownership guards. The in-memory engine uses its injected clock. See [transaction deadlines](../docs/transaction-deadlines.md).

## Wire contract

`wire/` is one of the seven implementations of the par-rt-db protocol and must
stay byte-identical with the server (and the other clients' wire files).
The [`wire-corpus/`](../wire-corpus/README.md) fixtures pin the envelope
shapes, the error codes, the golden query vectors, and every semantics case —
all executed by this repo's `make test` via the Go runners.

## API reference

There is no published reference site yet. Until a module version is tagged and
indexed on pkg.go.dev, read the generated docs locally with `go doc ./...` from
`go-client/` (or `go doc ./httpclient`, `go doc ./wire` for one package).

## Develop

```sh
make go-client-install   # go mod download
make go-client-checkall  # fmt-check + vet + dep guard + tests
go test ./...            # from go-client/, the plain suite
go test -tags live ./tests/live/   # needs RTDB_TEST_SERVER_URL + RTDB_TEST_ADMIN_KEY
```
