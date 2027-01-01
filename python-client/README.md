# par-rt-db (Python client)

Python client for [par-rt-db](..) — a port of the TypeScript SDK
([`../ts-client/`](../ts-client)) and Rust crate ([`../rust-client/`](../rust-client))
for server-side and automation apps. Speaks the server's declarative
query/transaction DSL; the wire layer is one of seven implementations of
par-rt-db's JSON contract (alongside `server/src/protocol.rs`,
`ts-client/src/protocol.ts`, `rust-client/src/wire.rs`, Swift's `Wire.swift`,
and Go's `wire/`). No codegen: you
build a `SchemaDef` that serializes to the exact server `SchemaDef`, and
query/mutate results deserialize generically into your own `pydantic` models or
plain `dict`s.

Package name: `par-rt-db` → in Python, `import par_rt_db`.

## Table of Contents

- [Status / features](#status-features)
- [Install](#install)
- [Quick start](#quick-start)
  - [Atomic multi-step transaction](#atomic-multi-step-transaction)
  - [Query + subscribe](#query-subscribe)
  - [Reactive WebSocket (`[ws]` extra)](#reactive-websocket-ws-extra)
  - [Async HTTP / admin / storage (`[aio]` extra)](#async-http-admin-storage-aio-extra)
  - [Schemas and cursors](#schemas-and-cursors)
  - [Computed fields (ENH-028)](#computed-fields-enh-028)
  - [Schema migration (`[http]` extra)](#schema-migration-http-extra)
  - [Durable workflows (FM-29)](#durable-workflows-fm-29)
  - [Cascade delete + soft delete (FM-33)](#cascade-delete-soft-delete-fm-33)
- [Transaction deadlines](#transaction-deadlines)
- [Errors](#errors)
- [API reference](#api-reference)
- [Wire contract](#wire-contract)
- [Develop](#develop)

`Mutation.builder().expect_fields(table, id, expected)` takes `FieldExpectation` objects and checks selected values without writing the live row. An assertion value of `None` remains explicit JSON null. See [row-field guards](../docs/transaction-field-guards.md) for paths, bounds, visibility, ordering and replay behavior.

## Status / features

| Surface | Status | Module |
| --- | --- | --- |
| Core wire types (`ClientMessage`, `ServerMessage`, `ScheduleWhen`, `FilterExpr`, …) | shipped | `par_rt_db.wire` |
| Schema DSL (`SchemaDef`, `TableDef`, `t` field constructors, `SchemaBuilder`) | shipped | `par_rt_db.schema` |
| Query DSL (`Query`, `TableQuery` builder, `Paginated`, `parse_result`) | shipped | `par_rt_db.query` |
| Mutation DSL (`Mutation` builder, `Transaction`, `StepResult`, 20 step ops incl. `adjust_counter` and `expect_fields`) | shipped | `par_rt_db.mutation` |
| Cursor codec (`encode_cursor` / `decode_cursor`) | shipped | `par_rt_db.cursor` |
| Error model (`RtDbError`, `ErrorCode`, `retry_on_precondition`) | shipped | `par_rt_db.errors` |
| HTTP / admin / storage client (`RtDbHttpClient`, sync `httpx`) | shipped | `par_rt_db.http_client` (`[http]` extra) |
| Async HTTP / admin / storage client (`RtDbAsyncHttpClient`, `httpx.AsyncClient`) | shipped | `par_rt_db.aio_http_client` (`[aio]` extra) |
| Reactive WebSocket client (`RtDbClient`, `Subscription`) | shipped | `par_rt_db.ws_client` (`[ws]` extra) |
| Admin control plane (`RtDbAdminClient` — db/token/schema allowlist CRUD, webhooks, metrics, hot config, sessions, backups, snapshot export/import, schema preview, admin schedules CRUD, admin storage list/upload/delete, per-db anonymous-access toggle) | shipped | `par_rt_db.admin` (`[http]` extra; async twin `AsyncRtDbAdminClient` in the same module, `[aio]` extra) |
| In-memory test harness (`InMemoryRtDbClient` — no network, no Postgres) | shipped | `par_rt_db.in_memory` |
| Optimistic local-state updates (`RtDbClient(optimistic_updates=True)` overlays a subscription's cached result immediately, before the server round-trip) | shipped | `par_rt_db.optimistic` (projection logic), `par_rt_db.ws_client` (wiring) |

The DSL layer is feature-complete: every server query terminal
(`get`/`index`+`eq`/`gt`/`gte`/`lt`/`lte`/`order`/`take`/`unique`/`first`/`count`/
`collect`/`distinct`/`aggregate`/`filter`/`search`/`vector_search`/`hybrid_search`/`paginate`)
plus the `fields` projection clause and the `lookups` list (`.lookup(field,
table, as_, cap=None)` — server-side lookup expansion: the declared
`Id`/`Optional<Id>`/`Array<Id>` field is resolved into the referenced
document(s) under the alias key on each result doc, N+1-free joins in one
round trip; legal with every doc-returning terminal,
`count`/`distinct`/`aggregate` reject it, and `.fields()` may name the alias),
and every mutation step
(`insert`/`patch`/`replace`/`delete`/`undelete` (FM-33)/`expectVersion`/
`expectFields`/`expectBefore`/`expectAbsent`/`upsert`/`adjust_counter` — atomic bounded counter updates,
FM-41, see
[`../docs/atomic-counter.md`](../docs/atomic-counter.md)
per-id steps, the `patch_by_query`/`delete_by_query` bulk steps, plus the
`schedule(when, txn)`/`cancel_schedule(id)` scheduling steps and the
`start_workflow(spec)`/`cancel_workflow(id)` workflow steps (FM-29))
has a builder method that produces a wire-identical payload. Pydantic v2
`extra="forbid"` mirrors the server's `deny_unknown_fields` on every variant.

## Install

Install the stable release from PyPI with `par-rt-db==1.0.2`. For a
checkout or unreleased change, install directly from the repository. With
[uv](https://docs.astral.sh/uv/):

```bash
uv add "par-rt-db==1.0.2"
```

Or against a local checkout:

```bash
uv add --editable ./python-client
```

`pip` works the same way:

```bash
pip install "par-rt-db==1.0.2"
pip install -e ./python-client
```

Requires Python ≥ 3.12 (see `pyproject.toml` for the supported `pydantic` and, per extra, `httpx`/`websockets` versions). The optional HTTP and WebSocket
client extras pull in `httpx` and `websockets` respectively — quote the
package spec when an extra is appended, since zsh treats unquoted `[...]` as a
glob:

```bash
uv add "par-rt-db[http]==1.0.2"  # sync HTTP client + admin control plane + storage
uv add "par-rt-db[ws]==1.0.2"    # reactive WebSocket client (live queries, WS mutations)
```

`[aio]` is an alias for `[http]` — the async HTTP/admin/storage client
(`httpx.AsyncClient`) ships in the same extra, no separate install needed.

The DSL layer has no third-party dependency beyond pydantic.

> **Docstring convention:** new and edited public APIs use Google-style
> docstrings (`Args:` / `Returns:` / `Raises:`). Most of the existing surface
> still carries older prose-style docstrings — the convention is not yet
> enforced by lint, so treat it as the target style rather than a guarantee;
> a docstring converts to Google style the next time its function is touched.

Editable install for development:

```bash
cd python-client
uv sync                    # installs the dev group by default (pytest, ruff, pyright)
```

## Quick start

`import par_rt_db` exposes the public DSL surface used below. The DSL produces
JSON-serializable `pydantic` models you can `model_dump(by_alias=True)` onto the
wire. For live use, install the sync HTTP/admin/storage surface
(`"par-rt-db[http]"`), the async twin (`"par-rt-db[aio]"` — an alias of
`[http]`), or the reactive WebSocket client (`"par-rt-db[ws]"`) — see the
respective sections below and Install above for the full install command.

### Atomic multi-step transaction

```python
from par_rt_db import Mutation

# A serializable three-step transaction: insert + patch + delete, executed
# atomically by the server's single-writer committer. One StepResult per step.
txn = (
    Mutation.builder()
    .insert("items", {"name": "x", "n": 1})
    .patch("items", "i1", {"n": 2})
    .delete("items", "i2")
    .build()
)

# Wire payload to send over HTTP (`POST /api/mutate`) or WS (`mutate` frame):
payload = txn.model_dump(by_alias=True, exclude_none=True)
# => {"steps": [{"op": "insert", "table": "items", "doc": {...}}, ...]}
```

The builder caps at 1024 steps (matching `server/src/txn/mod.rs::MAX_STEPS`) and
raises `RtDbError` (`BAD_REQUEST`) eagerly so an over-cap transaction never
reaches the wire.
Add `expect_version` / `expect_absent` preconditions for optimistic-concurrency
patterns; combine with `retry_on_precondition` from `par_rt_db.errors` for
read-modify-write loops.

A by-query `filter` additionally accepts the execution-time-relative
`olderThan` op — `{"op": "olderThan", "field": "completedAt", "ms": 604800000}` —
matching rows whose epoch-ms field is strictly older than `now − ms`, with the
cutoff derived from the server clock **at each execution**. A scheduled
one-shot/cron/interval txn carrying it stays fresh on every fire with no
client re-scheduling (server-side sweeps: archive done rows older than 7 days,
expire claim leases). The op is by-query-only — read/query filters, `authorize`
predicates, partial-index `where` predicates, and computed `case` whens reject
it — and requires a declared `number`/`int64` field with `ms ≥ 0`.

### Query + subscribe

```python
from par_rt_db import TableQuery

# Ordered scan into a page of 10 docs via the `by_n` index. `table` is the only
# required field; every other wire field is optional and omitted when None.
query = TableQuery("items").with_index("by_n").eq("kanban-board-1").order("asc").take(10).build()
payload = query.model_dump(by_alias=True, exclude_none=True)
# => {"table": "items", "index": "by_n", "eq": ["kanban-board-1"],
#     "order": "asc", "take": 10}

# Point read (one terminal, mutually exclusive with take/unique/first/count/
# distinct/aggregate/paginate).
point = TableQuery("items").get("i1").build()

# Full-text search over a declared search index. `mode="trgm"` switches to
# case-insensitive substring/autocomplete matching over the index's text fields
# (FM-30) — the index must have been pushed with `trgm: True`, or the server
# rejects the query with `BAD_REQUEST` ("does not declare trgm: true"); an
# omitted `mode` (or `"tsquery"`) is full-text — and omits `mode`
# from the wire entirely, so existing requests stay byte-identical. The query
# text honors web search operators (FM-31): quoted phrases require adjacency
# (`"exact phrase"`), the bare word `or` unions, `-term` excludes. `snippet=True`
# adds a server-rendered `_searchSnippet` (`<mark>`-highlighted fragment, its
# document text HTML-escaped) to each hit — tsquery mode only.
search = TableQuery("items").search("by_name", "hello world").take(10).build()
autocomplete = TableQuery("items").search("by_name", "conv", mode="trgm").take(10).build()
phrase = TableQuery("items").search("by_name", '"release notes" -draft', snippet=True).build()

# Vector similarity over a pgvector index (embeddings are client-supplied).
vs = TableQuery("docs").vector_search("by_embedding", [0.1, 0.2, 0.3], limit=5).build()

# Field projection: each result doc keeps its system fields (`_id`/
# `_creationTime`/`_version`, plus synthetic fields like `_searchSnippet`) and
# the listed user fields; every other user field is dropped. `fields()` with no
# names is the ids-only view; never calling it keeps full docs. Composes with
# every terminal (count/distinct/aggregate are doc-less and unaffected), and a
# projected subscription only re-pushes when a projected field actually
# changes (`_version` bumps alone go quiet).
titles = TableQuery("items").with_index("by_status").eq("todo").fields("title").build()
```

`distinct` and `aggregate` follow the server's SQL NULL semantics: `distinct`
returns the unique values of the index field after the eq prefix, ascending,
with NULLs included and sorted last; a grouped `aggregate` puts rows missing
the group field into one `key: null` group (sorted last), skips null agg
values, and yields `value: null` for a group whose agg values are all null.
`filter()` values are validated against the field's declared type — a
kind-mismatched value (a number on a string field) errors with `BAD_REQUEST`
instead of silently matching nothing.

Over the reactive WebSocket (`/sync`), send a `subscribe` frame carrying the
serialized query; the server pushes a `queryUpdate` on every committed write
that touches the table. Use `parse_result(model, terminal, payload)` from
`par_rt_db.query` to deserialize the untagged `QueryResult` into a typed
`list[model]`, `model | None`, `int`, or `Paginated[model]`.

### Reactive WebSocket (`[ws]` extra)

```python
import asyncio
import os
from par_rt_db import Mutation, TableQuery
from par_rt_db.ws_client import RtDbClient


async def main() -> None:
    async def get_token() -> str | None:
        return os.environ["RTDB_TOKEN"]  # your per-db machine token or OAuth session token

    client = RtDbClient("wss://rtdb.example.com", "mydb", get_token=get_token)
    await client.connect()
    async with client.subscribe(TableQuery("items").collect()) as sub:
        # ``_id`` is server-managed (reserved); insert user fields only.
        await client.mutate(Mutation.builder().insert("items", {"name": "widget", "n": 1}).build())
        async for value in sub:
            print(value)  # initial [] then [{"_id": "<server-assigned>", "name": "widget", "n": 1}]
    await client.close()


asyncio.run(main())
```

`RtDbClient` multiplexes live subscriptions, at-most-once mutations, and
schedule ops over one `/sync` connection with auto-reconnect, re-auth, and
resubscribe. A credential rejection (a `4401` close, or a handshake `authErr`
with `UNAUTHORIZED` or `FORBIDDEN`) stops reconnecting until you call
`connect()` again; that call rejects whatever was still queued, so retry those
calls yourself instead of letting them run under the new credential. Any other
`authErr` code (rate limit, unknown database, unsupported protocol version, ...)
is transient and is retried with backoff, as is a handshake the server never
answers. Calls that a rejection fails carry `UNAUTHORIZED` or `FORBIDDEN` (a
bare `4401` is `UNAUTHORIZED`); such a call may still have been applied if it
was already sent. `get_token` is an async callable (it may refresh an OAuth token);
return `None` to pause reconnects. Each `subscribe()` returns a `Subscription`
that is both an async iterator (yields each new value) and exposes the latest
value via `.current()`. Install with the `[ws]` extra (see Install above).

The server closes a connection that sends more than 200 frames in 10 seconds or
a frame over 64 KiB, so the client sends no more than 150 frames per 11 seconds,
counting replay, live calls and pings. Further frames wait in call order and go
out as the window frees; pings never wait. A waiting call has not been sent:
`close()` rejects it and a new session sends it. A waiting `update_presence` is
replaced by a newer one for the same room. The client also fails a call whose
frame is too large with `BAD_REQUEST` before registering or queueing it
(`subscribe`, `presence`, `update_presence` and `watch_changes` raise it too).
It accepts server frames up to 64 MiB, drops a socket whose send stalls for
twice the heartbeat, and restarts the reconnect backoff only after a session has
lasted 5 seconds.

A `subscribeErr` with `RATE_LIMITED`, `INTERNAL` or `OVERLOADED` is retried with
the reconnect backoff and does not reach the iterator. Any other code ends the subscription and
raises.

A reply the client cannot decode (an error code or field from a newer server)
fails its call, subscription or feed with `INTERNAL`. For an error frame the
message carries the raw code and message; for a success frame the call may have
been applied.

`Presence.unsubscribe()` only stops listening. `Presence.leave()` also releases
that handle's join, once, and leaves the room when no other live handle holds it.
`leave_presence(room)` names only the room and releases every handle on it,
including a join made after yours was refused.

A presence state set with a ttl keeps what is left of it across a re-join: the
client joins with null and sends the state again with the remaining ttl. After
the ttl the state becomes null and the member stays.
 `update_presence` raises `RtDbError` `BAD_REQUEST` "ttl must be positive" for a
`ttl_ms` that is not a positive integer, before it is cached or sent, so the
last good state and ttl stay.

A `presenceErr` before a room's first snapshot may mean the join was refused, or
only that an update sent right behind it was. The server cuts the room name an error
echoes to its cap, so a join refused for an oversize name is reported on the
joined room whose name starts with the echoed one. It shows in `.error()`, the room is
not replayed on reconnect, the next `presence()` call for it sends a new join,
and a snapshot that still arrives clears it. Earlier handles stay attached to the
new join and count until released. A join without `state` keeps the published
state, so pass a new `state` if the old one caused the refusal. An `async for` waiting at that point
raises the error and releases its handle's join, leaving the room if no other
handle holds it. A later `presenceErr` shows in `.error()` until the next
snapshot and the room stays joined. Cancelling a call that has not been sent withdraws it.
Subscriptions to one query with different `model` arguments are separate.

### Async HTTP / admin / storage (`[aio]` extra)

`RtDbAsyncHttpClient` is a one-to-one async mirror of `RtDbHttpClient` over
`httpx.AsyncClient` — every public method is a coroutine with the same name,
arguments, and return types as the sync client. Use it from async frameworks
(FastAPI, asyncio apps) instead of thread-wrapping the sync client.

```python
import asyncio

from par_rt_db import Mutation, RtDbAsyncHttpClient, TableQuery


async def main() -> None:
    # Same `(url, db, token)` shape as the sync client; `async with` closes it.
    async with RtDbAsyncHttpClient("https://rtdb.example.com", "mydb", "<machine-token>") as client:
        rows = await client.run(TableQuery("items").collect())
        # ``_id`` is server-managed (reserved); insert user fields only.
        await client.mutate(Mutation.builder().insert("items", {"name": "widget", "n": 1}).build())


asyncio.run(main())
```

Install with the `[aio]` extra — an alias of `[http]`, same `httpx` pin (see `pyproject.toml` and Install above).

### Schemas and cursors

```python
from par_rt_db import SchemaDef, t, encode_cursor, decode_cursor

schema = SchemaDef.model_validate(
    {
        "tables": {
            "items": {
                "fields": {
                    "name": t.string(),
                    "n": t.number(),
                    "updatedAt": t.number(),
                    "ticketNum": t.int64(),
                    "embedding": t.vector(384),
                    "owner": t.id("users"),
                },
                "indexes": [
                    {"name": "by_n", "fields": ["n"]},
                    {"name": "by_name", "fields": ["name"], "search": True, "trgm": True},
                    {
                        "name": "by_embedding",
                        "fields": ["embedding"],
                        "vector": {"dimensions": 384, "filterFields": ["owner"]},
                    },
                ],
                "ownerField": "owner",
                # Field-level defaults (FM-32): stamped onto a NEW document
                # that omits the key (insert/replace/upsert-insert only;
                # patch never re-applies).
                "defaults": {"n": 0},
                # Server-stamped updatedAtField (FM-36): names a declared
                # number/int64 field the server stamps with epoch-ms on every
                # version-bumping write, overwriting any client-supplied value
                # (a decimal string on an int64 field).
                "updatedAtField": "updatedAt",
                # Server-assigned autoIncrementField (FM-37): names a declared
                # int64 field stamped with the next value of a per-table
                # monotonic counter on insert (and upsert's insert branch),
                # overwriting any client-supplied value as a decimal string.
                # Immutable after insert — a patch or replace that changes the
                # stored value is rejected; legal in a unique index.
                "autoIncrementField": "ticketNum",
            }
        }
    }
)
# `model_dump(by_alias=True, exclude_none=True)` produces the wire shape to
# `POST /admin/push-schema` (or use `admin.push_schema(db, schema)` from the
# admin client — install the `[http]` extra, see Install above).

cursor = encode_cursor(["kanban-board-1", 42, "i4"])  # opaque base64 string
sort_tuple = decode_cursor(cursor)  # round-trips back to the list
```

`t.string()` / `t.number()` / `t.vector(n)` / `t.id(table)` / `t.optional(inner)`
/ `t.union([...])` / `t.object({...})` are the field constructors; see
`src/par_rt_db/schema.py` for the full set of 15 variants.

### Computed fields (ENH-028)

A computed field is declared with an expression the server re-evaluates on
every write (insert / patch / replace / upsert / patchByQuery / cascade
`setNull`) and stores — declarative denormalization with no server code, and
the derived value is indexable. Build expressions with the `ve` constructors
(`from par_rt_db import ve`) and declare them via the table builder's
`.computed(name, expr)`:

```python
from par_rt_db import Schema, t, ve

schema = (
    Schema.builder()
    .table(
        "users",
        lambda tb: (
            tb.field("first", t.string())
            .field("last", t.string())
            .field("nickname", t.optional(t.string()))
            # fullName = first ++ " " ++ last — a required derived field,
            # indexed so scans ride the computed column.
            .field("fullName", t.string())
            .index("by_fullName", ["fullName"])
            # slug = lower(trim(nickname)) — an optional derived field: when
            # the expression evaluates null (no nickname), NO key is stored.
            .field("slug", t.optional(t.string()))
            .computed("fullName", ve.concat(ve.field("first"), ve.literal(" "), ve.field("last")))
            .computed("slug", ve.lower(ve.trim(ve.field("nickname"))))
        ),
    )
    .build()
)
```

Semantics (mirrored exactly by the in-memory harness):

- Client-supplied values for a computed field are **dropped** before
  validation — the stamp always re-derives from the final document.
- A **null** result removes the key (an unset optional field is an absent
  key, never a stored null); an evaluation error fails the write with
  `BAD_REQUEST` naming the field.
- Field reads are text extraction (`42` → `"42"`, objects → compact JSON);
  arithmetic is IEEE doubles with null propagation (`null / 0` is `null`, a
  literal `x / 0` is an error); `ve.trim` strips spaces only; `ve.now()` is
  epoch-ms; `ve.case(whens, otherwise)` branches on the same filter
  expressions queries use.
- Push-time validation: the computed key must be a declared field (not
  `ownerField`/`collaboratorsField`/`autoIncrementField`), every referenced
  field must be declared and not itself computed, `case.when` filters may not
  use principal markers, and a statically-kinded expression must fit the
  field's type (arithmetic into an `int64` field is rejected — its wire form
  is a decimal string; wrap in `ve.cast(expr, Cast.TO_STRING)`).

The full `ve.*` set: `field` / `literal` / `concat` / `add` / `sub` / `mul` /
`div` / `coalesce` / `lower` / `upper` / `trim` / `cast` / `now` / `case` —
see `src/par_rt_db/value_expr.py`. `renameField` migrations rewrite expression
references automatically; dropping a field an expression reads is rejected.

### Schema migration (`[http]` extra)

Destructive/type-changing schema transformations are a deliberate admin operation,
separate from the additive schema push. Build a `Migration` and apply (or preview)
it via the HTTP admin client — `POST /admin/db/{db}/migrate` runs the directives
transactionally inside the server's committer, so live queries, the op feed,
audit, and webhooks all fire.

```python
from par_rt_db import Cast, Migration
from par_rt_db.schema import t
from par_rt_db.admin import RtDbAdminClient

admin = RtDbAdminClient("https://rtdb.example.com", ADMIN_KEY)
result = admin.migrate_schema(
    "kanban",
    Migration.builder()
    .rename_field("items", "title", "summary")
    .change_type("items", "order", t.string(), Cast.TO_STRING, default="0")
    .set_default("items", "status", "backlog")
    .dry_run()  # preview first — returns the report + derived schema
    .build()
    .directives,
    dry_run=True,
)
# re-run with dry_run=False to apply
```

`change_type` takes a closed `Cast` (`TO_STRING`/`TO_NUMBER`/`TO_INT64`/
`TO_BOOLEAN`); the optional `default` substitutes for un-coercible rows (without
it a single bad value rolls the whole migrate back atomically). `eval_expr` is the
scoped raw-SQL escape hatch (one table's `doc` jsonb, no joins/DDL). See
[`docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md`](../docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md).

### Durable workflows (FM-29)

A named spec of steps — each either an ordinary dumped `Transaction` or an
`awaitSignal` wait (exactly one per step), plus optional `StepRetry` and
`sleep_before_ms` — the server advances durably (at-least-once per step; a
step that exhausts its retries fails the run). The sync and async
HTTP clients return the new run id; the reactive client returns `WorkflowInfo`.

```python
from par_rt_db import Mutation
from par_rt_db.wire import StepRetry, WorkflowInfo, WorkflowSpec, WorkflowStepSpec
from par_rt_db.ws_client import RtDbClient  # or RtDbHttpClient from par_rt_db.http_client

db = RtDbClient(
    "wss://rtdb.example.com", "mydb", get_token=get_token
)  # as in the reactive example above

txn = Mutation.builder().insert("work_items", {"title": "welcome"}).build()
txn2 = Mutation.builder().insert("work_items", {"title": "follow-up"}).build()
spec = WorkflowSpec(
    name="onboard",
    steps=[
        WorkflowStepSpec(txn=txn.model_dump(by_alias=True)),
        WorkflowStepSpec(
            txn=txn2.model_dump(by_alias=True),
            retry=StepRetry(max_attempts=5),
            sleep_before_ms=60_000,
        ),
    ],
)
info: WorkflowInfo = await db.start_workflow(spec)  # HTTP clients return the run id
await db.cancel_workflow(info.id)  # False for a missing/terminal run
runs = await db.list_workflows("running")  # list[WorkflowInfo], newest first

# …or start one atomically inside a txn:
Mutation.builder().insert("users", {"name": "a"}).start_workflow(spec).build()
```

Steps fire as the system principal (a scoped machine token is confined at
submit time), so write idempotent step txns. The admin client adds
`admin_list_workflows`/`admin_start_workflow`/`admin_get_workflow`/
`admin_cancel_workflow`/`admin_signal_workflow`/`admin_delete_workflow`
(sync + async) over the
`/admin/db/{db}/workflows` routes, and the in-memory harness models the
engine (spec validation + `tick()` advance) so workflow flows are testable
with no network.

An `awaitSignal` step is an approval gate: it parks the run in the
non-terminal `waiting` state until `signal_workflow(id, name, payload)` (sync
+ async HTTP, reactive WS, admin) delivers a matching signal. The payload is
latest-wins and is recorded verbatim on the step outcome (`signal`); while
waiting, `WorkflowInfo` carries `waiting_for`/`waited_since`. An optional
`timeout_ms` counts as a failed attempt through the step's `retry` (each
re-wait is the full timeout again, no backoff); omit it to wait forever —
cancel is the escape. The harness models the parked state on `tick()` too.

```python
import asyncio

from par_rt_db.mutation import await_signal


async def main() -> None:
    gate = WorkflowSpec(
        name="gate",
        steps=[WorkflowStepSpec(await_signal=await_signal("approve", timeout_ms=86_400_000))],
    )
    run_id = await db.start_workflow(gate)
    await db.signal_workflow(run_id, "approve", {"approvedBy": "u1"})  # releases the gate


asyncio.run(main())
```

### Cascade delete + soft delete (FM-33)

A table field declared as `t.id(table, on_delete=...)` — legal only on a
top-level id (or `optional` id) field with a single-field, non-unique,
non-partial btree index on it — makes the server expand that reference when the
referenced row hard-deletes: `cascade` deletes the children (recursively),
`restrict` rejects the delete with `CONFLICT` while live children exist, and
`setNull` (requires the optional wrapper) removes the child's field key. A
table built with `.soft_delete()` turns its own deletes into a `deleted_at`
tombstone: the row disappears from every read, write lookup, and unique-index
enforcement (the unique key frees up for re-insert), and `undelete` restores it
(idempotent on a live row, `NOT_FOUND` when absent, `BAD_REQUEST` on a table
without `softDelete`). A soft delete never triggers a cascade; the TTL reaper
always hard-deletes.

```python
from par_rt_db import Mutation, RtDbHttpClient
from par_rt_db.admin import RtDbAdminClient
from par_rt_db.schema import Schema, t

schema = (
    Schema.builder()
    .table("users", lambda tb: tb.field("name", t.string()))
    .table(
        "posts",
        lambda tb: (
            tb.field("title", t.string())
            .field("authorId", t.id("users", on_delete="cascade"))
            .index("by_author", ["authorId"])
        ),
    )
    .table(
        "comments",
        lambda tb: (
            tb.field("body", t.string())
            .field("postId", t.id("posts", on_delete="cascade"))
            .index("by_post", ["postId"])
            .soft_delete()
        ),
    )
    .build()
)

admin = RtDbAdminClient("https://rtdb.example.com", "<admin-key>")
user_id = "<user-id>"
comment_id = "<comment-id>"

# Deleting the user cascades: posts hard-delete, comments soft-delete (stamped).
# push_schema is an admin route — a machine-token client gets 403.
admin.push_schema("mydb", schema)
client.mutate(Mutation.builder().delete("users", user_id).build())
client.mutate(Mutation.builder().undelete("comments", comment_id).build())  # restore
```

On the wire, `onDelete` rides the id variant (omitted when unset) and
`softDelete` rides the table (omitted when false); the undelete step is
`{"op": "undelete", "table": ..., "id": ...}`. Cascades are bounded
(`MAX_CASCADE_ROWS` per initiating step, `CONFLICT` past it), cycle-guarded,
and atomic with the txn. The in-memory harness mirrors all of it — including
push-time validation with the server's exact messages — in
`tests/test_cascade.py`.

A TTL expiry is one transaction per expired row, on the server and in the
in-memory harness. One blocked by a `restrict` child deletes and changes
nothing. One over the cascade row budget keeps its progress and finishes on
later sweeps.

## Transaction deadlines

Transactions support `.expect_before(deadline_ms)` to require the authoritative clock to precede an exclusive epoch-ms deadline at execution and the final commit decision. Expiry rolls back all effects with `PRECONDITION_FAILED`. Pair a stored lease deadline with version/ownership guards. The in-memory engine uses its injected clock. See [transaction deadlines](../docs/transaction-deadlines.md).

## Errors

Every failure is `RtDbError { code, message, retryAfter? }` with `ErrorCode` matching the
server's `SCREAMING_SNAKE_CASE` codes (`UNAUTHORIZED`, `PRECONDITION_FAILED`,
`SCHEMA_VIOLATION`, …). `RtDbError.from_http(status, body)` parses the wire
envelope; `RtDbError.from_envelope(dict)` builds one from an already-parsed
body; `RtDbError.status_code` returns the mapped HTTP status.
`retry_on_precondition` (in `par_rt_db.errors`) is a bounded async helper for
read-modify-write loops (`expect_version` / `expect_absent` + retry).

## API reference

The generated reference covers the public Python package, including the wire,
DSL, reactive, HTTP, and admin surfaces. From the repository root, run
`make python-client-doc`, then open
[`docs-api/par_rt_db.html`](docs-api/par_rt_db.html). The examples above remain
the recommended starting point for normal usage.
Published reference: https://paulrobello.github.io/par-rt-db/python/par_rt_db.html

## Wire contract

`src/par_rt_db/wire.py` is one of seven implementations of par-rt-db's protocol
contract (alongside the server, the TS SDK, the Rust crate, the Swift package,
and the Go module). They must stay
byte-identical — same discriminator tags (`type` / `op`), same camelCase field
aliases, same omit-when-absent rules. Changing the wire format on any side is a
breaking change unless mirrored across all six. See
[`../CLAUDE.md`](../CLAUDE.md) and the design spec
[`../docs/superpowers/specs/2026-07-25-python-client-design.md`](../docs/superpowers/specs/2026-07-25-python-client-design.md).
`tests/test_wire_parity.py` is the cross-client oracle — it pins the Python
shapes against the same fixtures the server and the other clients validate.

## Develop

```sh
uv sync                           # install dev deps (pytest, ruff, pyright)
uv run pytest                     # full suite (no server, no Postgres needed)
uv run ruff check src tests       # lint
uv run ruff format src tests      # format
uv run pyright                    # type check
```

Single test by name: `uv run pytest tests/test_mutation.py -k insert`.

From the repo root, `make python-client-test` runs the suite as part of the
repo-wide `make checkall` gate.
