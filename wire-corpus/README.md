# wire-corpus — shared parity fixtures

This directory holds the fixture data that keeps the server and the client
implementations honest against each other. These artifacts live here:

- [`golden-vector.json`](golden-vector.json) — the **wire/behavior parity
  vector** for the query DSL over one shared seeded dataset (added by
  QA-001/QA-103). Catches wire-shape, sort-comparator, boundary, terminal, and
  filter-semantics divergence across the seven implementations.
- [`semantics/`](semantics/) — the **behavioral-semantics corpus** (ENH-023):
  one JSON file per case, each self-contained (own schema + seed + operation +
  expected result), covering behavior the golden vector does not — transactions
  with per-step results, write-then-read visibility, defaults, soft delete, TTL,
  cursors, error codes, schema-push validation (`pushError` cases), and migrate
  interplay (`op.migrate` cases).
- [`wire-corpus.json`](wire-corpus.json) — the **wire-shape parity corpus**
  (ARC-008): client/server messages, authed users, schedule whens/infos, and
  queries that every wire implementation must encode/decode value-identically —
  and the same unknown fields must be rejected. Run by the server and all six
  clients (ts/rust/python/swift/go/kotlin), so a drifted wire type fails whichever
  package drifted. The WS change-feed frames (`feedSubscribe`/`feedAck`/
  `feedUnsubscribe`, `feedEvents`/`feedErr`) live in `client_messages` and
  `server_messages`; the feed's streamed resume/filter behavior is pinned by
  server integration tests rather than `semantics/` cases, which model
  single-operation request/result scenarios.
- [`error-codes.json`](error-codes.json) — the **error-code parity corpus**
  (ARC-017): the full `{code, httpStatus}` list for every `RtDbError` wire
  code, generated from `server/src/error.rs`'s `ErrorCode` enum. The
  `ErrorCode` enum is an eighth hand-mirrored surface (server + six clients);
  this corpus is what checks the seven lists actually agree, so a code added to
  the server can't silently go unknown to a client. See
  [Error-code parity](#error-code-parity) below.
- [`query-combinations.json`](query-combinations.json) — the **query
  clause-combination rule table** (ENH-028): the declarative source of truth
  for which read-`Query` clauses may not coexist (`get`/`vectorSearch`/
  `hybridSearch`/`search` each excluding most other clauses, the
  `unique`/`first`/`count`/`distinct`/`aggregate`/`paginate`/`take` terminal
  clique, `gt`+`gte`, `lt`+`lte`, …). Phase 1 (this table plus one
  `semantics/query-combo-<rule-id>.json` case per rule) only *documents and
  pins* the rules every runner's hand-written checker already enforces
  (`compile_query` on the server; `check_query_combinations`/
  `checkQueryCombinations`/`_check_query_combinations` plus each engine's
  terminal executors on the six clients) — a later phase replaces those seven
  checkers with one evaluator that reads this table. See
  [Query combination rules](#query-combination-rules) below.
- [`spec/`](spec/) — the **in-memory semantics spec-table corpus** (ENH-052):
  pure decision tables generated from the server's own implementation. Today,
  three families:
  [`spec/index-column-types.json`](spec/index-column-types.json) pins the
  FieldType → Postgres column-type mapping (`schema::indexed_column_type` and
  its six client ports),
  [`spec/computed-stamping.json`](spec/computed-stamping.json) pins the
  computed-field stamping decision table (`txn::stamp_computed` +
  `value_expr::eval_value_expr` and their six client `stampComputed` ports),
  [`spec/aggregate-terminals.json`](spec/aggregate-terminals.json) pins
  the aggregate-terminal decision table (count/sum/avg/min/max over row sets
  and groups, per the server's reference reduction of its aggregate SQL and
  the six client ports),
  [`spec/pagination.json`](spec/pagination.json) pins the btree
  keyset-pagination decision table (per the server's reference walk of its
  paginate SQL and the six client `paginateResult` ports),
  and [`spec/validation.json`](spec/validation.json) pins the push-schema
  validation decision table (computed by running the server's own
  `SchemaDef::validate` over every row of the input matrix
  `server/src/spec_corpus/spec_corpus_validation_rows.json`).
  See [Spec-table corpus](#spec-table-corpus) below.

**Runner scope:** the server and all six client in-memory engines
(`ts-client`, `rust-client`, `python-client`, `swift-client`, `go-client`, `kotlin-client`) execute
`golden-vector.json` and `semantics/`; every client also runs
`wire-corpus.json` (the swift client has since it landed; the semantics and
golden-vector runners shipped with its in-memory engine on 2026-08-19).

The server is the source of truth for every expected value in both behavioral
layers. A divergence between any client engine and these fixtures is a bug in the client
(or, if the server moved, a stale fixture — fix the fixture in the same change).

## Table of contents

- [The authoring rule](#the-authoring-rule)
- [Every wire section must be consumed](#every-wire-section-must-be-consumed)
- [Semantics corpus format](#semantics-corpus-format)
- [How a runner executes a case](#how-a-runner-executes-a-case)
- [Determinism rulings](#determinism-rulings)
- [Substitution placeholders](#substitution-placeholders)
- [Adding a case](#adding-a-case)
- [Error-code parity](#error-code-parity)
- [Query combination rules](#query-combination-rules)
- [Spec-table corpus](#spec-table-corpus)

## The authoring rule

**Every change to server behavior that alters a query result, a step result, an
error code, or document visibility ships with at least one semantics case
exercising the new behavior — in the same change.** This mirrors the
long-standing golden-vector convention (see the PR checklist in
[`CONTRIBUTING.md`](../CONTRIBUTING.md)): the corpus is the source of truth for
cross-engine agreement, and an uncovered behavior is a standing regression risk
for the other five engines. A semantics change without a fixture fails review
the same way an untested code change does.

The rule binds the six client mirrors' in-memory engines just as tightly: a
change to any of the engines' shared semantics — value-expression evaluation,
aggregate evaluation, validation, pagination — that alters a query result, a
step result, an error code, or document visibility ships with its pinning case
in the same change, with the server (the source of truth for every expected
value) and the fixture updated together.

When a behavior is already pinned by a case, CHANGE the existing case in the
same commit as the server change — all seven runners consume the files directly,
so a deliberate semantic flip turns exactly the cases that pinned the old
behavior red until the fixture is updated. Never delete a case to make a runner
green; either the client is wrong or the fixture is stale.

**Documented decision — host machine authorization (2026-10-22).** The host
machine authorization surface (commits `809edd2`…`c277fd3` on the
`worktree-host-machine-auth` branch: optional `hostCapability` on
`POST /admin/mint-token`, admin `POST /admin/enrollment-grants` /
`POST /admin/revoke-enrollment-grant`, and public `POST /auth/enroll`) is
HTTP-only admin/auth vocabulary with **no DSL or WS wire-frame change**, so it
ships **without** an executable corpus case: the same-behavior-in-same-change
rule is met by the server transport/integration tests
(`server/tests/host_auth_test.rs`) plus per-client admin-surface tests (e.g.
`ts-client/tests/host-capability.test.ts`) in each mirror commit instead.
Because no query result, step result, error code, or document visibility in
the DSL corpus vocabulary changes — restricted visibility rides the server's
existing wire vocabulary — there is no corpus fixture to flip. Should a future
capability version add public wire vocabulary, this decision is revisited per
the authoring rule above.

**Documented decision — storage and admin surfaces (2026-11-15, QA-008 sweep
follow-up).** File storage (`/storage/*`) and the admin/auth control plane
(`/admin/*`, `/auth/*`) are intentionally OUTSIDE the WS wire corpus: they are
HTTP-only vocabulary with no WS wire-frame change, consumed not by the
client-facing corpus but by their dedicated surfaces — the server transport
tests, the per-client admin-surface tests, and (for HTTP-shape drift) the
`http-shapes.json` fixture. That fixture additionally pins the two
batch-transport bodies (`/api/query-batch`, `/api/mutate-batch` request and
slot-response shapes) under `queryBatch*`/`mutateBatch*` keys, verified
server-side by `protocol::tests::http_shapes_fixture_parity` and mirrored by
per-client tests wherever the client models the batch slots. It also pins two
admin answers, `metricsSnapshot` (`GET /admin/metrics`) and `slowQueryEntry` (a
row of `GET /admin/slow-queries`), built from the server structs and read by the
client tests, so a new counter changes the fixture and every client type in the
same commit.

**Documented decision — the legacy raw-SQL `evalExpr` role check (2026-12-15,
adversarial round 1 IMP-001).** The server refuses a string-form `evalExpr`
with `400 BAD_REQUEST` unless its database role is confined (not a superuser
and no server-file/program role). That outcome depends on the deployment's
role, so it cannot be a fixture: a server connected as a confined role
executes the directive, and the six in-memory engines answer `BAD_REQUEST`
for every `evalExpr`, typed or legacy, because they have no SQL engine — the
same code for a different reason. The rule is met by the server integration
tests instead (`server/tests/migration_test.rs`, the `imp001_legacy_eval_expr_*`
tests). The wire shape is unchanged and stays pinned under `migrate_requests`;
in-memory engines mirror nothing here. Should the string form be removed
outright, that is an engine-independent outcome and ships with a case.

**Documented decision — the IMP-049 WS step-parse `mutateErr` (2026-12-19,
adversarial round 4).** A `mutate` frame whose step DSL fails to decode
(e.g. `expectFields` without the required `value`) is answered by the
documented per-mutation `mutateErr` envelope — `BAD_REQUEST` naming the
failing step (`txn.steps[0]` in the message text) — and the connection stays
open; the same in-place refusal covers `subscribe`, `presence`,
`presenceState` and `feedSubscribe` frames that carry their id
(`subscribeErr`/`presenceErr`/`feedErr`), and a frame with no usable id keeps
the `protocolErr` + 4400 close. This
ships without a new corpus fixture: the corpus vocabulary is
transport-agnostic, the DSL-level outcome (`BAD_REQUEST` for exactly that
step shape) was already pinned by `semantics/txn-field-guard-missing-value.json`
and the `txn-deadline-invalid-*` cases, and the wire frame shapes are
unchanged — `mutateErr` and `protocolErr` already live in
`wire-corpus.json`'s `server_messages`. The violating frame is deliberately
undecodable by the typed step DSL on every surface (`value` is a required
field), so a `client_messages` entry carrying it would fail decode on all
seven runners — the violation is expressible only as raw JSON, which is
precisely the property under test. The transport behavior (mutateErr frame,
open socket, protocolErr + 4400 for unattributable frames) is pinned by the
server integration tests instead (`server/tests/ws_test.rs` and
`server/tests/adv_r4_ws.rs::imp049_malformed_step_answers_mutate_err_and_keeps_the_socket`).

**Documented decision — removing `softDelete` over deleted rows.** Removing
`softDelete` from a table is refused with `SCHEMA_VIOLATION` while the table
holds deleted rows. This ships without a semantics case because a case has one
schema push only, and the refusal needs a second push over a soft-deleted row. It
is pinned by
`server/tests/cascade_test.rs::removing_soft_delete_is_refused_while_a_deleted_row_is_held`,
`server/tests/schema_history_test.rs::restore_that_removes_soft_delete_is_refused_over_deleted_rows`
and a test in each engine.

**Documented decision — adversarial round 5 (2026-12-22).** The round's
wire-visible changes ship without semantics cases because a case is one schema
push on a fresh database followed by one direct `query`/`txn`/`migrate` call,
with no HTTP layer, committer or second push. Each is pinned by a server test:

- RT-235 (bulk delete refuses `insertOnly`) lives in the committer's bulk arm:
  `server/tests/adv_r5_limits.rs::rt235_bulk_delete_refuses_insert_only_table`.
  The step form stays pinned by `semantics/error-insert-only-delete-by-query.json`.
- RT-239 (required field added over existing rows, and its ttl-default
  exemption) needs a second push over seeded rows:
  `server/tests/adv_r5_schema.rs::rt239_required_field_over_existing_rows_is_rejected_and_nothing_applies`.
- RT-265 (collaborator writes keep the stored owner) needs a user principal,
  and `principal` mints only machine tokens:
  `server/tests/adv_r5_auth.rs::rt265_collaborator_writes_keep_the_stored_owner`.
- RT-267 / RT-290 (undeclared tables) are checked on the standalone schedule
  and workflow create paths, which the corpus has no op for:
  `server/tests/adv_r5_schema.rs::rt267_schedule_create_rejects_undeclared_tables_at_enqueue`
  and `::rt290_workflow_create_rejects_undeclared_tables_like_mutate`.
- Owner-scoped machine tokens (2026-12-22, PA-008) mint credentials through
  the admin surface, which the corpus has no op for (and engines run as
  bypass): `server/tests/owner_scoped_tokens_test.rs` pins the whole boundary —
  mint/kind recording, per-table read filtering, foreign-row `NotFound`,
  ownership-transfer block, insert stamp/refuse, by-query scoping,
  ownerless-table refusal, legacy passthrough, schedule/workflow refusal, and
  PATCH set/clear/absent, and blob access on every storage route.
- Insert rules on machine tokens (`insertValues`, 2026-12-26) are set through
  the admin surface, which the corpus has no op for (and engines run as
  bypass): `server/tests/insert_values_token_test.rs`.
- Migration rows on the change feed (2026-12-24) are visible only through
  `GET /api/db/{db}/changes` and `feedSubscribe`, which the corpus has no op
  for: the `migrate_*` tests in `server/tests/change_feed_scope_test.rs`.
- Quiesce (round 8): the refusal of schedule and workflow changes on a
  quiesced database is set up through the admin surface, which the corpus has
  no op for, and no in-memory engine models quiesce:
  `server/tests/quiesce_jobs_test.rs`.
- The fixed `invalid JSON body` message is HTTP extractor behavior with an
  unchanged code: `server/tests/error_envelope_test.rs::invalid_json_never_echoes_parser_text`.
- IMP-067 / IMP-058 / IMP-062 (413 body cap, unknown admin body fields) are
  HTTP status behavior; `http-shapes.json` pins serialized shapes only:
  `server/tests/adv_r5_limits.rs::imp067_over_limit_json_body_is_payload_too_large`,
  `::imp058_access_toggle_patches_reject_unknown_fields` and
  `server/tests/adv_r5_schema.rs::imp062_restore_schema_rejects_unknown_body_fields`.

## Every wire section must be consumed

Every top-level section in `wire-corpus.json` must be consumed by all seven
runners (`server/tests/wire_corpus.rs`, `rust-client/tests/wire_corpus.rs`,
`ts-client/tests/wire-corpus.test.ts`, `python-client/tests/test_wire_parity.py`,
`swift-client/Tests/ParRtDbClientTests/WireCorpusTests.swift`,
`go-client/wire/wire_corpus_test.go`,
`kotlin-client/src/test/kotlin/dev/parrtdb/corpus/CorpusTests.kt`), decoded through that runner's own wire
type where one exists — a decode through the real type catches field renames a
raw `JSON.parse` round-trip cannot. A section may stay raw JSON only when the
wire value is deliberately untyped on that client (e.g. `query_results`, since
`QueryResult` is untagged on the wire); the raw consumer must still assert
byte-stable re-serialization.

The only exemption is the top-level `$comment` key (documentation, not wire
data) and a per-entry `$comment` annotation key inside a section — strip it
before a strict decode, never weaken the decode to admit it.

**Enforcement:** the server runner carries the coverage meta-test
(`server/tests/wire_corpus.rs::every_corpus_section_has_a_consumer`): a new
`wire-corpus.json` section with no runner consumer fails the server suite
until a consumer is added there and extended to the other six runners. The
meta-test also fails when its `CONSUMED_SECTIONS` list names a section the
corpus no longer has, so renames surface immediately.

## Semantics corpus format

One case per file under `semantics/`, kebab-case filename equal to the case's
`name` (e.g. `paginate-last-full-page-no-cursor.json`). Every file is a single
JSON object:

| Field | Required | Meaning |
| --- | --- | --- |
| `name` | yes | Case slug; must equal the filename stem. |
| `$comment` | no | Author note: what the case pins, and where the expected value was derived from when it is non-obvious. Keep concise. |
| `schema` | yes | The schema wire object exactly as a client pushes it (`{"tables": {"<name>": {"fields": {...}, "indexes": [...], ...}}}` — the `SchemaDef` shape from `server/src/schema/`). Do NOT use golden-vector's flat `schema_table`/`schema_fields` shorthand; that is a legacy convention local to `golden-vector.json`. |
| `seed` | yes | Documents inserted (in array order, via the normal insert path) before the op. Either a plain doc object (legal only when `schema` declares exactly one table) or `{"table"?: "...", "doc": {...}, "$id"?: "<label>"}` (`table` may be omitted when the schema has exactly one table). Disambiguation: an entry is a wrapped entry iff it is an object with a `doc` key whose value is an object; any other object is a plain doc — so a table with a field literally named `doc` holding an object is inexpressible as a plain seed, and corpus tables never declare one. |
| `op` | yes | `{"query": <Query DSL>}`, `{"txn": {"steps": [<Step DSL>]}}`, or `{"migrate": {"directives": [<Directive>...], "dryRun": <bool>}}` — the query/txn wire shapes from `server/src/dsl.rs`; the `migrate` block is the admin `MigrateRequest` wire shape (`server/src/migrate/mod.rs`, the same directives `wire-corpus.json`'s `migrate_requests` exercises). |
| `op.idempotencyKey` | no | A string, legal only beside `op.txn`. The transaction runs under this idempotency key instead of unkeyed. |
| `op.priorTxn` | no | A second transaction (same shape as `op.txn`), legal only with `op.idempotencyKey`. It runs first, under the same key, after seeding and before `dbReadOnly` is armed, and it must succeed. `op.txn` is then the key's reuse: an equal transaction replays the first result, a different one fails with `IDEMPOTENCY_MISMATCH`. The server runner sends keyed cases through `Committers::mutate`, because the unkeyed `execute_txn` path never reads the dedup table. |
| `pushError` | no | `{"code": "<CODE>"}` — when present, the schema PUSH itself is expected to fail, and the push is the whole case: the runner attempts the push and asserts the failure's code (the same `{code}` object and code-only matching `expect.error` uses; never message text). A `pushError` case carries no `seed`, `op`, `then`, or `expect`. |
| `dbReadOnly` | no | `true` arms the per-database read-only freeze AFTER seeding (the seeds are pre-freeze writes; the op runs against the frozen engine). While frozen, every txn fails with `READ_ONLY` while queries still execute — each runner models the freeze the same way (the server runner flips the real `rtdb_auth.databases.read_only` flag and consults the same `db::is_read_only` gate helper the committer's Mutate arm consults). Transport-level gating is pinned by `server/tests/read_only_test.rs`, not the corpus. |
| `expect` | yes | The expected result (see below), or `{"error": {"code": "<CODE>"}}` for error cases, or the string `"$prior"` on an `op.priorTxn` case: the op's result must equal the `priorTxn` result exactly, minted ids included (`normalize` does not apply). Use it for every replay case. |
| `unordered` | no | `true` when `expect` (or `then.expect`) is an array of docs with no deterministic order; compare as a sorted set (see [Determinism rulings](#determinism-rulings)). |
| `normalize` | no | Keys projected out of both the actual and expected trees before comparison — the projection applies RECURSIVELY to every object in both trees (docs nested inside `paginate.docs`, step results, ...). Defaults to `["_id", "_creationTime", "_version"]` when absent; a present list REPLACES the default (txn cases add `"id"` for minted step-result ids). |
| `expect_next_cursor` | paginate cases | `true`/`false`: assert the `paginate` result carries (or omits) a `nextCursor`. The cursor value itself is generated and never compared. Required on every paginate case whose `expect` is a result (a paginate error case asserts the error instead and carries no `expect_next_cursor`). |
| `then` | no | `{"query": <Query DSL>, "expect": ..., "unordered"?, "normalize"?}` — a follow-up read executed after `op` succeeds and its `expect` has been checked. For write-then-read visibility cases (soft delete, defaults, upsert-patch). Inherits the case-level `normalize` unless it gives its own. On an error case (`expect` is `{"error": ...}`) `then` runs after the code is asserted and checks what the failed op left behind; a case whose error must write nothing carries one. |
| `principal` | no | `{"tables": ["<table>", ...]}` — execute the op (and `then`) as a machine TOKEN scoped to exactly these tables instead of under bypass. SERVER-RUNNER-ONLY: the server runner mints a real machine token for the case's database with the declared allowlist and resolves it through the production bearer path, so the corpus pins the full mint → resolve → enforce chain; the client engines are in-memory filter engines that never see tokens, so a `principal` case carries `skip` entries for all six clients and the client-visible surface (the FORBIDDEN `subscribeErr` frame) stays pinned by `wire-corpus.json` frames. `tables` must be a non-empty array (an empty allowlist means unrestricted). Seeds and the schema push stay bypass (setup, not behavior), and a `principal` case cannot carry `op.migrate` (the admin path takes no principal). The live-subscription half of token narrowing (narrowing a token ends its stored subscriptions with `subscribeErr` FORBIDDEN) is asynchronous and stays pinned by `server/tests/adv_r3_token_scope.rs`. |
| `skip` | no | `{"ts" \| "rust" \| "python" \| "server" \| "swift" \| "go" \| "kotlin": "reason"}` — a named runner may skip the case, loudly, until the gap is closed. Absent means every runner must execute the case. |

### `expect` shapes

The expected value is the serialized result of the operation, with `normalize`
keys projected out:

- **query op** — the serialized `QueryResult`:
  - `collect`/`take` → array of docs; `get`/`first`/`unique` → doc object or `null`
  - `paginate` → `{"docs": [...]}` (plus the case-level `expect_next_cursor`)
  - `count` → bare integer
  - `distinct` → array of scalar values (ascending; NULL index values are
    included — the server SQL is `SELECT DISTINCT to_jsonb(col) … ORDER BY v`,
    where a missing optional value projects to SQL NULL, sorts last under
    the ORDER BY default, and decodes to JSON `null`)
  - `aggregate` → bare scalar (`null` over an empty match set) or, with
    `groupBy`, an array of `{"key", "value"}` rows sorted by key ascending;
    rows missing the group field form one `key: null` group sorted last
    (Postgres `GROUP BY` includes the SQL NULL group under `NULLS LAST`), and
    a group whose aggregate input is entirely NULL aggregates to
    `value: null` (SQL aggregates ignore NULL rows, so a partially-present
    group aggregates the present values). An optional `having` map filters
    groups by a predicate over aggregate values (compiled to SQL `HAVING`;
    the result cap applies after it), and a grouped result at the result cap
    comes back as `{"groups": [...], "truncated": true}` instead of a bare
    array — under the cap the bare array form is unchanged
- **txn op** — array of per-step results: `insert` → `{"id"}`; `patch`,
  `replace`, `delete`, `undelete`, `expectVersion`, `expectAbsent` → `null`;
  `upsert` → `{"id", "inserted"}`; `patchByQuery` → `{"patched", "truncated"}`;
  `deleteByQuery` → `{"deleted", "truncated"}`
- **error case** — `{"error": {"code": "..."}}`. The code string is one of the
  `ErrorCode` wire names from `server/src/error.rs` (`BAD_REQUEST`,
  `NOT_FOUND`, `SCHEMA_VIOLATION`, `PRECONDITION_FAILED`, ...). Only the code is
  asserted — never message text.

## How a runner executes a case

1. Create a fresh database/instance, push `schema` through the normal
   schema-push path. If the case carries `pushError`, the push is EXPECTED to
   fail: assert its failure code and stop — the case has no seed, op, `then`,
   or `expect` (a push that succeeds fails the case loudly).
2. Insert each `seed` entry through the normal insert path — the `doc` member
   of a wrapped entry (into its `table`, or the single declared table), with
   any `$id` label stripped first and never sent — recording
   `label → minted id` when labeled.
3. Substitute placeholders (see below) throughout `op` — and `then.query` if
   present.
4. If `op.query.paginate.cursor` is the `"$prev"` sentinel: first execute the
   same query with the `cursor` field removed, take that page's `nextCursor`
   (fail loudly if there is none), then execute the query with it. `expect` and
   `expect_next_cursor` describe the SECOND page.
5. Execute `op`. If `expect` is an error object, assert the failure's `code`.
   Otherwise assert success and compare the result to `expect` after applying
   `normalize` projection, `unordered` (if set), and numeric-tolerant equality.
   A `migrate` op runs the package's real migrate path over `op.migrate`'s
   directives (`dryRun` honored); its result — `{applied, schema, directives}`
   (the derived schema plus per-directive reports; report `sampleChanges[].id`
   is minted, so those cases carry `"id"` in `normalize`) — compares like any
   op result, and the DERIVED schema replaces the case schema for `then`.
6. If `then` is present, execute `then.query` and compare to
   `then.expect` the same way.

Runners iterate every file in `semantics/` — adding a case is data-only. A case
a runner cannot express fails loudly (use `skip` with a reason, never a silent
drop). Runners must not advance time, tick schedulers, or run a TTL reaper
between seeding and the op: the corpus pins synchronous semantics only. A case carrying `principal`
changes the execution context for the SERVER runner only: it mints a real
machine token for the case's database and executes the op and `then` under the
token's resolved allowlist (seeds stay bypass) — the six client engines skip
such cases loudly via `skip` because token narrowing has no client-side
behavior of its own.

## Determinism rulings

These rules are binding on authors and runners alike; a case that cannot obey
them is not a corpus case.

1. **No generated values in `expect`.** Expected rows contain only values the
   fixture itself supplied (seed literals, wire inputs, or values derived from
   them deterministically). Anything minted at run time (`_id`,
   `_creationTime`, `_version`, step-result `id`, cursors) is either projected
   out via `normalize` or asserted structurally (`expect_next_cursor`).
2. **Order is asserted only when deterministic.** A multi-row `expect` produced
   by a query with an explicit `order` over an index is compared as a sequence.
   Sequence comparison is also licensed for the terminals' implicit ORDER BY —
   `distinct` (ascending) and grouped `aggregate` (`groupBy`, key-ascending) —
   whose order is deterministic by construction. Any other multi-row `expect`
   must carry `"unordered": true` and is compared
   as a multiset: sort both sides by each row's canonical JSON (compact
   serialization with object keys sorted recursively) and compare
   element-wise. This mirrors golden-vector's `expected_unordered`.
3. **Values stay in the DSL's typed universe.** `number` fields are JSON
   numbers; `int64` fields are decimal STRINGS end to end (wire form — a
   `{"type":"int64"}` field stores, binds, and returns `"42"`, never `42`);
   `bytes` are base64 strings; vectors are arrays of numbers. Within the JSON
   numbers, comparison is numeric-tolerant (`6 == 6.0`), mirroring
   golden-vector, so SQL `numeric` and client `f64` agree.
4. **Error cases assert `code` only** — messages are not part of the contract.
5. **Case isolation.** Each case gets its own schema and seed; never rely on
   another case's data, on wall-clock time, or on insert-order tiebreaks
   (btree scans tiebreak on `created_at`/`id`, which the `unordered` ruling
   keeps out of the comparison).

## Substitution placeholders

Placeholders exist because ids and cursors are minted at run time and cannot be
written literally. Runners implement exactly these three:

| Placeholder | Where | Expands to |
| --- | --- | --- |
| `"$id": "<label>"` | a `seed` entry | Nothing in-band: the runner strips the key before inserting and records `label → minted id`. |
| `{"$idRef": "<label>"}` | anywhere in `op` / `then.query`, and in a `seed` doc (references to EARLIER `$id`-labeled seeds only — ids mint later in array order, so forward references are an authoring error) | The recorded id string for that seed label (e.g. the value for a `get`, a `patch`/`delete` step's `id`, or an `Id`/`Array<Id>` field on a later seed doc — lookups need real cross-doc id references, which no other placeholder expresses). |
| `"$prev"` | `op.query.paginate.cursor` | The `nextCursor` of the same query's first page (see step 4 of the runner algorithm). |

Placeholders never appear in `expect` — expectations use `normalize` instead.

## Adding a case

1. Copy the closest existing case and edit; keep one behavior per case.
2. Derive the expected value from the server (run it if in doubt), and cite the
   derivation in `$comment` when it is non-obvious.
3. Check the determinism rulings — especially `unordered` and `normalize`.
4. Name the file for the behavior (`<area>-<specifics>.json`), and make `name`
   match the filename.
5. `jq . <file>` must parse. Each runner enumerates the corpus directory at
   test time, so adding a file is picked up automatically — no count to bump.

## Promoting property-test counterexamples

When `txn_dsl_server_vs_in_memory_parity` or
`migrate_dsl_server_vs_in_memory_parity` fails, the harness writes the shrunk
transaction or migration case to the repository-root
`target/proptest-counterexamples/<name>.json` (the server test binary resolves
`CARGO_MANIFEST_DIR/../target`, so this is the repository `target/`, not
`server/target/`). The file is a complete, runnable semantics-corpus case:
`expect` is captured from the server at export time (transaction step results
or error, and migration's applied flag, derived schema, directive reports, and
the post-migration query result for apply/other phases). Dry-run preview
envelopes omit `then` because their database is rolled back. Transaction envelopes label the first seeded
document with `$id: "seed"` and render its `seed-id` operands as
`{"$idRef": "seed"}`; minted `id` and `scheduleId` results are covered by
`normalize`. Only preamble-minted `cancelSchedule` steps are omitted because
the corpus `$idRef` contract names seeded documents only; literal
`missing-schedule-id` error probes are retained. The query-parity,
cap-overflow, and destructive-schema properties persist failures as
`proptest-regressions/` seeds and do not export envelopes.

Replay one generated file through the real corpus loader (from the repository
root):

```bash
RTDB_COUNTEREXAMPLE=target/proptest-counterexamples/<name>.json \
  cargo test --manifest-path server/Cargo.toml --all-features --test main \
  semantics_corpus_counterexample -- --ignored
```

To inspect one generated file before promotion, use `jq` directly:

```bash
jq . target/proptest-counterexamples/<name>.json
```

Before committing a regression, copy the file into `wire-corpus/semantics/`,
review the server-captured `expect`, choose `unordered` and `normalize` as
required by the determinism rulings, and give it a stable kebab-case name
(`name` must equal the filename stem). The committed case is then loaded by
every corpus runner.

## Error-code parity

`error-codes.json` is a flat `{code, httpStatus}` table, one row per
`server/src/error.rs::ErrorCode` variant, in enum declaration order — not a
`semantics/` case (it has no schema/seed/op) and not part of
`wire-corpus.json` (whose `error_envelopes` section pins a handful of sample
envelopes for wire round-trip, not the full closed set with statuses).

**Authoring rule:** any change to `ErrorCode` (add, remove, rename a wire code,
or change its HTTP status) ships with an update to `error-codes.json` in the
same commit, and a matching update to every client's error-code type
(`ts-client/src/errors.ts`, `rust-client/src/error.rs`,
`python-client/src/par_rt_db/errors.py`,
`swift-client/Sources/ParRtDbClient/Errors.swift`, the Go client's
`go-client/errors/` (see below), and
`kotlin-client/src/main/kotlin/dev/parrtdb/errors/Errors.kt`). This mirrors the semantics
corpus's authoring rule above.

**Enforcement:**

- **Server** (`server/src/error.rs::tests::error_codes_match_wire_corpus`):
  regenerates the table from the enum through an exhaustive match — no
  catch-all arm — so adding a variant fails the crate to compile until the
  match (and `RtDbError::status`, itself already exhaustive) is updated; the
  test then diffs the regenerated table against the committed JSON.
- **Clients**: each of the six client corpus test files
  (`rust-client/tests/wire_corpus.rs`, `ts-client/tests/wire-corpus.test.ts`,
  `python-client/tests/test_wire_parity.py`,
  `swift-client/Tests/ParRtDbClientTests/WireCorpusTests.swift`,
  `go-client/wire/wire_corpus_test.go` + `go-client/wire/error_codes_test.go`,
  `kotlin-client/src/test/kotlin/dev/parrtdb/corpus/CorpusTests.kt`) asserts every
  corpus code is known to that client's error-code type, and vice versa
  (Python's `StrEnum` and Swift's `CaseIterable` enumerate their own variants
  automatically; TS and Rust hand-maintain a parallel `ALL` list, so a
  forgotten update there is a test-time catch, not a compile-time one). Python
  additionally asserts its per-code HTTP status against `httpStatus`
  (`RtDbError.status_code`); the Go client asserts it too (`errors.HTTPStatus`);
TS and Rust don't model an HTTP status per code,
  so they check the code set only.
- **Go's table is generated** (ARC-001): the Go client's enumerated table —
  the `ErrorCode` constants, the `httpStatus` map, and `AllCodes()` — lives in
  the committed `go-client/errors/error_codes_gen.go`, generated from this
  fixture by `make gen-error-codes` (a `go:generate` directive in
  `go-client/errors/errors.go`; the generator is
  `go-client/internal/gen/errorcodes`). Run it in the same change as any
  fixture update; `TestErrorCodesCorpus` additionally pins `AllCodes()` to
  fixture order, so a stale or hand-edited table fails the Go suite.
- **Swift's expected list is derived** (ARC-001): the one hand-typed
  expected-code set the swift client carried
  (`ErrorsCursorTests.errorCodeIsTheFullServerSet`) now loads this fixture at
  test time instead — no Swift-side code list to fall out of sync.

## Query combination rules

`query-combinations.json` is the declarative source of truth for which
clauses of the read `Query` DSL may not be set together — the rule set that
`server/src/query/mod.rs`/`terminals.rs`'s `compile_query`, the six clients'
`check_query_combinations`/`checkQueryCombinations`/
`_check_query_combinations` (plus, in every client, the `get`/`vectorSearch`/
`hybridSearch`/`search` terminal-executor guards those functions don't own)
hand-enforce today, and the Go client's in-memory engine
(`go-client/inmemory/combinations.go`) already evaluates this exact table at
runtime — the plan is to replace the remaining hand-written checkers with one
evaluator reading this table; today it exists purely to
**document and pin** the union of those rules with a corpus case per rule, so
a rule silently added to one checker and missed in another shows up as a
`query-combo-*` case failing on the runner that lacks it.

### Table format

```json
{
  "$comment": "...",
  "clauses": ["get", "index", "eq", "gt", "gte", "lt", "lte", "order", "take",
              "unique", "first", "count", "distinct", "aggregate", "paginate",
              "filter", "search", "vectorSearch", "hybridSearch"],
  "rules": [
    { "id": "get-excludes-index", "forbid": ["get", "index"],
      "code": "BAD_REQUEST", "message": "get cannot be combined with index, ..." },
    { "id": "terminal-exclusive",
      "atMostOne": ["aggregate", "count", "distinct", "first", "get", "paginate", "take", "unique"],
      "code": "BAD_REQUEST", "message": "only one terminal may be set" }
  ]
}
```

- `clauses` — every read-`Query` clause name a rule can reference (wire
  camelCase, e.g. `vectorSearch`).
- `rules[].forbid` — a 2-element set that may not **both** be present on a
  query; the pairwise primitive every rule ultimately reduces to.
- `rules[].atMostOne` — a set of which **at most one** member may be present.
  Only used where every pairwise combination within the set is independently
  confirmed forbidden (a full clique) — using it for a non-clique group would
  wrongly reject a legal combination of two of its members (e.g. `index` and
  `eq`, which combine legally outside a terminal context). The table currently
  has two: `terminal-exclusive` (the 8-member result-shaping terminal clique:
  `get`, `unique`, `first`, `count`, `distinct`, `aggregate`, `paginate`,
  `take`) and `search-mode-exclusive` (`search`, `vectorSearch`,
  `hybridSearch`).
- `rules[].code`/`.message` — the server's canonical `RtDbError` code and
  message text (the server is the wire/behavior authority throughout this
  codebase). **Only `code` is part of the enforced contract** — per
  determinism ruling 4 above, corpus cases assert error `code`, never message
  text, so `message` is documentation, not something a runner is checked
  against.

**The authoring rule:** a new clause, or a new combination restriction on an
existing clause, lands in `query-combinations.json` (a new `rules[]` entry, or
a clause added to an existing `forbid`/`atMostOne` set) plus one
`semantics/query-combo-<rule-id>.json` case in the same change — the same
"behavior ships with a pinning case" rule as [above](#the-authoring-rule),
specialized to this table. A rule id must equal the `<rule-id>` suffix of its
case's filename; `server/src/query/combinations_coverage.rs`'s tests fail the
build if a rule has no matching case, or a `query-combo-*` case has no
matching rule (guarding both directions — a rule added without a case, and a
stale case left behind after a rule is renamed or removed).

## Spec-table corpus

`spec/` holds the ENH-052 spec-table corpora — **pure decision tables
generated from the server's own implementation**, not hand-authored cases.
Each fixture is a `{"$comment", "rows"}` document whose rows are computed by
calling the server function the table pins (today:
`schema::indexed_column_type` for the column-type family and
`txn::stamp_computed` + `value_expr::eval_value_expr` for the computed-field
stamping family, both via `server/src/spec_corpus/`), so the committed
fixture can never disagree with the code that owns the semantics.

- [`spec/index-column-types.json`](spec/index-column-types.json) — the
  FieldType → Postgres column-type mapping shared by the server and all six
  client in-memory engines. One row per representative per `FieldType`
  variant (plus the sub-shapes the mapping distinguishes: `Id` with/without
  `onDelete`, string vs non-string `Literal`, empty vs string-literal vs
  mixed `Union`, `Optional` over two inner types). Indexable rows carry
  `{"fieldType", "columnType", "nullable"}` — `columnType` is the server's
  raw Postgres string (`"double precision"`, not a client enum spelling);
  non-indexable rows carry `{"fieldType", "error": true}`.

- [`spec/aggregate-terminals.json`](spec/aggregate-terminals.json) — the
  aggregate-terminal decision table shared by the server and all six client
  in-memory engines. One row per representative per `(aggregate op × input
  shape)` the wire outcome distinguishes: count over an empty match (0) vs
  rows-not-values, sum/avg/min/max over empty/all-null/partial-null inputs,
  float arithmetic, int64 exactness (decimal-string sums past 2^53 and past
  `i64::MAX`, min/max through the same convention, avg as a plain JSON
  number), booleans (false < true), the plan-time non-numeric rejection of
  sum/avg, grouped keys ascending with the NULL group last, int64 group keys
  as numerically-ordered decimal strings in both the legacy `{key,value}`
  and wire-v2 `{keys,values}` shapes (RT-105), an all-null
  group (null value), grouped count, and the wire-v2 multi-op
  `{alias: value}` object. Each row carries the wire schema fragment
  (`fields` + one btree `index`), seed `docs`, the `eq` prefix, the wire
  `AggregateSpec`, and the bare wire value. Two shapes Postgres cannot put
  on the wire are deliberately excluded: a float sum overflowing to infinity
  (the server query fails; the engines return null) and text min/max (server
  collation is not pinned cross-language).

- [`spec/computed-stamping.json`](spec/computed-stamping.json) — the
  computed-field stamping decision table (ENH-028) shared by the server and
  all six client in-memory engines. One row per representative per closed
  `ValueExpr` grammar node (`field`, `literal`, `concat`, `add`/`sub`/`mul`/
  `div`, `coalesce`, `lower`/`upper`/`trim`, `cast` over all four targets,
  `now`, `case`) and per stamping-layer rule (null removes the key, non-null
  overwrites any client-supplied value, an evaluation error fails the write
  as `BAD_REQUEST` naming the field; SQL-NULL propagation precedes the
  divide-by-zero check; `trim` strips spaces only; `coalesce` evaluates
  lazily). Each row carries the wire schema fragment (`fields` + `computed`,
  the spelling every client parses for pushSchema), an `inputDoc`, and the
  stamp's outcome — `{"stampedValues": {...}}` where a JSON-null entry means
  the key must be ABSENT after stamping, or `{"error": true}`. Two rows the
  JS number model cannot express are deliberately excluded: `cast.toInt64`
  of a float-spelled integer payload (`3.0` — JSON.parse erases the
  int/double payload distinction) and the field text form of a float-spelled
  integral number (`5.0` vs `5`); both are pinned server-side by
  `server/src/value_expr.rs`'s unit tests instead.

- [`spec/pagination.json`](spec/pagination.json) — the btree keyset-pagination
  decision table shared by the server and all six client in-memory engines,
  computed from the server's reference walk of the paginate SQL
  (`query/terminals.rs::compile_paginate_terminal` +
  `build_cursor_conditions` + `execute_paginate_terminal`'s minting, via
  `server/src/spec_corpus/pagination.rs`). One row per representative per
  wire-visible rule: first-page derivation, asc/desc walks over the OR-of-AND
  resume predicate (a prefix-equal cursor re-serves its boundary row via the
  tiebreaker tail; a past-end tail skips the whole boundary group), asc NULLS
  LAST / desc NULLS FIRST, absent optional keys, insertion-order tie-breaks
  within an equal prefix, exhausted cursors, the truncate-before-mint order
  (numItems 0 pages empty with NO next cursor), multi-column keysets, int64
  columns sorting numerically through decimal strings, booleans (false <
  true), and the cursor arity/kind rejections (BAD_REQUEST). Cursor values
  are carried RAW and each runner encodes them through its own codec;
  tiebreaker extremes (created_at 0 / 4e12, id '' / 'zzzz') keep every
  expected page engine-neutral. Deliberately excluded: cursors over the ranked terminals
  (search/vectorSearch rank keys are engine-minted stand-ins, covered by the
  semantics corpus), the numItems > 4096 clamp (a fixture would need 4097
  docs), and malformed-base64 cursors (semantics corpus
  `error-paginate-malformed-cursor`). Cursors carrying a JSON-null index
  value are pinned by the `paginate-null-group-asc`/`paginate-null-group-desc`
  semantics cases.

- [`spec/validation.json`](spec/validation.json) — the push-schema
  validation decision table shared by the server and all six client
  in-memory engines, computed by running the server's own
  `SchemaDef::validate` over every row of the hand-maintained input matrix
  (`server/src/spec_corpus/spec_corpus_validation_rows.json`), so a rule change flips the
  pinned row automatically. One row per representative per rule the wire
  outcome distinguishes; each reject row violates exactly one rule, so
  cascade ordering never changes the outcome. Field-type/index/ttl/updatedAtField/
  autoIncrementField/onDelete/constraints rules reject as SCHEMA_VIOLATION;
  computed rules reject as BAD_REQUEST; the accept rows pin the inclusive
  boundary cases (ttl with its required index, int64 autoIncrement,
  optional-id setNull with its required index, min == max bounds, the
  string-kind-over-int64 computed special case, search and vector indexes,
  and every declaration combined in one table). Deliberately excluded: rules
  the existing semantics corpus already pins (authorize olderThan,
  partial-index where olderThan, computed undeclared-reference, computed
  static-kind string-to-number, computed case-when principal markers,
  constraints invalid-regex, constraints min-on-string-field) and rules that
  stay server-side (identifier formats, table and field name case-collision, owner/collaborator
  field type rules, defaults validation, vector-spec deep rules,
  search-language placement/format, trgm placement — the in-memory engines
  deliberately mirror a subset). The family's first run caught a real
  divergence: the rust engine shipped no push-time `onDelete` validation at
  all (its own docs said the shapes "stay server-side" while the other five
  mirrors implemented the FM-33 rules), and two rust cascade fixtures lacked
  the required single-field index — both fixed to the server contract.

- [`spec/cursor-encoding.json`](spec/cursor-encoding.json) — generated by the
  production `pagination::encode_cursor` and `decode_cursor` functions. All six
  clients assert standard padded base64 tokens, decoded scalar keysets with
  ordered created_at/id tails, and rejection of invalid base64, UTF-8, JSON,
  and non-array JSON. Query-specific cursor arity and kind checks remain in
  `pagination.json`.

- [`spec/patch-semantics.json`](spec/patch-semantics.json) — generated by
  production `txn::apply_patch`, including value and whole-document validation.
  Every client asserts shallow object replacement, array replacement, optional
  null-unset versus nullable-inner null storage, no-op patches, and invalid
  type, array element, required-null, and unknown-field rejections.

- [`spec/search-modes.json`](spec/search-modes.json) — generated through the
  production query compiler. All six clients execute each query on an empty
  schema-backed engine to pin default and explicit tsquery mode, declared trgm
  mode, mode-specific snippet/ranking/similarity options, inclusive similarity
  bounds, and empty-query or missing-index `BAD_REQUEST` failures. This table
  pins admission rather than cross-engine search ranking.

- [`spec/counter-ops.json`](spec/counter-ops.json) — generated by the same
  `counter_value` and `counter_next` helpers called by `step_adjust_counter`.
  Every client exercises transactions for safe integer increments/decrements,
  inclusive bounds, bound rejection (not clamping), safe-integer overflow,
  fractional current values, and optional-number/null behavior.

- [`spec/filter-operators.json`](spec/filter-operators.json) — generated through
  production `query::compile_query`, including schema-level operator guards and
  filter bind typing. All six clients assert admission and `BAD_REQUEST` codes
  across every field-type variant, indexed/unindexed scalar paths, null and
  cross-type operands, ordering, `contains`, `in`, `exists`, and read-context
  `olderThan` rejection. Regenerate with `make gen-spec-filter-operators` when
  filter admission changes. This table pins compilation, not per-row matching.

**Authoring rule:** a change to the pinned semantics (a new `FieldType`
variant, a mapping change in `indexed_column_type`, a new `ValueExpr` node,
a new `Cast` target, a stamping-semantics change in `stamp_computed` or
any of its six client ports, a new `AggregateOp` variant, or an
aggregate-reduction change in the server's aggregate terminal or any of its
six client ports, a paginate/cursor-semantics change in the server's
paginate terminal or any of its six client ports, or a push-validation rule
change in `schema::validate` or any of its six client mirrors) regenerates
the affected fixture —
`make gen-spec-index-column-types` /
`make gen-spec-computed-stamping` /
`make gen-spec-aggregate-terminals` /
`make gen-spec-pagination` /
`make gen-spec-validation` — and lands the regenerated table **in
the same change**, updating whichever client ports moved with it. A client port
that drifts from a committed table fails that client's spec-corpus runner; a
variant or grammar node added without a representative row fails the
generator's exhaustive match (a compile error in `server/src/spec_corpus/mod.rs`,
`server/src/spec_corpus/pagination.rs`, or
`server/src/spec_corpus/validation.rs`'s rule-family list; the validation
matrix's rows live in `server/src/spec_corpus/spec_corpus_validation_rows.json` and the
server's own `SchemaDef::validate` computes every row's outcome).

**Enforcement:** `make gen-spec-index-column-types-check`,
`make gen-spec-computed-stamping-check`,
`make gen-spec-aggregate-terminals-check`,
`make gen-spec-pagination-check`, and
`make gen-spec-validation-check` (`checkall` legs) diff each committed
fixture against a fresh generation; the server's `spec_corpus/mod.rs` and
`spec_corpus/pagination.rs` tests pin the same property in-crate. Each of the
seven runners — server, ts-client
(`tests/spec-corpus.test.ts`), rust-client
(`tests/wire_corpus.rs::spec_corpus` + `::computed_stamping_corpus` +
`::pagination_corpus`),
python-client (`tests/test_spec_corpus.py`), go-client
(`inmemory/spec_corpus_test.go`), kotlin-client
(`inmemory/SpecCorpusTest.kt` + `ComputedStampingSpecCorpusTest` +
`PaginationSpecCorpusTest`), and
swift-client (`SpecCorpusTests.swift` +
`ComputedStampingSpecCorpusTests` + `PaginationSpecCorpusTests` +
`ValidationSpecCorpusTests`) — asserts
its own port against every row of all five families, plus each surface's own
variant/op coverage check (a variant added without a fixture row fails that
surface's coverage test).
