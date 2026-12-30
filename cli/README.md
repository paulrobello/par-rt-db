# rtdb CLI

A small operator CLI for [par-rt-db](../README.md), wrapping
[`par-rt-db-client`](../rust-client) for CI and admin workflows against a running
instance: list/create/clone databases, push schema, query/mutate, mint/revoke
tokens, manage sessions, run schema migrations, observe/cancel durable
workflow runs, and tail the live op feed. Cargo binary name `rtdb`.

## Install

```sh
cargo install --path cli      # from the repo root
# or: cd cli && cargo build
```

## Usage

```sh
rtdb --url https://rtdb.example.com --admin-key $RTDB_ADMIN_KEY list-dbs
rtdb --url https://rtdb.example.com --admin-key $RTDB_ADMIN_KEY create-db kanban
rtdb --url https://rtdb.example.com --admin-key $RTDB_ADMIN_KEY push-schema --db kanban schema.json
rtdb --url https://rtdb.example.com --db kanban --token $RTDB_TOKEN mutate '@seed.json'
rtdb --url https://rtdb.example.com --db kanban --token $RTDB_TOKEN query '{"table":"items","take":10}'
```

`@<path>` reads a JSON argument from a file; otherwise the argument is parsed as
JSON inline. `--url` is **required** (there is no default) and falls back to the
`RTDB_URL` env var; `--db` selects the target database for data
(query/mutate) commands; `--token` is a per-db machine token and `--admin-key`
is the boot `RTDB_ADMIN_KEY` for admin commands.

## Configuration

Every global flag (`--url`, `--db`, `--token`, `--admin-key`) has an environment-variable fallback — the preferred path, since
flag values are visible in `ps` output and shell history (SEC-204; the CLI
prints a warning when it sees a credential on the command line):

Which commands consume each credential:

- `RTDB_URL` / `--url` — every command (required; there is no default).
- `RTDB_DB` / `--db` — `query`, `mutate`, `push-schema`, `migrate`, `explain`, `workflows`.
- `RTDB_TOKEN` / `--token` — `query` / `mutate` (machine token).
- `RTDB_ADMIN_KEY` / `--admin-key` — every admin subcommand.

The full flag ↔ env mapping (kept in sync with the CLI definitions) is
generated in
[Global flags and environment variables](#global-flags-and-environment-variables)
below.

## Commands

The command reference in this section is generated from the CLI's own argument
definitions (`cli/src/args.rs`) by `make cli-docs`, and `make cli-docs-check`
(part of `make checkall`) fails when it is stale — a subcommand cannot land
undocumented. Do not edit between the markers by hand.

<!-- cli-reference:begin -->
Full `rtdb --help` output:

```text
Operator + CI CLI for par-rt-db

Usage: rtdb [OPTIONS] --url <URL> <COMMAND>

Commands:
  list-dbs      List every database on the instance. (admin)
  create-db     Create a new database. (admin)
  clone-db      Clone a database (schema + documents) into a new one. (admin)
  backup        Manage instance-wide PostgreSQL backups. (admin)
  restore       Restore a backup into a fresh rtdb_restored_<stamp> database. (admin)
  push-schema   Push a SchemaDef JSON file to `--db`. (admin)
  mint-token    Mint a machine token for a database. (admin)
  revoke-token  Revoke a machine token by id. (admin)
  sessions      Manage active interactive sessions. (admin)
  merge-users   Merge an anonymous user into a real one, synchronously. (admin)
  query         Run a Query JSON against `--db` and print the result. (machine token)
  watch         Tail a live Query against `--db`: print the initial result, then every subsequent update until Ctrl-C. (machine token)
  mutate        Run a Transaction JSON against `--db` and print step results. (machine token)
  mutate-batch  Run N independent transactions against `--db` in one round trip (`/api/mutate-batch`); one failing entry does not roll back the others. (machine token)
  import        Bulk-load a JSONL file into one table of `--db`: one JSON object per line, sent as bounded insert/upsert transactions with per-batch progress on stderr. (machine token)
  migrate       Apply (or preview with `--dry-run`) a migration directives JSON file to `--db`. (admin)
  explain       Explain a Query's compiled SQL against `--db` without running it. (admin)
  slow-queries  List recent slow queries across the instance. (admin)
  workflows     Manage durable workflow runs in `--db`. (admin)
  changes       Print one page of durable document changes as NDJSON. (machine token)
  ops           Inspect the instance-wide document op feed. (admin)
  help          Print this message or the help of the given subcommand(s)

Options:
      --url <URL>              Server base URL (e.g. https://rtdb.example.com) [env: RTDB_URL=]
      --db <DB>                Database name — used by `query`, `watch`, `mutate`, and `push-schema` [env: RTDB_DB=]
      --token <TOKEN>          Machine token for `query` / `watch` / `mutate` [env: RTDB_TOKEN]
      --admin-key <ADMIN_KEY>  Instance admin key — bearer for every admin subcommand [env: RTDB_ADMIN_KEY]
  -h, --help                   Print help
  -V, --version                Print version
```

### Global flags and environment variables

| Flag | Env var | Description |
| --- | --- | --- |
| `--url <URL>` | `RTDB_URL` | Server base URL (e.g. https://rtdb.example.com) **(required)** |
| `--db <DB>` | `RTDB_DB` | Database name — used by `query`, `watch`, `mutate`, and `push-schema` |
| `--token <TOKEN>` | `RTDB_TOKEN` | Machine token for `query` / `watch` / `mutate` |
| `--admin-key <ADMIN_KEY>` | `RTDB_ADMIN_KEY` | Instance admin key — bearer for every admin subcommand |

### `rtdb list-dbs`

```text
List every database on the instance. (admin)

Usage: rtdb list-dbs

Options:
  -h, --help  Print help
```

### `rtdb create-db`

```text
Create a new database. (admin)

Usage: rtdb create-db <NAME>

Arguments:
  <NAME>  Database name to create

Options:
  -h, --help  Print help
```

### `rtdb clone-db`

```text
Clone a database (schema + documents) into a new one. (admin)

Usage: rtdb clone-db <FROM> <TO>

Arguments:
  <FROM>  Source database to clone from
  <TO>    Destination database name (must not already exist)

Options:
  -h, --help  Print help
```

### `rtdb backup`

```text
Manage instance-wide PostgreSQL backups. (admin)

Usage: rtdb backup <COMMAND>

Commands:
  create    Start a backup asynchronously; poll `backup list` for completion
  list      List backup names, sizes, and timestamps; report running status on stderr
  download  Download a backup to a new local file (never overwrites an existing file)
  delete    Delete a backup file from the server
  help      Print this message or the help of the given subcommand(s)

Options:
  -h, --help  Print help
```

#### `rtdb backup create`

```text
Start a backup asynchronously; poll `backup list` for completion

Usage: rtdb backup create

Options:
  -h, --help  Print help
```

#### `rtdb backup list`

```text
List backup names, sizes, and timestamps; report running status on stderr

Usage: rtdb backup list

Options:
  -h, --help  Print help
```

#### `rtdb backup download`

```text
Download a backup to a new local file (never overwrites an existing file)

Usage: rtdb backup download <NAME> <FILE>

Arguments:
  <NAME>  Backup file name on the server
  <FILE>  Destination file path

Options:
  -h, --help  Print help
```

#### `rtdb backup delete`

```text
Delete a backup file from the server

Usage: rtdb backup delete --confirm <CONFIRM> <NAME>

Arguments:
  <NAME>  Backup file name to delete

Options:
      --confirm <CONFIRM>  Typed confirmation — must equal the backup name
  -h, --help               Print help
```

### `rtdb restore`

```text
Restore a backup into a fresh rtdb_restored_<stamp> database. (admin)

Usage: rtdb restore --confirm <CONFIRM> <NAME>

Arguments:
  <NAME>  Backup file name to restore

Options:
      --confirm <CONFIRM>  Typed confirmation — must equal the backup name
  -h, --help               Print help
```

### `rtdb push-schema`

```text
Push a SchemaDef JSON file to `--db`. (admin)

Usage: rtdb push-schema <FILE>

Arguments:
  <FILE>  Path to a JSON file containing a `SchemaDef` (wire shape: `{"tables": {<name>: {"fields": {..}}}}`)

Options:
  -h, --help  Print help
```

### `rtdb mint-token`

```text
Mint a machine token for a database. (admin)

Usage: rtdb mint-token <DB> <NAME>

Arguments:
  <DB>    Database to mint the token for
  <NAME>  Human-readable token name (e.g. "ci-seed")

Options:
  -h, --help  Print help
```

### `rtdb revoke-token`

```text
Revoke a machine token by id. (admin)

Usage: rtdb revoke-token <ID>

Arguments:
  <ID>  Token id (`tok_…`) to revoke

Options:
  -h, --help  Print help
```

### `rtdb sessions`

```text
Manage active interactive sessions. (admin)

Usage: rtdb sessions <COMMAND>

Commands:
  list    List active interactive sessions, newest-first
  revoke  Revoke a single session by token hash, or every session for a user
  help    Print this message or the help of the given subcommand(s)

Options:
  -h, --help  Print help
```

#### `rtdb sessions list`

```text
List active interactive sessions, newest-first

Usage: rtdb sessions list [OPTIONS]

Options:
      --user <USER>    Filter by user id or email
      --limit <LIMIT>  Cap the result count (server default 200, clamped to [1, 1000])
  -h, --help           Print help
```

#### `rtdb sessions revoke`

```text
Revoke a single session by token hash, or every session for a user

Usage: rtdb sessions revoke [OPTIONS]

Options:
      --token-hash <TOKEN_HASH>  Token hash (sha256 digest) of the session to revoke. Mutually exclusive with `--user`
      --user <USER>              Revoke every session for this user id. Mutually exclusive with `--token-hash`
  -h, --help                     Print help
```

### `rtdb merge-users`

```text
Merge an anonymous user into a real one, synchronously. (admin)

Usage: rtdb merge-users --anon <ANON> --real <REAL> --confirm <CONFIRM>

Options:
      --anon <ANON>        Anonymous user id whose data is merged away
      --real <REAL>        Real user id that receives the anon user's data
      --confirm <CONFIRM>  Typed confirmation — must equal `--real`
  -h, --help               Print help
```

### `rtdb query`

```text
Run a Query JSON against `--db` and print the result. (machine token)

Usage: rtdb query <QUERY>

Arguments:
  <QUERY>  Query JSON, e.g. `{"table":"items","take":10}`. Prefix with `@` to read from a file (`@query.json`)

Options:
  -h, --help  Print help
```

### `rtdb watch`

```text
Tail a live Query against `--db`: print the initial result, then every subsequent update until Ctrl-C. (machine token)

Usage: rtdb watch <QUERY>

Arguments:
  <QUERY>  Query JSON, e.g. `{"table":"items","take":10}`. Prefix with `@` to read from a file (`@query.json`). Each result is printed as one compact JSON line (NDJSON) so the stream pipes into `jq`; `query` pretty-prints its single result instead

Options:
  -h, --help  Print help
```

### `rtdb mutate`

```text
Run a Transaction JSON against `--db` and print step results. (machine token)

Usage: rtdb mutate <TXN>

Arguments:
  <TXN>  Transaction JSON (`{"steps":[..]}`). Prefix with `@` to read from a file (`@seed.json`)

Options:
  -h, --help  Print help
```

### `rtdb mutate-batch`

```text
Run N independent transactions against `--db` in one round trip (`/api/mutate-batch`); one failing entry does not roll back the others. (machine token)

Usage: rtdb mutate-batch <TXNS>

Arguments:
  <TXNS>  JSON array of `{txn: <Transaction>, idempotencyKey?: string}` entries; any other name or type refuses the whole batch. Prefix with `@` to read from a file (`@batch.json`)

Options:
  -h, --help  Print help
```

### `rtdb import`

```text
Bulk-load a JSONL file into one table of `--db`: one JSON object per line, sent as bounded insert/upsert transactions with per-batch progress on stderr. (machine token)

Usage: rtdb import [OPTIONS] <TABLE> <FILE>

Arguments:
  <TABLE>  Target table — must exist in the pushed schema
  <FILE>   Path to a JSONL file: one JSON object per line. Blank lines are skipped but keep counting toward line numbers

Options:
      --on-conflict <ON_CONFLICT>
          What an existing row with the same `--key` value does: `update` merges the line's body into the row, `skip` leaves the row untouched. Omit to always insert (the server mints ids)
      --key <KEY>
          The single-field index backing `--on-conflict` lookups; every line must carry this field. A unique index is recommended
      --batch <BATCH>
          Lines per transaction (default 500, capped at 1000 — the server rejects transactions over 1024 steps)
      --start-line <START_LINE>
          Resume an import: skip every line before this 1-based line number (matching the numbers reported in progress and error messages). Pass the failing batch's first line to retry it in full — earlier committed batches are untouched either way
      --dry-run
          Validate every line against the pushed schema without writing
  -h, --help
          Print help
```

### `rtdb migrate`

```text
Apply (or preview with `--dry-run`) a migration directives JSON file to `--db`. (admin)

Usage: rtdb migrate [OPTIONS] <FILE>

Arguments:
  <FILE>  Path to a JSON file containing a `MigrateRequestOwned` body (wire shape: `{"directives":[...], "dryRun"?: bool}`)

Options:
      --dry-run  Preview only — nothing is applied. The request's `dryRun` field is also honored; this flag forces it on
  -h, --help     Print help
```

Directive reference and examples: [Schema migration (`rtdb migrate`)](#schema-migration-rtdb-migrate).

### `rtdb explain`

```text
Explain a Query's compiled SQL against `--db` without running it. (admin)

Usage: rtdb explain <QUERY>

Arguments:
  <QUERY>  Query JSON, e.g. `{"table":"items","take":10}`. Prefix with `@` to read from a file (`@query.json`)

Options:
  -h, --help  Print help
```

### `rtdb slow-queries`

```text
List recent slow queries across the instance. (admin)

Usage: rtdb slow-queries [OPTIONS]

Options:
      --db <DB>        Filter to one database
      --limit <LIMIT>  Cap the result count
  -h, --help           Print help
```

### `rtdb workflows`

```text
Manage durable workflow runs in `--db`. (admin)

Usage: rtdb workflows <COMMAND>

Commands:
  list    List workflow runs in `--db`, newest first
  get     Print one workflow run: the info row plus the per-step outcome trail
  start   Start a new workflow run from a WorkflowSpec JSON file
  cancel  Cancel a workflow run
  signal  Deliver a named signal to a waiting run (releases an `awaitSignal` step)
  help    Print this message or the help of the given subcommand(s)

Options:
  -h, --help  Print help
```

Spec format and semantics: [Workflow runs (`rtdb workflows`)](#workflow-runs-rtdb-workflows).

#### `rtdb workflows list`

```text
List workflow runs in `--db`, newest first

Usage: rtdb workflows list [OPTIONS]

Options:
      --status <STATUS>  Filter by run status: pending|running|waiting|success|failed|cancelled
      --limit <LIMIT>    Cap the result count (server default 100, capped at 500)
  -h, --help             Print help
```

#### `rtdb workflows get`

```text
Print one workflow run: the info row plus the per-step outcome trail

Usage: rtdb workflows get --id <ID>

Options:
      --id <ID>  Workflow run id to fetch
  -h, --help     Print help
```

#### `rtdb workflows start`

```text
Start a new workflow run from a WorkflowSpec JSON file

Usage: rtdb workflows start --file <FILE>

Options:
      --file <FILE>  Path to a JSON file containing a `WorkflowSpec` (wire shape: `{"name": .., "steps": [{"txn": ..}]}`). An optional `@` prefix matches the `query`/`mutate` file convention
  -h, --help         Print help
```

#### `rtdb workflows cancel`

```text
Cancel a workflow run

Usage: rtdb workflows cancel --id <ID>

Options:
      --id <ID>  Workflow run id to cancel
  -h, --help     Print help
```

#### `rtdb workflows signal`

```text
Deliver a named signal to a waiting run (releases an `awaitSignal` step)

Usage: rtdb workflows signal [OPTIONS] --id <ID> --name <NAME>

Options:
      --id <ID>                      Workflow run id to signal
      --name <NAME>                  Signal name (must match the parked step's `awaitSignal.name`)
      --payload-json <PAYLOAD_JSON>  Optional JSON payload for the signal, e.g. `'{"approvedBy":"u1"}'`
  -h, --help                         Print help
```

### `rtdb changes`

```text
Print one page of durable document changes as NDJSON. (machine token)

Usage: rtdb changes [OPTIONS]

Options:
      --db <DB>        Database name (falls back to the root --db or RTDB_DB)
      --since <SINCE>  Resume strictly after this seq. Omit to start at the current head; pass 0 to read from the first op (expires once the log is trimmed)
      --limit <LIMIT>  Page size (server default applies when omitted, capped at 1000)
      --follow         Tail until Ctrl-C, polling every two seconds once caught up. Errors stop the tail
  -h, --help           Print help
```

### `rtdb ops`

```text
Inspect the instance-wide document op feed. (admin)

Usage: rtdb ops <COMMAND>

Commands:
  watch  Tail the live op feed (`/admin/stream`): print every committed document op until Ctrl-C
  help   Print this message or the help of the given subcommand(s)

Options:
  -h, --help  Print help
```

#### `rtdb ops watch`

```text
Tail the live op feed (`/admin/stream`): print every committed document op until Ctrl-C

Usage: rtdb ops watch [OPTIONS]

Options:
      --db <DB>  Filter to one database. Omit to watch every database on the instance. This is the subcommand's own filter, not the global `--db`, matching `slow-queries`
      --pretty   Expand each event over multiple lines. The compact default is one JSON line per event (NDJSON), which is the form that pipes into `jq`/`while read`
  -h, --help     Print help
```
<!-- cli-reference:end -->

## Schema migration (`rtdb migrate`)

Apply (or preview with `--dry-run`) a declarative migration directives file to
`--db`. This is the destructive/type-changing counterpart to the additive
`push-schema` — rename, type-coerce, drop, backfill a default, or run a scoped
raw-SQL doc rewrite. Admin-only.

```sh
# Preview first (always recommended, especially for changeType/evalExpr):
rtdb --url $URL --admin-key $KEY --db kanban migrate --dry-run migrate.json

# Apply:
rtdb --url $URL --admin-key $KEY --db kanban migrate migrate.json
```

`migrate.json` is a `MigrateRequestOwned` body — `{"directives":[...], "dryRun"?: bool}`.
The `--dry-run` flag forces preview on; a `dryRun: true` in the file is also
honored (a checked-in preview request can never be silently applied). The command
prints the `MigrateResult` (per-directive `affectedRows`/`castFailures`/
`sampleChanges` + the derived schema) and warns on stderr when nothing was applied.

Example directives file:

```json
{
  "directives": [
    {"op": "renameField", "table": "items", "from": "title", "to": "summary"},
    {"op": "changeType", "table": "items", "field": "order",
     "to": {"type": "string"}, "cast": "toString", "default": "0"},
    {"op": "setDefault", "table": "items", "field": "status", "value": "backlog"}
  ]
}
```

The closed `cast` set is `toString`/`toNumber`/`toInt64`/`toBoolean`; the optional
`default` substitutes for un-coercible rows (without it a single bad value rolls
the whole migrate back atomically). `evalExpr` is the scoped raw-SQL escape hatch
(one table's `doc` jsonb, no joins/DDL verbs). The server refuses it with
`400 BAD_REQUEST` unless its database role is confined — the shipped Compose
connects as the superuser — so a directives file that uses it must move to the
typed `ValueExpr` form. See the design spec at
[`../docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md`](../docs/superpowers/specs/2026-07-31-schema-migration-backfill-design.md).

## JSONL import (`rtdb import`)

Bulk-load a seed file into one table of `--db` with a normal machine token —
no admin key, no per-row shell loop. One JSON object per line; blank lines are
skipped but keep counting toward line numbers.

```sh
# Preview: validate every line against the pushed schema without writing.
rtdb --url $URL --db mydb --token $TOKEN import items seed.jsonl --dry-run

# Load (ids minted by the server):
rtdb --url $URL --db mydb --token $TOKEN import items seed.jsonl

# Idempotent re-seed keyed on a unique index: update existing rows, add new.
rtdb --url $URL --db mydb --token $TOKEN import items seed.jsonl \
  --on-conflict update --key slug
```

`--dry-run` fills the fields the server fills at insert (the ttl default,
`updatedAtField`, `defaults`, `autoIncrementField`, computed fields) before it
checks a line. It does not know the owner of a scoped token, so it reports a
required `ownerField` that the server would have stamped.

Lines are sent as bounded insert (or upsert) transactions — 500 lines per
transaction by default, `--batch` to change it (capped at 1000, since the
server rejects transactions over 1024 steps). Progress goes to stderr; stdout
stays empty on success so the command composes in scripts.

Failure semantics are deliberate: the first failed batch exits non-zero naming
its line range (e.g. `batch 3/9 (lines 1001-1500) failed: SCHEMA_VIOLATION:
…`), and **batches before it stay committed** — the import is chunked, not
atomic. Re-run with `--dry-run` to find the first offending line, fix the
file, and import the remainder. `--on-conflict skip` leaves existing rows
untouched instead of updating them; both conflict modes require `--key`, a
single-field index on the table (unique recommended — a non-unique key aborts
the batch when it matches several rows).

`skip` reads each batch's keys first and sends no write for a key that one row
already holds, so that row keeps its version and updated-at time. A line that
repeats a key from earlier in its batch is left out too. One race remains: a row
created between the read and the write is not overwritten, but the write stamps
its version and updated-at field.

## Workflow runs (`rtdb workflows`)

Observe and drive durable declarative workflow runs (FM-29) in `--db`.
Admin-only; every command prints pretty JSON.

```sh
rtdb --url $URL --admin-key $KEY --db kanban workflows list --status running --limit 20
rtdb --url $URL --admin-key $KEY --db kanban workflows get --id <runId>
rtdb --url $URL --admin-key $KEY --db kanban workflows start --file spec.json
rtdb --url $URL --admin-key $KEY --db kanban workflows cancel --id <runId>
rtdb --url $URL --admin-key $KEY --db kanban workflows signal --id <runId> --name approve \
  --payload-json '{"approvedBy":"u1"}'
```

`list` filters by `--status` — validated client-side against exactly
`pending`|`running`|`waiting`|`success`|`failed`|`cancelled` — and pages with
`--limit` (server default 100, capped at 500). A `waiting` row carries
`waitingFor` (the parked step's signal name) and `waitedSince` (epoch ms).
`get` prints the full run: the
info fields plus the per-step outcome trail. `start` reads a `WorkflowSpec`
JSON file (`{"name": .., "steps": [{"txn": <Transaction>, "retry"?: ..,
"sleepBeforeMs"?: ..}]}`, `@`-prefix supported) and prints the new run id.
`cancel` prints `{ok}`; `ok: false` means the run was unknown or already
terminal — a legitimate no-op, not an error — and warns on stderr.
`signal` delivers a named signal to a waiting run (releasing its `awaitSignal`
step); `--payload-json` is optional (validated client-side before any request)
and rides the step's outcome as `signal`. Unknown runs, non-waiting runs, and
name mismatches surface as typed `NOT_FOUND`/`CONFLICT` errors.

## Develop

```sh
cd cli && cargo test --all-features
```

The repo-wide gate is `make -C .. checkall`.
