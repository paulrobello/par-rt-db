# Contributing to par-rt-db

Thanks for contributing. This guide covers development setup, the build gate,
commit and PR conventions, and the load-bearing invariants you must preserve.
For the agent-facing companion (with the full invariant list and module-level
notes), see [`CLAUDE.md`](CLAUDE.md).

## Table of contents

- [Repository layout](#repository-layout)
- [Development setup](#development-setup)
- [The build gate](#the-build-gate)
- [Running tests](#running-tests)
- [Benchmarks](#benchmarks)
- [Dependency audit](#dependency-audit)
- [Style and formatting](#style-and-formatting)
- [Commit messages](#commit-messages)
- [Versioning](#versioning)
- [Pre-commit hooks](#pre-commit-hooks)
- [Troubleshooting](#troubleshooting)
- [Invariants you must preserve](#invariants-you-must-preserve)
- [Pull request checklist](#pull-request-checklist)

## Repository layout

par-rt-db is a monorepo with **ten packages** built from one root `Makefile`:

| Package | Path | Stack |
| --- | --- | --- |
| Core | `core/` | Rust (`par-rt-db-core`) — the wire vocabulary the server and Rust client share |
| Server | `server/` | Rust (axum/tokio + Postgres 17) |
| TypeScript client | `ts-client/` | TS (`@parcom/par-rt-db`, bun) |
| Rust client | `rust-client/` | Rust (`par-rt-db-client`) |
| Python client | `python-client/` | Python (`par-rt-db`, uv) |
| Swift client | `swift-client/` | Swift (`ParRtDbClient`/`ParRtDbUI`, swift) |
| Go client | `go-client/` | Go (`github.com/paulrobello/par-rt-db/go-client`) |
| Kotlin client | `kotlin-client/` | Kotlin (`dev.parrtdb:par-rt-db-kotlin-client`, gradle) |
| Dashboard | `dashboard/` | Vite + React 19 + TS (bun) |
| `rtdb` CLI | `cli/` | Rust (`rtdb` binary, cargo; wraps `par-rt-db-client`) |

The server is the source of truth for the wire protocol and the DSL; the six
client SDKs (`ts-client`, `rust-client`, `python-client`, `swift-client`, `go-client`,
`kotlin-client`) mirror it — seven implementations of one wire contract.
[`FEATURE_MATRIX.md`](FEATURE_MATRIX.md) tracks parity
against Convex with per-row notes on which clients mirror each feature.

## Development setup

You need `docker` (for the dev Postgres), `cargo` (Rust stable), `bun`,
`uv` (Python), `go` (1.27, per `go-client/go.mod`), and a JDK 17+ with Gradle
for `kotlin-client`. On macOS, the Swift toolchain (Xcode or Swift 6) is also
needed for `swift-client` (its Makefile legs are Darwin-only). Then:

```bash
# 1. Start the dev Postgres on 127.0.0.1:55434. Required for any test run.
make dev-db-up

# 2. Install per-package dependencies (first time only).
make go-client-install
make ts-client-install
make dashboard-install
make python-client-install
make kotlin-client-install
# Cargo workspaces (server/, rust-client/, cli/) have no install step — cargo fetches on first build.

# 3. Configure the minimum environment the server needs to run.
export RTDB_DATABASE_URL='postgres://rtdb:rtdb@127.0.0.1:55434/rtdb'
export RTDB_ADMIN_KEY="$(openssl rand -hex 32)"
export RTDB_PUBLIC_URL='http://localhost:8300'

# 4. Build everything once to populate ts-client/dist (the dashboard links it).
make build
# Optional: build the `rtdb` CLI binary (also built by `make build` / `make checkall`).
make rtdb-cli

# 5. Run the full gate.
make checkall
```

If `make typecheck` fails on a fresh checkout because the dashboard can't
resolve `@parcom/par-rt-db`, run `make ts-client-build` (or `make build`)
first — the dashboard resolves the SDK from `ts-client/dist`, which is
gitignored and rebuilt on demand.

## The build gate

`make checkall` is the **definition of done**. It must pass before every
commit, and it spans all ten packages (`core`, `server`, `ts-client`,
`rust-client`, `python-client`, `swift-client`, `go-client`, `kotlin-client`,
`dashboard`, `cli`).

Its stages, what each one catches, and every other make target are
documented once in the root README under
[Verification gates](README.md#verification-gates). That table is the canonical
description — read it there rather than trusting a summary here.

Several stages exist because the rest of the gate cannot see what they check —
for example `env-drift-check` catches a `RTDB_*` var the compose file never
forwards, and `dockerfile-stub-check` catches a `[[test]]` with no Dockerfile
stub, which would otherwise break only `make deploy`.

Never `--no-verify` past the gate. If you do, fix the gate immediately and push
the fix before anything else.

## Running tests

Tests share one Postgres instance and isolate by creating uniquely-named
databases per test case (`t<uuid>`). Never assume exclusive access, and never
drop a database or schema you didn't create.

```bash
make test                                       # whole suite; properties use 64 cases by default

# Property parity (server + in-memory engine):
cargo test --manifest-path server/Cargo.toml --all-features --test main proptest_parity
PROPTEST_CASES=1000 cargo test --manifest-path server/Cargo.toml --all-features --test main proptest_parity
# Transaction/migration parity failures write runnable, server-captured
# envelopes to the repository-root target/proptest-counterexamples/; query,
# overflow, and destructive-schema failures persist as proptest seeds only.
# Replay one exported envelope before promotion:
RTDB_COUNTEREXAMPLE=target/proptest-counterexamples/<name>.json \
  cargo test --manifest-path server/Cargo.toml --all-features --test main \
  semantics_corpus_counterexample -- --ignored

# Per-package:
cd core && cargo test                           # core (par-rt-db-core) tests
cd server && cargo test                         # server tests
cd ts-client && bunx vitest run                 # ts-client tests
cd rust-client && cargo test --all-features     # rust-client tests
cd dashboard && bun run test                    # dashboard tests (vitest, 37 files)
cd python-client && uv run pytest -q            # python-client tests
cd go-client && go test ./...                   # go-client tests
cd cli && cargo test                            # cli tests (rtdb binary)
make swift-client-test                          # swift-client tests (Darwin only)

# Single test:
cargo test --test main txn_test::upsert_multiple_matches  # one test
cargo test --test main txn_test::                         # one test FILE
cargo test upsert                                         # by name, lib + integration
# The server's integration tests are ONE binary (`server/tests/main.rs`), so
# every `tests/<name>.rs` is a module of it and filters are `<name>::<test>`.
# A NEW test file needs a `mod <name>;` line in `tests/main.rs`.
# For multi-instance server tests, use `server/tests/common/cluster.rs` and
# `Cluster::two` instead of constructing replicas inline. The `test-support`
# feature provides gated `drop_replies` and `delay_listener` chaos hooks.

cd ts-client && bunx vitest run tests/<file>.test.ts
cd python-client && uv run pytest -q tests/<file>.py
```

Live-server tests are opt-in and `#[ignore]` by default:
`ts-client/tests/integration/**` and `rust-client/tests/http_integration.rs`
need `RTDB_TEST_SERVER_URL` + `RTDB_TEST_ADMIN_KEY` and run with `--ignored`.
The rust-client one needs no dev Postgres.

## Coverage

`make coverage` measures line coverage for every package, report-only — no
thresholds, and it is never part of `make checkall`. Each leg prints a summary
and leaves a machine-readable report: `target/coverage/rust.lcov`,
`target/coverage/python.lcov`, `target/coverage/go.out`, and `lcov.info` under
`ts-client/coverage/` and `dashboard/coverage/`. CI runs only the fast legs
(`make coverage-fast`: ts-client, dashboard, python, go) on the weekly schedule
and uploads the reports as the `coverage-reports` artifact — CI carries no
long-running suites, so the instrumented Rust leg is local-only.

The Rust leg runs the whole workspace suite under instrumentation, so it needs
the dev Postgres (`make dev-db-up`, a prerequisite of the target) and excludes
one test: merge_test's stale-registry guard, whose 3-second differential
timing budget cannot hold under instrumentation. Run a single leg with
`make coverage-rust`, `coverage-ts`, `coverage-dashboard`, `coverage-python`,
or `coverage-go`.

The client-mirror in-memory engine directories also carry enforced coverage
floors, which are separate from this report-only measurement. See
[`docs/coverage-floors.md`](docs/coverage-floors.md) for the floors and where each
is enforced.

## Benchmarks

ENH-033 adds a two-layer benchmark harness, deliberately excluded from
`checkall` (too slow for the PR gate) but required to keep compiling under
`--all-targets`:

- `make bench-micro` — criterion micro-benchmarks over the pure hot paths:
  `server/benches/{compile_query,value_expr,validate_doc,migrate_validate}.rs`
  (no Postgres) and `rust-client/benches/in_memory.rs` (the in-memory engine).
  Produces HTML reports at `target/criterion/*/report/index.html`.
- `make bench` — black-box load scenarios against real, running servers. It
  starts the dev Postgres, builds and launches one or two `rtdb-server`
  release processes, drives them with `scripts/bench/load.ts` over HTTP + WS
  (commit throughput/latency, subscription fan-out latency, multi-instance
  forward round-trip latency, bulk-mutation turn hold time), and
  unconditionally stops the server(s) it started, even on failure. Writes
  `bench/results/<git-sha>.json`.
- `make bench-baseline` — runs `make bench` and overwrites the committed
  `bench/baseline.json` with the fresh result. **Human-run only** — never
  invoked by CI or `checkall`, since it intentionally moves the regression
  baseline.

**No CI job runs benchmarks.** GitHub-hosted runners are noisy, shared
hardware — commit throughput and latency numbers measured there aren't
comparable run to run, so they'd produce false regressions and hide real
ones. Benchmarks are run manually, only from two known, reproducible
machines: the operator's local dev Mac, and the deploy host
(`root@docker-host.example.com`) — running there against the deployed instance's
`127.0.0.1:8300` avoids the Cloudflare tunnel's network latency and measures
the server alone.

To run against the live deployed server from the deploy host instead of a local dev
server: sync the current `scripts/bench/` and `ts-client/dist/` to
`/docker/par-rt-db` (`make deploy` already keeps that tree current; a
between-deploys sync can use `rsync -avz scripts/bench/
docker-host.example.com:/docker/par-rt-db/scripts/bench/` plus the same for
`ts-client/dist/`), then run `bun run scripts/bench/load.ts` there with
`RTDB_ADMIN_KEY` read from the deployed `.env` and `--url
http://127.0.0.1:8300`. This talks to the same Postgres the live traffic
uses, so always pass `--db` something other than the app's real database
name — `ensureBenchDb` creates and reuses an isolated database and never
touches existing ones, but only if you don't point it at one by name.

**Reset the bench database before every run you want comparable to another,
not just once before a series.** `ensureBenchDb` is deliberately additive —
it reuses an existing `--db` rather than recreating it — so scenario (a)'s
and (d)'s writes accumulate across repeated runs against the same database.
A 2026-08-25 baseline capture (3 runs, database reset only once up front)
measured this directly: scenario (d)'s turn-hold-time drifted 3.4s → 3.2s →
5.5s and the subscription rerun count climbed 995 → 1255 → 1515 across the
three runs, purely from table growth, not from anything changing in the
server. Before each individual run, delete and let the script recreate the
database:

```bash
curl -s -X POST http://127.0.0.1:8300/admin/delete-db \
  -H "Authorization: Bearer $RTDB_ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"name":"bench","confirm":"bench"}'
```

Skipping this reset is fine for a single one-off run, but never treat
multiple runs sharing one un-reset database as independent trials — average
or take the median across them only after confirming each started from the
same state, or the trend you're measuring is table growth, not code.

After either kind of run, compare the result against `bench/baseline.json`
with `bun run scripts/bench/compare.ts bench/baseline.json
bench/results/<sha>.json` — exits 1 on any metric regressing more than 15%
(latency up, throughput down). If `bench/baseline.json` is stale or still the
placeholder shipped with ENH-033, run `make bench-baseline` (from the dev
Mac, against a local server) to capture a real one.

## Dependency audit

`make audit-deps` scans every ecosystem's dependencies against the advisory
databases: `cargo audit` (Rust), `bun audit` (`ts-client` and `dashboard`),
`pip-audit` (python-client), `govulncheck` (go-client), and a SwiftPM
dependency listing (SwiftPM has no advisory database, so Swift is a listing
only — a documented gap). It exits non-zero on any known vulnerability and
needs the network, so it is deliberately **not** part of `make checkall`;
CI runs it weekly (the `deps-audit-weekly` job) and you can run it by hand any
time. Scanner versions are pinned in the `audit-deps` target — bump them
deliberately. `cargo audit --deny warnings` also fails on yanked and
unmaintained crates; a crate with no fixed release gets a documented `ignore`
entry in `.cargo/audit.toml` (advisory ID plus the reason), never a silently
dropped flag. Run it before tagging a release (see `docs/RELEASING.md`).

## Style and formatting

Formatting is enforced by the gate (`make fmt-check`); run `make fmt` to fix
everything at once. Per-package formatters: `cargo fmt` (server + rust-client),
`bun run fmt` (ts-client + dashboard), `uv run ruff format .` (python-client).

Other rules:

- No `unwrap()`/`expect()` outside `#[cfg(test)]` (Rust).
- Zero clippy warnings under `-D warnings`.
- Match the surrounding code's density. Comments should state constraints the
  code can't show, not narrate what the next line does.

## Commit messages

This project uses **Conventional Commits** — every commit in `git log` follows
this shape, and PRs should match. The format:

```text
<type>(<scope>): <short imperative summary>

<optional body, wrapped at ~72 chars, explaining why>
```

Common `<type>` values in this repo: `feat`, `fix`, `docs`, `style`, `refactor`,
`test`, `chore`, `build`, `ci`, `perf`, `security`. `<scope>` is the package or
area (`server`, `ts-client`, `rust-client`, `python-client`, `dashboard`,
`audit`, `env`, `deploy`, `spec`, `plan`, etc.).

Examples from the log:

```text
feat(server): scheduled transactions — per-db scheduled_txns table + scheduler timer
fix(security): SEC-004 re-run is_admin per WS op, SEC-001 in-memory admin token
docs(audit): comprehensive project audit — 55 findings across 4 domains
build: wire python-client into root make checkall
```

Keep the subject line to one imperative sentence. Reference the FEATURE_MATRIX
row or audit finding ID when the change implements one (`(#18)`, `(SEC-004)`,
etc.).

### CHANGELOG coverage trailer

`make changelog-check` (part of `make checkall`, local-only because it reads git
history) fails when a user-visible commit since the last release is not recorded
in `CHANGELOG.md`. User-visible means a `feat`, `fix`, `perf`, `security` or
`deps` subject, a `chore(deps)` subject, or any `!:` breaking marker. Each such
commit needs one of:

- a `Changelog: <section>` trailer (for example `Changelog: Added`) in a commit
  whose diff edits `CHANGELOG.md`, the usual form because an entry cannot cite
  the SHA of the commit that writes it;
- its 7-character SHA cited in backticks in the `[Unreleased]` section;
- a `Changelog: skip` trailer for an internal-only change.

The baseline is `scripts/changelog-baseline.sha` until a release tag contains
it, after which the newest `v*` tag is the base.

## Versioning

All packages — `server`, `cli`, `dashboard`, and the six client SDKs
(`ts-client`, `rust-client`, `python-client`, `swift-client`, `go-client`,
`kotlin-client`) —
version in
**lockstep**: one version for the whole protocol surface, bumped together in
the same release commit. `swift-client` carries no manifest version — SPM has
no version field, so the repo's release tag is its version — but it is part of
the lockstep unit all the same. The seven implementations of the wire contract
(`server/src/protocol.rs` plus the six client mirrors) are one unit;
independent client versions would claim compatibility the seven-way mirror does
not have. The release procedure,
including the lockstep bump and the push-to-main release
publication pipeline, is [`docs/RELEASING.md`](docs/RELEASING.md).

## Pre-commit hooks

This repo uses [`pre-commit`](https://pre-commit.com) with secret scanning as a
hard gate. Install the hooks once after cloning:

```bash
pip install pre-commit      # or: brew install pre-commit
pre-commit install
make pre-commit-update      # periodically refresh hook versions
```

The configured hooks include:

- **`gitleaks`** — scans every staged change for credentials, API keys, tokens, and private keys. A hit blocks the commit.
- **`detect-private-key`** — belt-and-suspenders for private key blocks.
- Format and lint checks per language.

You can run the full hook set on demand: `make pre-commit`. Never commit a
real secret — if one slips in, force-push to remove it from history, rotate
the secret, and audit logs for misuse.

## Troubleshooting

Common contributor symptoms:

- **`make test` fails to connect to Postgres on `127.0.0.1:55434`, or two
  worktrees collide on the port.** The dev Postgres is shared across worktrees,
  so only one `make dev-db-up` can hold port `55434` at a time. If you work in a
  git worktree, reuse the already-running dev Postgres from the main checkout
  rather than starting a second one. `docker ps` shows whether it is up; the
  integration tests hit it directly, never an exclusive instance.
- **`make typecheck` fails on a fresh checkout because the dashboard can't
  resolve `@parcom/par-rt-db`.** The dashboard links the SDK from
  `ts-client/dist`, which is gitignored and rebuilt on demand. Run
  `make ts-client-build` (or `make build`) first to populate `dist`.
- **`uv run pyright` reports missing stubs/dependencies in `python-client/`.**
  The type checker needs the optional extras installed. Run
  `uv sync --all-extras` in `python-client/` so the `[http]`/`[aio]`/`[ws]`
  extras and their deps (`httpx`, `websockets`) are visible to pyright, not just
  the default dev group.
- **`git commit` is killed mid-hook (staged but not committed).** The
  pre-commit clippy pass can take longer than a short shell timeout. Re-run the
  commit with a longer timeout (e.g. 600000 ms) rather than re-running it
  unchanged; the staged changes are intact and recoverable. Do not
  `--no-verify` past it — run `make checkall` and fix the underlying warning.
- **Dev Postgres accumulates a tail of leaked test schemas.** Tests create a
  uniquely-named database per test for fast isolation, and `TestDb` drops it on
  `Drop` — cleanup is automatic, not manual. A bounded tail still leaks per
  test binary (a process that aborts before its cleanup worker drains, or a
  name that escaped its `TestDb` wrapper), and nothing removes it at startup. A
  large pile stalls `merge_test`. Run `make dev-db-clean` when that happens, but
  only while no tests are active in any session: it deletes live test databases
  too. It sweeps both patterns: per-test schemas (`db_t<uuid-v7>`) and
  the semantics-corpus runner's per-case schemas (`sc_<case>_<hex>`), plus the
  matching `rtdb_auth` registry rows and stranded webhook deliveries. It is
  scoped to those patterns and never touches `rtdb`, `rtdb_auth`, or real
  databases.

## Invariants you must preserve

These are the load-bearing rules. Violating them silently is worse than a
failing test.

- **Single-writer committer** — every write for a database flows through one
  serialized committer task; subscriptions re-run under the same
  serialization. Never call `execute_txn` outside the committer, and never add
  a second writer. Reads run under READ COMMITTED with no row locking.
- **SQL construction** — validate and double-quote every identifier; bind
  every value via `$n`. Never interpolate an unvalidated value. Physical names
  are lowercased and length-capped to fit Postgres's 63-byte limit — don't
  raise the caps.
- **Seven implementations, one wire contract** — `server/src/protocol.rs`,
  `ts-client/src/protocol.ts`, `rust-client/src/wire.rs`,
  `python-client/src/par_rt_db/wire.py`,
  `swift-client/Sources/ParRtDbClient/Wire.swift`, `go-client/wire/`, and
  `kotlin-client/src/main/kotlin/dev/parrtdb/wire/` are
  seven implementations of
  the same protocol. The casing is deliberately non-uniform and load-bearing.
  Any server change must be mirrored in **all seven** — wire types, DSL
  builders, and their tests. If a client doesn't yet cover a changed surface,
  file the gap explicitly in `FEATURE_MATRIX.md` rather than letting it drift.
- **Errors** — every failure is the `RtDbError` envelope `{code, message}`
  (codes/statuses in `error.rs`). Client-facing 500s carry a **generic**
  message — never stringify a sqlx/serde error into the body (log it via
  `tracing`). Use `fetch_optional` for any lookup that can legitimately miss.
- **Live authz** — `authorize` re-runs on every WS Subscribe/Mutate and
  `is_admin` re-runs on every admin op. Don't add a cached auth check that
  bypasses this.
- **Op-feed tap** — durable document mutations publish through the committer's
  single enforcement point: every `handle_*` arm under `server/src/committer/arms/`
  that commits a document txn calls `publish_taps` — currently eight
  (`handle_mutate`, `handle_scheduled`, `handle_migrate`, `handle_reaper`,
  `handle_push_schema`, `handle_restore_schema`, `handle_merge_users`,
  `handle_workflow_advance`; see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
  for the canonical table and each arm's `source` tag). Any new code path that
  commits a document txn must publish through `publish_taps` the same way, or
  the op-feed (and `/admin/stream`, the audit log, and the webhook outbox) will
  silently miss those writes.
- **A new `[[test]]` needs a Dockerfile stub** — the Dockerfile's dependency-caching
  layer `touch`es a placeholder for every `[[test]]` declared by a non-server
  workspace member. Add a test target to `rust-client/Cargo.toml` (or another
  member) without adding its stub and `make deploy` fails at cargo's manifest
  parse, while `make checkall` stays green — which is why `checkall` runs
  `dockerfile-stub-check`. Run `make dockerfile-stub-check`
  after touching any member's test targets; its output names the exact stub
  line to add.
- **Storage bypasses the committer** — `storage::put` writes directly to the
  `storage` side table because blobs don't touch document tables or
  subscriptions. `GET /storage/{id}` is the only unauthenticated route; keep
  it that way.
- **`GET /admin/config` is redacted** — `admin_key`, OAuth secrets, and
  `database_url` are exposed as configured-bools, never values. Keep new
  secrets out of this response.
- **Static SPA hosting is the last fallback** — the `ServeDir` is the router's
  last `fallback_service`, so it can never shadow `/healthz`, `/api/*`,
  `/admin/*`, `/sync`, or `/auth/*`.

### Keep docs in sync

When a feature lands or changes, update in the same PR:

- [`FEATURE_MATRIX.md`](FEATURE_MATRIX.md) — flip rows ❌→✅, note client-mirror status, bump counts.
- The relevant README(s) (`README.md`, `server/README.md`, `ts-client/README.md`, `rust-client/README.md`, `python-client/README.md`, `dashboard/README.md`, `cli/README.md`, `deploy/README.md`).
- [`CHANGELOG.md`](CHANGELOG.md) — add an entry under `[Unreleased]`.
- [`docs/DOCUMENTATION_STYLE_GUIDE.md`](docs/DOCUMENTATION_STYLE_GUIDE.md) — the canonical style guide for all par-rt-db documentation (formatting, headings, tone, code-block conventions). Follow it for any documentation change.
- Any skill that documents par-rt-db's surface.
- Backticked source paths in living docs. Moving, renaming or splitting a module means running `make doc-path-check`: it lists every doc that cites a path or `path:LINE` that no longer exists. Mark a deliberate nonexistent example with `<!-- doc-path: example -->` on the same line, or list it with a reason in `scripts/doc-path-allow.txt`.

A stale doc that contradicts the code is a bug.

## Pull request checklist

Before requesting review:

- [ ] `make checkall` passes locally on a clean checkout, including `make docs-api`.
- [ ] `make docs-api` produces warning-free Rust, TypeScript, Python, and Swift references.
- [ ] Tests are added or updated for any new behavior (every package the change touches).
- [ ] If the change alters the wire protocol or DSL, all six client SDKs (`ts-client`, `rust-client`, `python-client`, `swift-client`, `go-client`, `kotlin-client`) are updated and tested in the same PR, and `FEATURE_MATRIX.md` reflects the new state.
- [ ] No `unwrap()`/`expect()` outside `#[cfg(test)]`; no new clippy warnings.
- [ ] No real secrets in the diff. `pre-commit` (gitleaks) is installed and passes.
- [ ] Commit messages follow Conventional Commits.
- [ ] Relevant docs (`README`, `FEATURE_MATRIX`, `CHANGELOG`, package READMEs) are updated.
- [ ] Every user-visible commit is covered by a `CHANGELOG.md` entry (`Changelog: <section>` trailer, SHA citation, or `Changelog: skip`) — `make changelog-check` guards this; a moved or split module leaves no stale source path in the docs — `make doc-path-check` guards this.
- [ ] If the change adds or renames an env var, `.env.example`, `docker-compose.yml`'s `environment:` block (the allowlist that actually feeds the container), and the root README Configuration table are updated — `make env-drift-check` (part of `make checkall`) guards this.
- [ ] If the change adds a route, the root README Endpoints table and `server/README.md` are updated.
- [ ] If the change adds or modifies a query terminal, `FilterExpr` variant, or mutation-step result shape, a case covering it is added to `wire-corpus/golden-vector.json` (the cross-client parity fixture consumed by all seven golden-vector runners). The corpus is the source of truth for cross-client agreement; an uncovered terminal is a regression risk for the other six engines.
- [ ] If the change alters any server behavior a client engine mirrors — step results, error codes, defaults, visibility (soft delete/TTL), cursor semantics — a case pinning the new behavior is added (or updated) in `wire-corpus/semantics/` per the authoring rule in [`wire-corpus/README.md`](wire-corpus/README.md).
- [ ] If a property test (`server/tests/proptest_parity.rs`) found a server-vs-engine divergence, the fix also ships the minimized counterexample as a `wire-corpus/semantics/` case (so all six client engines inherit it, not just the rust one — unmirrored engines get a loud `skip` until they do) and commits the proptest seed under `server/proptest-regressions/`.

When the PR lands, **rebase onto the latest target branch before merging** so
the merge is a clean fast-forward. Squash-merge one commit per logical change;
keep the Conventional Commit subject.
