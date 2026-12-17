# par-rt-db documentation

Index of documentation across the par-rt-db repository. Start here to find the
right doc for a task — operator setup, client integration, design history, or
contribution.

## Project guides

- [`DOCUMENTATION_STYLE_GUIDE.md`](DOCUMENTATION_STYLE_GUIDE.md) — formatting, tone, and structure conventions for every doc in this repo and across the ten workspace packages.
- [`ARCHITECTURE.md`](ARCHITECTURE.md) — server internals: the single-writer committer, per-database background tasks, data pipeline, transports, auth, storage, quotas, and the admin surface — with the reasoning behind each invariant.
- [`OAUTH_SETUP.md`](OAUTH_SETUP.md) — register OAuth apps and wire them into par-rt-db (GitHub, Google, GitLab, Microsoft, Apple, generic OIDC). Each provider is independently optional.
- [`RELEASING.md`](RELEASING.md) — the release procedure: lockstep, push-to-main publishes. One-time registry setup, lockstep version bump, CHANGELOG heading, then push — a green push to `main` runs [`release.yml`](../.github/workflows/release.yml), which publishes the version the tree declares and creates the matching `vX.Y.Z` tag and GitHub release (armed by the `ENABLE_AUTO_PUBLISH` repository variable).
- [`clients.md`](clients.md) — the six client SDKs (TypeScript/Rust/Python/Swift/Go/Kotlin) at a glance: surface comparison, the seven-implementation wire parity contract, and links to each package's detailed README.
- [`atomic-counter.md`](atomic-counter.md) — the `adjustCounter` transaction step: atomic bounded counter updates inside the same transaction as related document writes.
- [`transaction-deadlines.md`](transaction-deadlines.md) — the `expectBefore` transaction step: reject a transaction whose authoritative commit-time clock has reached an absolute epoch-millisecond deadline.
- [`transaction-field-guards.md`](transaction-field-guards.md) — the read-only `expectFields` transaction step: require selected values on one live row to match exactly without writing it.
- [`FLAP_CAPTURE.md`](FLAP_CAPTURE.md) — the procedure for capturing and reading one episode of the recurring database-stall flap on the prod host, and the log fingerprints the degradation watchdogs leave behind.
- [`coverage-floors.md`](coverage-floors.md) — the coverage floors on the client-mirror in-memory engine directories, how they were measured, and where each is enforced.
- [`fable/`](fable/) and [`opus/`](opus/) — audit-era implementation plans (`ARC-*`, `ENH-*`). They are historical once their cards close: the code, `FEATURE_MATRIX.md` and `ARCHITECTURE.md` are the current record.

## Generated API references

The four SDK reference sites are generated from source and checked by
`make docs-api`. The local outputs are `target/doc/par_rt_db_client`,
`ts-client/docs-api`, `python-client/docs-api`, and `swift-client/docs-api`.
A green push to `main` publishes the same sites together on GitHub Pages (tag
pushes still work for backfill).

- [TypeScript API reference](https://paulrobello.github.io/par-rt-db/ts/)
- [Rust API reference](https://paulrobello.github.io/par-rt-db/rust/par_rt_db_client/)
- [Python API reference](https://paulrobello.github.io/par-rt-db/python/par_rt_db.html)
- [Swift API reference](https://paulrobello.github.io/par-rt-db/swift/)

## Top-level docs (repo root)

- [`../README.md`](../README.md) — project overview, quickstart, configuration, and wire protocol.
- [`../CLAUDE.md`](../CLAUDE.md) — authoritative agent guidance: what the project is, the workspace layout, the invariants the codebase depends on, and how to verify work.
- [`../CONTRIBUTING.md`](../CONTRIBUTING.md) — development environment, test/lint/format commands, commit and PR conventions, and the pre-commit hook setup.
- [`../FEATURE_MATRIX.md`](../FEATURE_MATRIX.md) — Convex-parity contract; the source of truth for which features are implemented and mirrored across the six clients.
- [`../CHANGELOG.md`](../CHANGELOG.md) — released changes, following [Keep a Changelog](https://keepachangelog.com/). The historical enhancement candidate list (`ENHANCEMENTS.md`, ENH-001–022) was retired once all enhancements shipped; the backlog now lives on the project kanban board (tagged `enhancement`), and the `ENH-*` ids are preserved there and in `docs/superpowers/plans/*-enh-NNN-*.md` filenames.
- [`../DESIGN.md`](../DESIGN.md) — dashboard visual design system (mode, palette, typography, components, motion).
- [`../PRODUCT.md`](../PRODUCT.md) — product framing for the operator console.
- [`../deploy/README.md`](../deploy/README.md) — production deployment runbook (standalone Docker host: build on the x86_64 host, Cloudflare tunnel, secrets, backups, monitoring, rollback).

## Design specs and plans

The [`superpowers/`](superpowers/) directory holds the design history of the project — written with the `superpowers` skill's brainstorm → spec → plan → implement cycle. Specs are the durable design record; plans are the execution breakdown that landed the spec.

- [`superpowers/SPEC_STATUS.md`](superpowers/SPEC_STATUS.md) — at-a-glance status of every spec (implemented, in-progress, or shelved).
- [`superpowers/specs/`](superpowers/specs/) — design specs. `2026-07-21-par-rt-db-design.md` is the original design, kept as a historical record (the root README, `FEATURE_MATRIX.md`, and `wire-corpus/` define current protocol and semantics); later specs cover clients (rust, python, dashboard), per-row authorization, fine-grained subscription invalidation, file storage, scheduling, schema migration, presence, quotas, schema history, image transforms, signed URLs, durable workflows, full-text search, cascade delete, field defaults, and more.
- [`superpowers/plans/`](superpowers/plans/) — implementation plans: per-spec execution breakdowns including the seven-phase realtime-dashboard series (`2026-07-24-realtime-dashboard-phase{1-auth,2-metadata,3a-metrics,3b-opfeed,4-config,5-admin-docs,6-static}.md`).

When the code and a spec disagree, the code wins; fix the spec.

## Per-package READMEs

The workspace holds ten packages (`core`, `server`, `ts-client`, `rust-client`,
`python-client`, `swift-client`, `go-client`, `kotlin-client`, `dashboard`,
`cli`); nine have their own README
covering install, usage, and development (`core` is an internal wire-types crate
with no consumer-facing surface of its own):

- [`../server/README.md`](../server/README.md) — Rust axum/tokio server (the committer, transports, auth, storage, admin API).
- [`../ts-client/README.md`](../ts-client/README.md) — `@parcom/par-rt-db` (browser/Node): schema builder, reactive WebSocket client, React bindings, HTTP/admin clients, in-memory test harness.
- [`../rust-client/README.md`](../rust-client/README.md) — `par-rt-db-client` (Rust): `http` + reactive `ws` + `admin` features, `.filter()`/`.search()`/`.vector_search()`/`.hybrid_search()` builders.
- [`../python-client/README.md`](../python-client/README.md) — `par-rt-db` (Python): wire contract + schema/mutation/query DSL + sync HTTP/admin/storage + async HTTP twin + reactive WS + in-memory harness.
- [`../swift-client/README.md`](../swift-client/README.md) — `ParRtDbClient` / `ParRtDbUI` (Swift): wire contract + schema/mutation/query DSL + HTTP/admin/storage clients + reactive WS + in-memory harness + SwiftUI `LiveQuery` bindings.
- [`../go-client/README.md`](../go-client/README.md) — `github.com/paulrobello/par-rt-db/go-client` (Go): wire contract + schema/mutation/query DSL + HTTP/admin clients + reactive WS transport (`wsclient`, the only package with an external dependency) + in-memory harness.
- [`../kotlin-client/README.md`](../kotlin-client/README.md) — `dev.parrtdb:par-rt-db-kotlin-client` (Kotlin, JVM 17+ / Android minSdk 26): wire contract + schema/mutation/query DSL + HTTP/admin clients + reactive WS (`Flow`) + pluggable transport (`JdkTransport`/`OkHttpTransport`) + in-memory harness.
- [`../dashboard/README.md`](../dashboard/README.md) — Vite + React operator console SPA (databases, schema, live data browser, metrics, op feed, hot config, admin allowlist).
- [`../cli/README.md`](../cli/README.md) — `rtdb` CLI for CI/operator workflows (list/create dbs, push schema, query/mutate, mint/revoke tokens).
