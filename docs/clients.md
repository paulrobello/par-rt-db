# Clients

par-rt-db ships six client SDKs — TypeScript, Rust, Python, Swift, Go, and
Kotlin — that each mirror the server's wire contract directly. The server is
the source of truth for the protocol, the query DSL, step-result shapes, and
behavior; the SDKs are no-codegen (a schema object is both pushed to the
server and the source of inferred types). This page is the hub: what each SDK
covers and where its detailed documentation lives.

## At a glance

| SDK | Package | Path | Detailed docs |
| --- | --- | --- | --- |
| TypeScript | `@parcom/par-rt-db` | [`ts-client/`](../ts-client) | [`ts-client/README.md`](../ts-client/README.md) |
| Rust | `par-rt-db-client` | [`rust-client/`](../rust-client) | [`rust-client/README.md`](../rust-client/README.md) |
| Python | `par-rt-db` | [`python-client/`](../python-client) | [`python-client/README.md`](../python-client/README.md) |
| Swift | `ParRtDbClient` / `ParRtDbUI` | [`swift-client/`](../swift-client) | [`swift-client/README.md`](../swift-client/README.md) |
| Go | `github.com/paulrobello/par-rt-db/go-client` | [`go-client/`](../go-client) | [`go-client/README.md`](../go-client/README.md) |
| Kotlin | `dev.parrtdb:par-rt-db-kotlin-client` | [`kotlin-client/`](../kotlin-client) | [`kotlin-client/README.md`](../kotlin-client/README.md) |

The TypeScript, Rust and Python READMEs include registry and checkout
instructions. The [release workflow](../.github/workflows/release.yml)
publishes to npm, crates.io and PyPI after verification on `main` when
`ENABLE_AUTO_PUBLISH` is enabled. SwiftPM resolves the root `Package.swift`
against the resulting GitHub release tag. Use `exact:` without the `v` prefix.
See the Go and Kotlin READMEs for their source-based setup.

## Surface comparison

This table describes version 1.0.2. When upgrading from npm 1.0.0, remove
the Bun patch for the missing development exports. Both entry points now
resolve to compiled files in the package.

| Capability | TypeScript | Rust | Python | Swift | Go | Kotlin |
| --- | --- | --- | --- | --- | --- | --- |
| Schema builder (no codegen) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Reactive WebSocket client | ✅ | ✅ (`ws` feature) | ✅ (`par-rt-db[ws]` extra) | ✅ | ✅ | ✅ (`Flow`-based, pluggable transport) |
| One-shot HTTP client | ✅ | ✅ (`http` feature) | ✅ (`par-rt-db[http]` extra) | ✅ | ✅ | ✅ (pluggable transport) |
| Admin API client | ✅ | ✅ (`admin` feature) | ✅ (via `[http]` extra) | ✅ | ✅ | ✅ |
| File storage (upload, delete, serve/signed URLs) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Query DSL builders (`.filter()` / `.search()` / `.vector_search()`) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| In-memory test harness | ✅ | ✅ (`in_memory` feature) | ✅ (`par_rt_db.in_memory`) | ✅ | ✅ | ✅ |
| Optimistic updates | ✅ | ✅ | ✅ | ✅ | ✅ (manual `optimistic.Layer` composition) | ✅ (opt in with `WsOptions.optimisticUpdates`) |
| React bindings (`@parcom/par-rt-db/react`) | ✅ | — | — | — | — | — |
| SwiftUI bindings (`ParRtDbUI`) | — | — | — | ✅ | — | — |

### Additions in 1.0.1

All six SDKs expose machine-token schema reads, row share grants, and
generation-fenced write admission. Use the HTTP client for schema and
grant operations and the admin client for quiescence.

| Operation | TypeScript, Kotlin, Swift | Rust, Python | Go |
| --- | --- | --- | --- |
| Read schema | `fetchSchema` | `fetch_schema` | `FetchSchema` |
| Issue grant | `mintShareGrant` | `mint_share_grant` | `MintShareGrant` |
| Revoke grant | `revokeShareGrant` | `revoke_share_grant` | `RevokeShareGrant` |
| Read shared row | `readShare` | `read_share` | `ReadShare` |
| Sign granted blob | `getShareSignedUrl` | `get_share_signed_url` | `GetShareSignedURL` |
| Read fence | `getQuiesce` | `get_quiesce` | `GetQuiesce` |
| Drain writes | `quiesce` | `quiesce` | `Quiesce` |
| Reopen writes | `unquiesce` | `unquiesce` | `Unquiesce` |

Keep the grant token and URL private. Public share reads and signing use
the grant alone. Pass the generation returned by the drain operation back
to the server when reopening writes. A stale generation cannot release a
newer fence.

Kotlin also exposes the HTTP change feed via `streamChanges` and the
admin WebSocket feed via the `dev.parrtdb.admin.streamAdmin` extension.
The latter requires a transport that implements `WsTransport`.

### Changes in 1.0.2

1.0.2 adds no API. It makes every SDK's in-memory engine apply two rules
the server already applied, so code that passes against an engine also
passes against the server:

- An `int64` value must be the canonical decimal spelling of its number.
  All six engines reject forms such as `+5`, `005` and `-0` on document
  writes and `eq` binds, and, per engine, on cursors, the `toInt64`
  migration cast and constraint comparisons.
- A schema push rejects unknown keys on scalar field types, such as
  `optional` on an `int64` field, on the server and in the TypeScript and
  Kotlin engines.

A 1.0.2 server also sends an error frame and a close code before it drops
a WebSocket connection: `protocolErr` and `4400` for a protocol fault, an
oversized frame or invalid UTF-8, and `authErr` and `4401` for a revoked
token. Reconnect logic that waited for an abnormal `1006` close sees the
close code instead.

Feature-level parity (which clients mirror which server capability) is
tracked per row in [`FEATURE_MATRIX.md`](../FEATURE_MATRIX.md).

## The parity contract

Seven implementations of one protocol must stay byte-identical —
[`server/src/protocol.rs`](../server/src/protocol.rs),
[`ts-client/src/protocol.ts`](../ts-client/src/protocol.ts),
[`rust-client/src/wire.rs`](../rust-client/src/wire.rs),
[`python-client/src/par_rt_db/wire.py`](../python-client/src/par_rt_db/wire.py),
[`swift-client/Sources/ParRtDbClient/Wire.swift`](../swift-client/Sources/ParRtDbClient/Wire.swift),
[`go-client/wire/`](../go-client/wire), and
[`kotlin-client/src/main/kotlin/dev/parrtdb/wire/`](../kotlin-client/src/main/kotlin/dev/parrtdb/wire)
(serde tags and field names — the casing is deliberately non-uniform and
load-bearing). Two mechanisms keep them honest:

- **Any server behavior change must be mirrored in all six clients** — wire
  types, DSL builders, and their tests. See the wire-mirror rule in
  [`CONTRIBUTING.md`](../CONTRIBUTING.md).
- **The [`wire-corpus/`](../wire-corpus/README.md) semantics corpus** — every
  case is executed by all seven runners (the live server plus the six
  in-memory engines), and every behavior-changing change ships with a case.

The in-memory harnesses double as offline test engines: code that passes
against them behaves the same against the real server, which is what the
corpus asserts.

## Built on the clients

- [`dashboard/`](../dashboard) — the operator console SPA, consumes
  `@parcom/par-rt-db`.
- [`cli/`](../cli) — the `rtdb` operator/CI binary, wraps
  `par-rt-db-client` (its README reference is generated and drift-gated).
