# Project Audit Report

> **Project**: par-rt-db
> **Date**: 2026-12-06
> **Stack**: Rust (axum/tokio + Postgres 17 server, core, rust-client, cli), TypeScript (ts-client, dashboard), Python, Go, Swift, Kotlin clients
> **Audited by**: Claude Code Audit System (Opus 5 deep audit, `/opus-audit`) at HEAD `7bbc8ac`
> **Board tag**: `audit-2026-12-06`

---

## Executive Summary

par-rt-db is in good health. The core invariants hold at HEAD: one committer per database, the op-feed tap, the ownership lease, and the six-client mirror enforced by seven corpus runners. No Critical issues were found.

The most serious finding is SEC-301. Open WebSocket subscriptions are never re-authorized on the push path, so an admin who is de-admined or whose session is revoked or expired keeps receiving live data with per-row rules bypassed. The same applies to a revoked machine token and to a user removed from a database's allowlist. SEC-302 adds a second authorization gap, behind a flag: minting a share grant skips per-row rules.

The four High issues need about 3–4 focused days. The multi-instance listener work (ARC-301, QA-102) is latent because production runs single-instance.

Strengths: the 2026-11-13 remediation largely held, and cross-client parity is enforced mechanically (292 corpus cases, zero runner skips, ten spec-table drift legs).

### Issue Count by Severity

| Severity | Architecture | Security | Code Quality | Documentation | Total |
|----------|:-----------:|:--------:|:------------:|:-------------:|:-----:|
| 🔴 Critical | 0 | 0 | 0 | 0 | **0** |
| 🟠 High     | 0 | 2 | 0 | 2 | **4** |
| 🟡 Medium   | 4 | 2 | 6 | 7 | **19** |
| 🔵 Low      | 7 | 3 | 5 | 4 | **19** |
| **Total**   | **11** | **7** | **11** | **13** | **42** |

**Dedup notes:**
- Code Quality's QA-101 (four LISTEN loops still use silent-reconnect `recv()`) is the same defect as ARC-301 and is merged into it.
- QA-104 (committer-shutdown errors matched by message text) is folded into the in-flight card `01a247c1` at its own auditor's request.
- QA-108 (`run_committer` complexity) was dropped: at HEAD, `run_committer` is a dispatch loop and the lease block already lives in `lease.rs`.
- ARC-310 (an ARCHITECTURE.md lease paragraph that contradicts the code) is folded into DOC-107.
- The security auditor's note that CLAUDE.md's "one unauthenticated route" claim is stale is folded into DOC-105.
- The prior audit's QA-1xx/SEC-2xx id ranges are distinct. This cycle uses ARC-3xx, SEC-3xx, QA-1xx (QA-101 to QA-114) and DOC-1xx (DOC-101 to DOC-113). None of these ids existed on the board before this cycle.

---

## 🔴 Critical Issues (Resolve Immediately)

None.

---

## 🟠 High Priority Issues

### [SEC-301] Subscriptions keep receiving pushes after the subscriber loses access
- **Area**: Security (CWE-613, CWE-285; OWASP A01/A07)
- **Location**:
  - `server/src/auth/mod.rs:478-483` (`admin_bypass` builds on `bypass()`, `session_hash: None`)
  - `server/src/ws.rs:562-580` (`authorize_op`)
  - `server/src/subs/mod.rs:620-639`, `server/src/subs/liveness.rs:70-83,127-149`
  - `server/src/auth/session.rs:486-500`
- **Description**: The fan-out re-checks access before a push in only two cases:
  - `session_liveness`, for entries carrying a `session_hash`. It checks only that the session row is revoked or expired.
  - `host_liveness`/`host_may_push`, for host-capability machine tokens only.

  Three classes of subscription escape both checks:
  1. Admin subscriptions. `PrincipalCtx::admin_bypass()` carries no session hash.
  2. Unrestricted machine tokens. `row_ctx()` has no session hash and no host capability.
  3. Users who lose database authorization (allowlist removal, anonymous access disabled). `session_fan_out_alive` never re-runs `authorize`.
- **Impact**: A de-admined admin, or an admin whose session was revoked or expired, keeps receiving every change on open subscriptions, with per-row rules bypassed, as long as no new frame is sent. A revoked or leaked machine token keeps streaming. `docs/ARCHITECTURE.md:876-879` claims "no stale-auth window", which is false for subscriptions.
- **Prior cycle**: SEC-201 (card `01a1d8a2c355`, done) fixed per-op expiry for the admin branch only. Its notes asked for `fan_out_inner` to be audited, and that never happened. Card "Stop subscription pushes to revoked sessions (fan-out liveness)" covered user sessions only. Recurrence, fix incomplete.
- **Remedy**: Generalize the bounded `host_liveness` pattern so it applies to every entry:
  - Store a liveness key plus the live `Principal` on each `SubEntry`.
  - Once per unique credential per batch, re-run `is_admin` plus session revocation and expiry for admin entries, and `authorize(pool, principal, db)` for user and machine entries.
  - Drop entries the check marks Dead. `Transient` suppresses nothing.
  - Correct the ARCHITECTURE.md claim in the same change.
  - Add tests asserting that pushes stop after admin removal, session revocation, session expiry, machine-token revocation and allowlist removal.

### [SEC-302] Share-grant mint bypasses per-row rules and table scopes
- **Area**: Security (CWE-639; OWASP A01). High when `RTDB_SHARE_GRANTS_ENABLED=true`. Off by default.
- **Location**: `server/src/http_api/share.rs:234-291` (`mint_share_grant_handler`), `:170-200` (`read_granted_doc` uses `PrincipalCtx::bypass()`)
- **Description**: The mint path has four gaps:
  - It runs `authed()`, which checks database authorization only.
  - It confirms the row exists with a bypass read, so it never checks that the caller can read the row under `ownerField`/`collaboratorsField`/`authorize`.
  - It never calls `authorize_table` for table-scoped machine tokens.
  - A named `blob_id` is checked for database membership only, never with `enforce_blob_owner`.
- **Impact**: User A, allowlisted on a database, mints `/share/{token}` for user B's owner-protected row or private blob and reads it unauthenticated. A machine token scoped to `tables:["public"]` can share any table.
- **Remedy**: At mint time:
  - Read the row through the caller's own `principal.row_ctx()`, and return not found when the row isn't visible.
  - Call `authorize_table`.
  - Run `enforce_blob_owner` on `blob_id`.

  Keep the bypass read only on the public `/share/{token}` serve path.

### [DOC-101] CHANGELOG is missing new auth surface, security bumps, watchdogs and croner 5
- **Area**: Documentation
- **Location**: `CHANGELOG.md:16` (`[Unreleased]`)
- **Description**: These landed changes have no entries:
  - `3bf06d7`: the `schemaRead` grant; the new unauthenticated `POST /auth/session/verify`; the additive `AuthedUser.sessionId`; the `cookie 0.18.3` and `url 2.5.9` bumps for RUSTSEC-2026-0594 and RUSTSEC-2026-0592.
  - `8967400`: the committer watchdog (`degraded_reason`, `rtdb_committer_degraded`).
  - `91db350`: the pool-stall watchdog (`pool_stalled`, `degraded_reasons`, `pool_probe_wait_us`, checkpoint tuning).
  - `d207a6b`: croner 4 to 5.0.1, which parses weekday and month names more strictly and may reject cron specs that used to parse.
- **Impact**: Upgraders get no notice of a new unauthenticated route, a wire-additive field, two RUSTSEC fixes or a possible cron-parse rejection. Third cycle: DOC-001 (2026-07) and DOC-003 (`01a1d8a2fd82`, done).
- **Remedy**:
  - Backfill Added: `schemaRead`, `/auth/session/verify`, `sessionId`, both watchdogs.
  - Backfill Security: the cookie and url bumps.
  - Backfill Changed or Breaking: croner 5. Verify whether croner 5 rejects specs croner 4 accepted, and file under Breaking if it does.
  - The process fix is ENH-056.

### [DOC-102] CLAUDE.md, ARCHITECTURE.md and four other docs cite server modules that are now directories
- **Area**: Documentation
- **Location**:
  - `CLAUDE.md:40` (`txn.rs`), `:41` (`http_api.rs`)
  - `docs/ARCHITECTURE.md:56,118,347,513-514,716,936,963,1020,1123`
  - `wire-corpus/README.md:476`
  - `server/README.md:74,306`
  - `deploy/README.md:404`
  - `python-client/README.md:154`
  - `FEATURE_MATRIX.md:53,89,95,152` and other per-row notes
- **Description**: `http_api.rs`, `txn.rs`, `subs.rs`, `presence.rs`, `db.rs` and `spec_corpus.rs` are directories now. parsight `doc_links mode=broken` reports the `spec_corpus.rs` links as broken.
- **Impact**: Agents following CLAUDE.md land on paths that don't exist. DOC-001 (`01a1d8a2e2d3`, done) swept only the files it named, so the class came back. Recurrence, fix incomplete.
- **Remedy**: One sweep that replaces each flat path with the module directory, or with the exact file where a symbol is named. FEATURE_MATRIX historical notes may keep the old form if the file states once that pre-split paths are as-shipped. Run after ARC-307, which moves the five top-level `spec_corpus_*.rs` files. The gate that stops a fourth cycle is ENH-057.

---

## 🟡 Medium Priority Issues

### Architecture

#### [ARC-301] Six copies of the PgListener loop; four still miss notifications across a silent reconnect (merges QA-101)
- **Location**:
  - `server/src/notify.rs:405-465` (`run_schema_listener`, plain `recv()` at `:439`)
  - `notify.rs:776` (`run_listener`, op-feed), `notify.rs:883` (`run_presence_listener`)
  - `server/src/forward.rs:695-760` (`run_forward_listener`)
  - `server/src/util.rs:76-84` (`SchemaCache`, moka cache with no `time_to_live`)
- **Description**: `df6b326` established that sqlx 0.9's `PgListener::recv` reconnects silently and never returns `Err`. It fixed the write-set and config listeners (`eager_reconnect(false)` + `try_recv`, `notify.rs:517,650`). The schema, op-feed, presence and forward loops still use the old pattern. The comment near `notify.rs:803` ("`recv` resolves to `Err` on a connection failure") is now false.
- **Impact** (multi-instance only; `RTDB_MULTI_INSTANCE=false` in `.env.example:397` and in production): after a Postgres blip, a shadow replica can keep a superseded schema indefinitely, because the cache has no TTL. Op-feed and presence events from the gap are lost silently. Forwarded replies are lost, with the forward timeout limiting the damage. Severity is Medium because production is single-instance; it would be High under multi-instance.
- **Remedy**:
  - Extract one `run_pg_listener(pool, channels, on_connect, on_notification)` driver in `notify.rs`. It owns `eager_reconnect(false)`, `try_recv` polling, backoff, a per-channel reconnect metric and `mark_listener_ready`.
  - Port all six loops to it.
  - The schema listener's `on_connect` calls `schemas.invalidate_all()`.
  - Add a bounded `time_to_live` to `SchemaCache` as defence in depth.
  - Extend `server/tests/listener_recovery_test.rs` to cover the schema listener.
  - Fix the stale comment.
- **Prior cycle**: residual of ARC-205 (`01a1d8a22b6e`, done; it named only the write-set listener) and of card `01a246edab5d` (config listener, done).

#### [ARC-302] The single-writer invariant is enforced by convention, not the compiler
- **Location**: `server/src/lib.rs:65` (`pub mod txn`); `server/src/txn/mod.rs:392` (`pub async fn execute_txn_with_side`), `:545` (`pub async fn execute_txn`); 42 files under `server/tests/` use it.
- **Description**: CLAUDE.md's first rule is "never call `execute_txn` outside the committer". The executor is public crate API so that tests can seed data, which means a new handler calling it would compile cleanly.
- **Impact**: The most important correctness rule depends on reviewer vigilance. A violation shows up as silent subscription staleness and op-feed gaps, not as a test failure.
- **Remedy**: Make both functions `pub(crate)`. Re-export them for integration tests behind the existing `test-support` feature, or through a `test_support::seed_txn` wrapper. Only the test imports change.

#### [ARC-303] WebSocket and HTTP enforce different rate-limit policies for schedule and workflow operations
- **Location**:
  - `server/src/ws.rs:584-587` (doc comment: not RPM-limited); arms at `:791`, `:828`, `:865`, `:905`, `:942`, `:1009`
  - Contrast `server/src/http_api/schedule.rs:45,102,162,274,331` and `server/src/http_api/workflow.rs:40,73,100`, which call `check_http_rate_limits`
- **Description**: CLAUDE.md promises "two transports, one vocabulary", and mutate and subscribe do have limiter parity. The schedule and workflow arms over WebSocket bypass the limiter. Each WS arm also re-implements the HTTP guard chain as nested `match` pyramids (compare `ws.rs:942-1003` with `http_api/workflow.rs:125-160`).
- **Impact**: Unlimited schedule entries and workflow starts over WebSocket. Each becomes committer work later, so this bypasses the per-database write-pressure control. The duplicated guard chains are where the next parity drift will land.
- **Remedy**: Move each operation's guards and dispatch into transport-neutral functions in `scheduler.rs` and `workflows.rs`, called by both transports. Apply `rate_limit::evaluate` to the WS schedule and workflow arms, or exempt both transports explicitly. Document the policy in ARCHITECTURE.md either way.

#### [ARC-305] `committer/mod.rs` (1,774 LOC) is the next god module; `channel_for` is a ~225-line lifecycle state machine
- **Location**: `server/src/committer/mod.rs:273-312` (the `Committers` struct), `:937-1162` (`channel_for`), `:555-656` (quiesce functions)
- **Description**: QA-003 moved lease verification to `lease.rs`, and `run_committer` is now a dispatch loop (verified at `:1494`). The routing layer above it has absorbed the complexity: ownership routing, takeover, quiesce and idle eviction all mutate one `HashMap<String, ChannelEntry>` under a single lock.
- **Impact**: The most correctness-sensitive concurrency code lives in one long function whose invariants are documented only in inline comments.
- **Remedy**:
  - Extract a `ChannelRegistry` into `committer/registry.rs` with explicit transitions: `lookup_live`, `begin_drain`, `spawn_owned`, `spawn_shadow`, `evict_if_same`.
  - Move the quiesce, barrier and unquiesce functions to `committer/quiesce.rs`.
  - **Do this after** in-flight card `01a247c1` (INTERNAL 500 on committer shutdown after lease loss), which edits the same reply and eviction paths.

### Security

#### [SEC-303] Signed-URL mint skips the blob-owner check
- **Location**: `server/src/http_api/storage.rs:173-216` (`signed_url_handler`). Contrast `:359-366`, where `serve_authed_handler` calls `enforce_blob_owner` (SEC-118).
- **Description**: Any principal authorized for a database can mint a signed URL for any blob in it, including a blob another user owns. Verified at HEAD: the non-admin branch calls only `authed` and `check_http_rate_limits`, then `resolve_db`.
- **Impact**: Under `RTDB_STORAGE_REQUIRE_SIGNED_URLS`, user A turns user B's blob id into a working public URL. This defeats both signed-URL mode and SEC-118.
- **Remedy**: On the non-admin branch, fetch `storage::get_meta` and call `enforce_blob_owner(&principal, &meta.owner_id)` before signing.

#### [SEC-304] Forwarded-reply decode failures put serde text in INTERNAL messages
- **Location**: `server/src/committer/forwarding.rs:115-128` (`decode_or_internal`), reached from `server/src/committer/mod.rs:851,863,866,869,874`
- **Description**: `RtDbError::internal(format!("forwarded reply failed to decode: {err}"))` sends type names and field paths to the client on version skew between replicas. The sibling mutate arm (`mod.rs:836-842`) is already genericized.
- **Impact**: Breaks the CLAUDE.md error invariant. Exposure is low because it occurs only under multi-instance with mixed versions.
- **Remedy**: `tracing::error!(error = %err, ...)` and return `RtDbError::internal("forwarded reply failed to decode")`.
- **Prior cycle**: SEC-202 (`01a1d8a338b7`, done) fixed the migrate sites. This is a new site of the same class. Sequence after card `01a247c1`, which touches the same file.

### Code Quality

#### [QA-102] Write-set invalidations dropped on spool or schema-fetch failure, with no retry or re-run
- **Location**:
  - `server/src/notify.rs:362` (`publish_write_set`: `Err(_) => return` when `spool_broadcast` fails, with no log at this site)
  - `notify.rs:~692` (listener `None => continue` when `spool_load_broadcast` fails)
  - `notify.rs:~717` (skips the invalidation when the schema fetch fails)
- **Description**: A transient pool-acquire timeout is enough to drop a cross-replica invalidation. The config listener now retries (`reload_with_retry`), and the write-set listener re-runs subscriptions after a reconnect, but neither protection covers these per-notification failures.
- **Impact** (multi-instance only): shadow replicas keep pushing stale live-query results until the next write touches the same tables. This is the ARC-205 symptom through a different path.
- **Remedy**:
  - Receive side: call `subs.refan` on the database named in the payload. If the spool id's database is unknown, call `refan_all_dbs`.
  - Publish side: fall back to an inline database-only notification, so receivers re-run that database's subscriptions.
  - Add a test that injects a spool-load failure.
- **Run after ARC-301**, which rewrites the same loop.

#### [QA-103] Quiesce rollback errors are discarded silently
- **Location**: `server/src/committer/mod.rs:586,592` (`let _ = clear_quiesce(...)`), `:633,646` (`let _ = release_quiesce_lock(...)`); helpers at `server/src/db/quiesce.rs:47,89`
- **Impact**: A failed rollback leaves the database quiesced (writes rejected) with no log line explaining why.
- **Remedy**: `if let Err(e) = … { tracing::error!(db, generation, error = %e, "quiesce rollback failed; database may remain quiesced") }` at all four sites.

#### [QA-105] Kotlin and Swift clients drop best-effort WebSocket send failures without logging
- **Location**:
  - `kotlin-client/src/main/kotlin/dev/parrtdb/ws/RtDbWsClient.kt:212,226-228,279,303,347,379,383,497` (`runCatching { send(...) }`, result discarded)
  - `swift-client/Sources/ParRtDbClient/ChangeFeed.swift:106,117`, `WsClient.swift:776`, `WsPresence.swift:144`, plus 6 more `try? await transport.send` sites
- **Impact**: A dropped `unsubscribe` or `feedUnsubscribe` leaves server state out of sync until the connection dies, with nothing in the logs. Go fixed this class (QA-010, `01a1d8a3ab60`); Kotlin and Swift did not.
- **Remedy**: Add a `sendBestEffort(kind, frame)` helper per client that logs on failure (Kotlin `System.Logger`, Swift `os.Logger`), mirroring Go's `sendFrameBestEffort`.

#### [QA-106] `host_policy::patch` grows one nested boolean expression per ParMeshV1 transition
- **Location**: `server/src/auth/host_policy.rs:193-267`. Top churn-times-complexity hotspot (score 58, cyclomatic 29, 2 edits in 14 days, latest `4ef8dbe`).
- **Impact**: Every transition par-mesh adds lands in the same authorization expression, so reviewing one transition means re-reading all of them.
- **Remedy**:
  - Split each transition into its own function (`allow_delivered`, `allow_acked`, `allow_expired`, `allow_queued`), driven by a `(from_states, to_state, exact_field_shape)` table.
  - Keep the shared invariants in one guard.
  - Behavior-preserving; covered by the unit tests in the same file and `host_auth_test.rs`.
  - Review it as a security change.

#### [QA-107] `handle_workflow_advance` is still at cyclomatic complexity 43
- **Location**: `server/src/committer/arms/workflow_advance.rs:18`
- **Description**: ARC-204 (`01a1d8a34802`, done) moved the function byte-identical and did not decompose it. The u64-to-i64 gate clamp appears twice (`:121` and the timeout gate).
- **Remedy**: Extract `advance_signal_step(...) -> Flow` and `advance_txn_step(...) -> Flow` (`Flow::{Continue, Return}`), plus a shared `next_gate(now, step) -> i64`. Recurrence, fix incomplete.

#### [QA-109] Integration tests use fixed sleeps where a readiness signal belongs
- **Location**: `server/tests/multi_instance_stage4_test.rs:228` (200 ms after `kill(A)`), `:651` (200 ms "let forward listeners finish LISTENing"), `:846` (50 ms)
- **Impact**: Flaky under load.
- **Remedy**:
  - After ARC-301 gives every listener readiness, replace the sleeps with `notify::wait_listener_ready(instance, WRITE_FORWARD_CHANNEL)`.
  - For `:228`, poll `pg_try_advisory_lock` until a deadline.
- **Run after ARC-301.**

### Documentation

#### [DOC-103] Client READMEs hardcode stale error-code counts
- **Location**: `go-client/README.md:35` ("thirteen"), `swift-client/README.md:509` ("all ten"). Both clients have 14.
- **Remedy**: Drop the numbers and say "every `ErrorCode` in `wire-corpus/error-codes.json`".

#### [DOC-104] Rust and TS docs misstate `retryAfter`
- **Location**: `rust-client/README.md:429-434` (omits `retry_after`, although `rust-client/src/error.rs:114` has it); `ts-client/src/errors.ts:23-24` (claims `QUOTA_EXCEEDED` carries `retryAfter`, which the server never sets); `ts-client/README.md` (no Errors section)
- **Remedy**:
  - Document `retry_after` in the rust-client README.
  - Delete the `QUOTA_EXCEEDED` claim from `errors.ts`.
  - Add an Errors section to the ts-client README, mirroring `python-client/README.md:580`.

#### [DOC-105] CLAUDE.md names the Kotlin package wrong and miscounts unauthenticated routes
- **Location**: `CLAUDE.md:22` (`par-rt-db-clientkt`; the real name is `dev.parrtdb:par-rt-db-kotlin-client`, per `kotlin-client/settings.gradle.kts:1`). The CLAUDE.md storage bullet says `GET /storage/{id}` is "the one unauthenticated route", but `GET /share/{token}`, `GET /share/{token}/signed-url` (flag-gated, `server/src/http_api/mod.rs:230-231`) and `POST /auth/session/verify` are also unauthenticated.
- **Remedy**: Fix the package name. Reword the storage bullet to name the full unauthenticated set, or point at the allowlist that ENH-059 adds.

#### [DOC-106] Kotlin toolchain version in docs lags the build
- **Location**: `kotlin-client/README.md:211` ("2.4.21"), `README.md:117,2010` ("Kotlin 2.4"). The pin is 2.5.0 (`kotlin-client/build.gradle.kts:2-3`).
- **Remedy**: Point at `build.gradle.kts`, or state only a floor.

#### [DOC-107] ARCHITECTURE.md factual errors: hot-setting count, hot-config module, lease pool (absorbs ARC-310)
- **Location**: `docs/ARCHITECTURE.md:1352-1355` (says eight hot settings; `HotConfig` has ten; cites `lib.rs` instead of `state.rs`/`config/hot.rs`); `:567-569` (says the lease pool uses `min_connections(1)` and that the committer "and all its pollers" run on it; the code uses `min_connections(0)` per `committer/lease.rs:47-52,64`, and the pollers run on the main pool per `committer/mod.rs:1020-1027`)
- **Remedy**: Rewrite both paragraphs to match the code. The hot-setting count is a recurrence of DOC-007 (`01a1d8a3c664`, which fixed deploy/README only).

#### [DOC-108] ARCHITECTURE.md and the server/README layout table omit the watchdogs and recent module splits
- **Location**: `docs/ARCHITECTURE.md` (no section covers `watchdog.rs`/`pool_watch.rs`); `server/README.md:104-140`. Rows are missing for `watchdog.rs`, `pool_watch.rs`, `state.rs`, `bulk/`, `ws_feed.rs`, `schema_gate.rs` and `openapi.rs`. Row 109 points at `committer/arms/workflow.rs`; the arm is in `workflow_advance.rs:18`.
- **Remedy**: Add a "Degradation watchdogs" section to ARCHITECTURE (detection-only design, at most one pool slot per probe). Add the layout rows and fix the arm path.

#### [DOC-109] Undocumented public items: server crate, Kotlin AdminClient, Go wire
- **Location**:
  - Server: about 86 public items lack docs, e.g. `error::ErrorCode` at `server/src/error.rs:13`, all of `db/quiesce.rs`, `util::{now_ms,new_id,sha256_hex}`, `query::execute_query`, `config::Config`.
  - Kotlin: `kotlin-client/.../admin/AdminClient.kt` has 27 KDoc blocks for 85 `fun` declarations.
  - Go: `go-client/wire/{mutation,envelope,valueexpr,filter}.go`. The count is inferred, because many types sit under a block comment. The `mutation.go:4` header says "Step (17 variants)"; there are 20.
- **Remedy**:
  - Server: add `#![warn(missing_docs)]` under a ratchet, or at minimum document `ErrorCode` and the `db/quiesce.rs` fence API.
  - Kotlin: KDoc the public `AdminClient` methods.
  - Go: drop the variant count from `mutation.go:4`.

---

## 🔵 Low Priority / Improvements

### Architecture
- **[ARC-304]** These server functions still exceed cyclomatic 30:
  - `query/search.rs:184` `compile_search` (42)
  - `webhook.rs:136` `is_blocked_ip` (38)
  - `query/terminals.rs:264,1033` (38 and 37; the file is 1,868 LOC)
  - `value_expr.rs:29` (34)
  - `ddl.rs:722` `create_indexes` (34)

  `run_steps` (42) is a flat 24-arm dispatch, which is acceptable and not a finding. `workflow_advance` and `host_policy::patch` are tracked as QA-107 and QA-106. Remedy: split `compile_search` per mode; the rest as touched.
- **[ARC-306]** `rust-client/src/in_memory/query.rs` (2,798 LOC, complexity 474) still awaits the decomposition planned in ARC-202's closing note (`01a1d8a2a148`): a `query/` module tree with a re-exported 8-item surface, starting with a leaf move of the index-encoding block. The engine coverage floors are weekly and local only, by recorded decision ("CI must stay lean", ENH-054). That part is not a finding.
- **[ARC-307]** Five `spec_corpus_*.rs` files (`counter_ops`, `cursor_encoding`, `filter_operators`, `patch_semantics`, `search_modes`) sit at the top level of `server/src/` beside `spec_corpus/`; see `server/src/lib.rs:55-60`. Move them in as submodules and update the five `gen-spec-*` bins. Residual of ARC-207 (`01a1d8a4253b`); each later generator added a new top-level module.
- **[ARC-308]** `scheduler.rs:235-258` keeps its own ensure-table memo (keyed by database name only, no pool identity, no single-flight) instead of `ddl::ensure_side_table`. Add `SideTableGuard::Scheduler`.
- **[ARC-309]** Multi-instance lease pools (`committer/lease.rs:59-72`, one backend per owned database) plus six listener connections sit outside the pool budget that README:714 describes as the whole budget. Document the formula: pool max + owned databases + listeners. The idle-reclaim bound is inferred.
- **[ARC-311]** There is no `checkall-ci` target (`Makefile:712`). Add `checkall-ci: checkall` with a comment naming the CI jobs it covers (on Darwin, `checkall` covers every push-triggered job).
- **[ARC-312]** `ListWorkflows`/`ListSchedules` failures reuse the `StartWorkflowErr` frame (`core/src/envelope.rs:347-357`, `ws.rs:1029-1037`). Add dedicated `*Err` frames at the next protocol bump. That is a seven-client change with a corpus case; don't do it alone.

### Security
- **[SEC-305]** Blob ids are UUIDv7 (`storage.rs:214,342`, `util.rs:26-28`): a 48-bit timestamp plus a counter within the same millisecond, so less entropy than v4 for the only credential on `GET /storage/{id}`. This is inferred from the crate source, and the 300 RPM per-IP limit mitigates it. Mint new blob ids with v4 or `random_token()`.
- **[SEC-306]** The ts-client dev dependency `happy-dom ^21.0.4` pulls in `ws@8.21.1` (GHSA-37g9-w4hg-h9qr, memory-exhaustion DoS; fixed in 8.23.0). Tests only. Run `bun audit fix` or bump happy-dom.
- **[SEC-307]** `rtdb backup download` (`cli/src/commands/backups.rs:37-40`) writes a full dump, including `rtdb_auth` hashes and emails, with umask permissions. Use `OpenOptionsExt::mode(0o600)` on Unix.

### Code Quality
- **[QA-110]** `MAX_CLAIM_ID_LEN` also caps `ack_note` (`auth/host_policy.rs:191,242`). Rename it to `MAX_STAMP_LEN` or split the constant.
- **[QA-111]** The dashboard still has 4 `useAsync` biome-ignores (`SubscriptionsPage`, `SlowQueriesPage`, `MigratePage`, `DocumentHistoryPanel`). Residual of QA-011 (`01a1d8a4314f`); a dependency-aware wrapper hook removes the rest.
- **[QA-112]** State in `docs/coverage-floors.md` that engine floors run weekly in CI and locally via `coverage-*`, never in `checkall`, by decision. Today no doc says this, so audits keep re-raising it.
- **[QA-113]** Go engine helpers discard parse errors with `_` (`go-client/inmemory/field_guard.go:50`, `schema.go:684`, `wire/tagged.go:68`). The inputs are pre-validated; add a comment saying so.
- **[QA-114]** Kotlin `!!` after a null check (`inmemory/Filter.kt:266,268`, `Schema.kt:20`). Use a smart-cast local.

### Documentation
- **[DOC-110]** `docs/README.md` doesn't index `FLAP_CAPTURE.md`, `coverage-floors.md` or the `docs/fable/` plans. Add them, and link coverage-floors from CONTRIBUTING's testing section.
- **[DOC-111]** The README `/healthz` row (`README.md:265`) omits `degraded_reason(s)`, `pool_probe_wait_us`, `committer_queue_*`, and the fact that a watchdog trip keeps the response at 200. Also fix the `health.rs:52` typo "INWARIANT".
- **[DOC-112]** `go-client/README.md:47` has a fence with no language.
- **[DOC-113]** Go and Kotlin have no generated API reference, and their READMEs don't say so. Add a line to each; Dokka is optional.

---

## Detailed Findings

### Architecture & Design
Overall health: Good, with the server core close to Excellent. All four core invariants were verified in code at HEAD:
- **Single committer.** `execute_txn_with_side` is called only from `committer/arms/{mutate,scheduled,workflow_advance}.rs`.
- **Op-feed tap.** `publish_taps*` is `pub(in crate::committer)`, and every write arm calls it.
- **Ownership lease.** Verified before every write turn (`committer/mod.rs:1527`). A shadow committer answers write requests with CONFLICT.
- **Six-client mirror.** All seven corpus runners are gate legs, Kotlin included (`Makefile:568-571`, `ci.yml:173`).

The remaining architectural risk is concentrated in two places:
- **Multi-instance listener coherence (ARC-301).** The listener loop is copied six times, and only two copies were fixed.
- **The routing layer above the committer (ARC-305).** The cost of hand-mirroring the client engines (ARC-306) is inherent to the no-codegen design and is managed by the corpus plus spec tables.

The two-transport promise holds for mutate and subscribe but not for schedule and workflow rate limiting (ARC-303).

### Security Assessment
Overall posture: Good. Critical 0, High 2, Medium 2, Low 3. Highest-risk area: push-path authorization (SEC-301) and capability minting (SEC-302 share grants, SEC-303 signed URLs). The verification sweep found these clean:
- **SQL construction.** All 216 non-test `AssertSqlSafe` sites interpolate validated identifiers, `$n` binds or fixed fragments.
- **Forwarding.** No route accepts a caller-supplied `PrincipalCtx`.
- **Webhook SSRF defense.** Checked at registration and again at connect time via a custom resolver; redirects are refused.
- **Backups.** Credentials go through `PG*` env only, and restores always target a fresh database.
- **CSRF/CORS.** Constant-time compares where it matters.
- **Auth hardening.** JWT algorithm pinning, the Microsoft nOAuth defense, verified GitHub emails only.
- **Storage serving.** Content-type allowlist plus `nosniff`/`attachment`.
- **Dependencies and secrets.** `cargo audit`, `govulncheck` and `pip-audit` are clean, and gitleaks found nothing in 1,555 commits.
- **Container.** Runs as non-root and binds to 127.0.0.1.

### Code Quality
Overall health: Good. There are no TODO/FIXME markers outside docs, and nearly every lint suppression carries a reason. The parsight `dead_code` candidates are all false positives: `WorkflowStatus::as_wire_str` is used at `workflows.rs:916`, the dashboard hooks are used via destructuring, and the Go admin methods have tests. Debt is moderate and concentrated in the deliberate seven-way engine mirrors and the multi-instance listener layer.

Test inventory: 397 test files, engine floors measured at 78–90%, and 292 corpus cases with zero skips. Untested:
- reconnect recovery for the schema, op-feed, presence and forward listeners;
- write-set drop paths;
- quiesce rollback failure;
- the CLI beyond its unit tests.

### Documentation Review
Overall health: Good. These are accurate against the code: README route tables (gated for OpenAPI by `openapi_drift.rs`), the 14-code error table, the 20-step DSL list, the quickstart, and the env-var subset claim. The deploy runbook is a genuine operator document. The gaps are two recurring classes, CHANGELOG backfill (DOC-101) and source-path drift after module splits (DOC-102), plus per-item API docs in the server, Kotlin and Go (DOC-109).

---

## Remediation Roadmap

### Immediate Actions (Before Next Deployment)
1. SEC-301: re-authorize every subscription on the push path.
2. SEC-302: per-row and table checks on the share-grant mint, before anyone enables `RTDB_SHARE_GRANTS_ENABLED`.
3. SEC-303: blob-owner check on the signed-URL mint.
4. DOC-101: CHANGELOG backfill, including the RUSTSEC entries.

### Short-term (Next 1–2 Sprints)
1. ARC-301, then QA-102 and QA-109: multi-instance listener coherence. These must land before enabling `RTDB_MULTI_INSTANCE` anywhere.
2. ARC-302: compile-fence `execute_txn`.
3. ARC-303: transport-neutral schedule/workflow guards and rate limiting.
4. DOC-102 (after ARC-307), DOC-105 and DOC-107: the docs agents trust first.
5. In-flight card `01a247c1`, then ARC-305 and SEC-304.

### Long-term (Backlog)
1. ARC-304, ARC-306, QA-106 and QA-107: complexity reductions.
2. DOC-109: the missing-docs ratchet.
3. ENH-056 to ENH-059: the gates that stop the recurring classes.
4. ARC-312: at the next protocol bump.

---

## Positive Highlights

1. **Taps are structural.** All op-feed, audit and webhook publication goes through one `pub(in crate::committer)` function, so a new write arm cannot publish any other way.
2. **The lease design is well reasoned.** It fences at acquisition and at every write turn, uses a `min_connections(0)` pool to avoid a maintenance race, and keeps pollers off the lease backend. Each choice is documented where it is made.
3. **Cross-client parity is mechanical, not aspirational.** 292 wire-corpus semantics cases run across seven runners with zero skips, and ten generated spec-table families each have a drift leg in `checkall`.
4. **The prior remediation held.** These remain fixed in code: SEC-201's per-op expiry, SEC-202's original sites, ARC-201/203/205 config and write-set listener recovery, ARC-206's `state.rs` split, QA-001's executor split (complexity 69 to 16), QA-004's Python admin split and QA-007's side-table guards.
5. **Security engineering is thorough.** SSRF defense checks at both registration and connect time, constant-time secret compares, JWT algorithm pinning, the nOAuth defense, and generic 500 bodies.
6. **The operator documentation is strong.** `deploy/README.md` covers the quiet-window runbook, rollback, backup cutover and watchdog alerting, and README's route and error tables match the router exactly.
7. **Lint discipline.** The workspace lint table denies `unwrap`/`expect`, there are zero TODO/FIXME markers, and suppressions carry reasons.

---

## Audit Confidence

| Area | Files Reviewed | Confidence |
|------|---------------|-----------|
| Architecture | ~60 (committer, lease, taps, notify/forward, state, ws, http_api, core, manifests, Makefile, CI) + parsight graph | High |
| Security | ~70 (auth/, subs/, storage, share, webhook, admin, committer forwarding, 216 SQL sites, manifests) | High |
| Code Quality | ~80 + parsight hotspots/dead_code/god_objects/complexity across 1,170 files | High |
| Documentation | ~40 docs + parsight doc_links and public-symbol docs coverage | High |

*Caveat: the parsight embedding index was in a "degraded" state (20,199/21,860 embedded), and the central/bridge analytics run was computed on a sibling branch. Structural tools were current at HEAD, and every finding above was verified against source.*

---

## Remediation Plan

> This section is generated by the audit and consumed directly by `/fix-audit`.
> It pre-computes phase assignments and file conflicts so the fix orchestrator
> can proceed without re-analyzing the codebase.

### Phase Assignments

#### Phase 1 — Critical Security (Sequential, Blocking)
None. No Critical Security issues, and no Security issue edits a file that Code Quality also targets.

| ID | Title | File(s) | Severity |
|----|-------|---------|----------|
| — | none | — | — |

#### Phase 2 — Critical Architecture (Sequential, Blocking)
No Critical Architecture issues. These three are promoted because they explicitly block later issues.

| ID | Title | File(s) | Severity | Blocks |
|----|-------|---------|----------|--------|
| card `01a247c1` | In-flight: committer shutdown after lease loss returns INTERNAL 500 (absorbs QA-104 typed shutdown error) | `server/src/committer/mod.rs`, `server/src/committer/forwarding.rs`, `server/src/http_api/bulk.rs`, `server/tests/common/cluster.rs` | in-flight (Medium) | ARC-305, SEC-304, QA-103 |
| ARC-301 | Unify the six PgListener loops; schema-cache recovery | `server/src/notify.rs`, `server/src/forward.rs`, `server/src/util.rs`, `server/tests/listener_recovery_test.rs` | Medium | QA-102, QA-109 |
| ARC-302 | Compile-fence `execute_txn` | `server/src/txn/mod.rs`, `server/src/lib.rs`, `server/Cargo.toml`, 42 `server/tests/*.rs` | Medium | QA-109 (test-file imports) |
| ARC-307 | Move `spec_corpus_*.rs` into `spec_corpus/` | `server/src/lib.rs`, 5 `server/src/spec_corpus_*.rs`, 5 `server/src/bin/gen-spec-*.rs`, `Makefile` | Low | DOC-102 |

#### Phase 3 — Parallel Execution

**3a — Security (remaining)**
| ID | Title | File(s) | Severity |
|----|-------|---------|----------|
| SEC-301 | Re-authorize every subscription on the push path | `server/src/subs/mod.rs`, `server/src/subs/liveness.rs`, `server/src/auth/mod.rs`, `server/src/ws.rs`, `server/src/auth/session.rs`, `docs/ARCHITECTURE.md` | High |
| SEC-302 | Per-row/table/blob checks on share-grant mint | `server/src/http_api/share.rs`, `server/tests/share_grants_test.rs` | High |
| SEC-303 | Blob-owner check on signed-URL mint | `server/src/http_api/storage.rs` | Medium |
| SEC-304 | Genericize forwarded-reply decode errors (after card `01a247c1`) | `server/src/committer/forwarding.rs` | Medium |
| SEC-305 | v4/random blob ids | `server/src/storage.rs` | Low |
| SEC-306 | Bump happy-dom/ws in ts-client dev deps | `ts-client/package.json`, `bun.lock` | Low |
| SEC-307 | 0600 backup download files | `cli/src/commands/backups.rs` | Low |

**3b — Architecture (remaining)**
| ID | Title | File(s) | Severity |
|----|-------|---------|----------|
| ARC-303 | Transport-neutral schedule/workflow guards + WS rate limit | `server/src/ws.rs`, `server/src/http_api/{workflow,schedule}.rs`, `server/src/{scheduler,workflows}.rs`, `docs/ARCHITECTURE.md` | Medium |
| ARC-305 | Extract `ChannelRegistry` + quiesce module (after card `01a247c1`) | `server/src/committer/mod.rs`, new `committer/registry.rs`, new `committer/quiesce.rs` | Medium |
| ARC-304 | Split `compile_search` and remaining >30 functions | `server/src/query/search.rs`, `query/terminals.rs`, `webhook.rs`, `value_expr.rs`, `ddl.rs` | Low |
| ARC-306 | Decompose rust-client in-memory `query.rs` | `rust-client/src/in_memory/query.rs` → `query/` | Low |
| ARC-308 | Scheduler side-table guard via `ddl::ensure_side_table` | `server/src/scheduler.rs`, `server/src/ddl.rs` | Low |
| ARC-309 | Document multi-instance connection budget | `README.md`, `deploy/README.md`, `server/src/committer/lease.rs` (doc comment) | Low |
| ARC-311 | Add `checkall-ci` target | `Makefile` | Low |
| ARC-312 | Dedicated List*Err frames (next protocol bump only) | `core/src/envelope.rs`, six client wire modules, `wire-corpus/` | Low |

**3c — Code Quality (all)**
| ID | Title | File(s) | Severity |
|----|-------|---------|----------|
| QA-102 | Re-fan instead of dropping write-set invalidations (after ARC-301) | `server/src/notify.rs`, `server/src/forward.rs`, `server/tests/listener_recovery_test.rs` | Medium |
| QA-103 | Log quiesce rollback failures | `server/src/committer/mod.rs` | Medium |
| QA-105 | Kotlin/Swift `sendBestEffort` logging | `kotlin-client/.../ws/RtDbWsClient.kt`, `swift-client/Sources/ParRtDbClient/{WsClient,ChangeFeed,WsPresence,...}.swift` | Medium |
| QA-106 | Table-drive `host_policy::patch` transitions | `server/src/auth/host_policy.rs` | Medium |
| QA-107 | Decompose `handle_workflow_advance` | `server/src/committer/arms/workflow_advance.rs` | Medium |
| QA-109 | Readiness waits instead of sleeps (after ARC-301) | `server/tests/multi_instance_stage4_test.rs` | Medium |
| QA-110 | Rename `MAX_CLAIM_ID_LEN` | `server/src/auth/host_policy.rs` | Low |
| QA-111 | Remove remaining `useAsync` biome-ignores | `dashboard/src/pages/*.tsx` (4) | Low |
| QA-112 | Document weekly-only engine floors | `docs/coverage-floors.md` | Low |
| QA-113 | Comment pre-validated Go parse discards | `go-client/inmemory/{field_guard,schema}.go`, `go-client/wire/tagged.go` | Low |
| QA-114 | Kotlin smart-cast instead of `!!` | `kotlin-client/.../inmemory/{Filter,Schema}.kt` | Low |

**3d — Documentation (all)**
| ID | Title | File(s) | Severity |
|----|-------|---------|----------|
| DOC-101 | CHANGELOG backfill | `CHANGELOG.md` | High |
| DOC-102 | Source-path sweep (after ARC-307) | `CLAUDE.md`, `docs/ARCHITECTURE.md`, `wire-corpus/README.md`, `server/README.md`, `deploy/README.md`, `python-client/README.md`, `FEATURE_MATRIX.md` | High |
| DOC-103 | Drop error-code counts | `go-client/README.md`, `swift-client/README.md` | Medium |
| DOC-104 | `retryAfter` docs | `rust-client/README.md`, `ts-client/README.md`, `ts-client/src/errors.ts` | Medium |
| DOC-105 | CLAUDE.md Kotlin name + unauthenticated routes | `CLAUDE.md` | Medium |
| DOC-106 | Kotlin version references | `kotlin-client/README.md`, `README.md` | Medium |
| DOC-107 | ARCHITECTURE hot-config + lease paragraphs | `docs/ARCHITECTURE.md` | Medium |
| DOC-108 | Watchdogs section + layout table | `docs/ARCHITECTURE.md`, `server/README.md` | Medium |
| DOC-109 | Public-item docs (server, Kotlin admin, Go wire) | `server/src/{lib,error,util,config/mod}.rs`, `server/src/db/quiesce.rs`, `kotlin-client/.../admin/AdminClient.kt`, `go-client/wire/mutation.go` | Medium |
| DOC-110 | Docs index entries | `docs/README.md`, `CONTRIBUTING.md` | Low |
| DOC-111 | `/healthz` README row + typo | `README.md`, `server/src/health.rs` | Low |
| DOC-112 | Go README fence language | `go-client/README.md` | Low |
| DOC-113 | Note on Go/Kotlin API references | `go-client/README.md`, `kotlin-client/README.md` | Low |

### File Conflict Map

| File | Domains | Issues | Risk |
|------|---------|--------|------|
| `server/src/notify.rs` | Architecture + Code Quality | ARC-301, QA-102 | ⚠️ Read before edit (ARC-301 first) |
| `server/src/forward.rs` | Architecture + Code Quality | ARC-301, QA-102 | ⚠️ Read before edit |
| `server/src/committer/mod.rs` | Architecture + Code Quality (+ in-flight card `01a247c1`) | ARC-305, QA-103 | ⚠️ One owner, in order: card `01a247c1` → QA-103 → ARC-305 |
| `server/src/committer/forwarding.rs` | Security (+ in-flight card `01a247c1`) | SEC-304 | ⚠️ After card `01a247c1` |
| `server/src/ws.rs` | Security + Architecture | SEC-301, ARC-303 | ⚠️ Read before edit (SEC-301 first) |
| `docs/ARCHITECTURE.md` | Security + Architecture + Documentation | SEC-301, ARC-303, DOC-102, DOC-107, DOC-108 | ⚠️ Read before edit |
| `server/src/lib.rs` | Architecture + Documentation | ARC-302, ARC-307, DOC-109 | ⚠️ Read before edit |
| `server/src/scheduler.rs` | Architecture (+ Documentation) | ARC-303, ARC-308, DOC-109 | ⚠️ Read before edit |
| `server/src/util.rs` | Architecture + Documentation | ARC-301, DOC-109 | ⚠️ Read before edit |
| `README.md` | Architecture + Documentation | ARC-309, DOC-106, DOC-111 | ⚠️ Read before edit |
| `deploy/README.md` | Architecture + Documentation | ARC-309, DOC-102 | ⚠️ Read before edit |
| `server/tests/multi_instance_stage4_test.rs` | Architecture + Code Quality | ARC-302 (if it imports `execute_txn`), QA-109 | ⚠️ ARC-302 first |
| `Makefile` | Architecture | ARC-307, ARC-311 | Same domain; sequence |
| `CLAUDE.md` | Documentation | DOC-102, DOC-105 | Same domain; one agent |

### Blocking Relationships
- ARC-301 → QA-102: QA-102 edits the write-set loop that ARC-301 replaces with the shared driver.
- ARC-301 → QA-109: the forward listener gains `mark_listener_ready` only through ARC-301's driver.
- ARC-302 → QA-109: ARC-302 rewrites `execute_txn` imports across `server/tests/`.
- ARC-307 → DOC-102: the correct `spec_corpus` target paths depend on the move.
- Card `01a247c1` (in-flight) → ARC-305: same reply and eviction paths in `committer/mod.rs`.
- Card `01a247c1` (in-flight) → SEC-304: same file, `committer/forwarding.rs`.
- SEC-301 → ARC-303: both edit `ws.rs`, and SEC-301 changes what `authorize_op` stores (recorded as `--depends-on` on the ARC-303 card).

### Dependency Diagram

```mermaid
graph TD
    P1["Phase 1: Critical Security (none)"]
    P2["Phase 2: ARC-301, ARC-302, ARC-307"]
    P3a["Phase 3a: Security"]
    P3b["Phase 3b: Architecture (remaining)"]
    P3c["Phase 3c: Code Quality"]
    P3d["Phase 3d: Documentation"]
    P4["Phase 4: Verification"]

    P1 --> P2
    P2 --> P3a & P3b & P3c & P3d
    P3a & P3b & P3c & P3d --> P4

    ARC301["ARC-301"] -->|blocks| QA102["QA-102"]
    ARC301 -->|blocks| QA109["QA-109"]
    ARC302["ARC-302"] -->|blocks| QA109
    ARC307["ARC-307"] -->|blocks| DOC102["DOC-102"]
    CARD["card 01a247c1 (in-flight)"] -->|blocks| ARC305["ARC-305"]
    CARD -->|blocks| SEC304["SEC-304"]
    SEC301["SEC-301"] -->|blocks| ARC303["ARC-303"]

    style P1 fill:#1E1E1E,stroke:#4CAF50,color:#E6E6E6
    style P2 fill:#1E1E1E,stroke:#FFC107,color:#E6E6E6
    style P4 fill:#1E1E1E,stroke:#2196F3,color:#E6E6E6
    style SEC301 fill:#1E1E1E,stroke:#F44336,color:#E6E6E6
```
