# Audit Remediation Report

> **Project**: par-rt-db
> **Audit Date**: 2026-12-06 (Opus 5 deep audit at HEAD 7bbc8ac)
> **Remediation Date**: 2026-12-06
> **Severity Filter Applied**: all
> **Plan Source**: AUDIT.md `## Remediation Plan` + AUDIT-REMEDIATION-PLAN.md playbook
> **Implementation Model**: Sonnet (all fix agents)
> **Effort**: High
> **Integration branch**: `fix/audit-remediation` (worktree `.claude/worktrees/fix-audit-remediation-2`), tip `1315b2a`

---

## Execution Summary

| Phase | Status | Agent | Issues Targeted | Resolved | Partial | Manual |
|-------|--------|-------|----------------|----------|---------|--------|
| 1 — Critical Security | ⏭️ Skipped (empty) | — | 0 | — | — | — |
| 2 — Critical Architecture + in-flight card | ✅ | fix-architecture | 4 | 4 | 0 | 0 |
| 3a — Security (remaining) | ✅ | fix-security | 7 | 7 | 0 | 0 |
| 3b — Architecture (remaining) | ✅ (1 partial) | fix-architecture | 8 | 7 | 1 | 0 |
| 3c — All Code Quality | ✅ | fix-code-quality | 11 | 11 | 0 | 0 |
| 3d — All Documentation | ✅ | fix-documentation | 13 | 13 | 0 | 0 |
| 4 — Verification | ✅ | — | — | — | — | — |

**Overall**: 42 of 43 issues resolved. 1 partial (ARC-306, remaining module extractions filed on its card). 0 require human intervention.

**Phase 4 gate**: `make checkall` EXIT 0 at `11c4b15` — 2822/2822 server tests passed (3 flaky under host load ~72, all passed on nextest retry 2; the same three tests are known contention-sensitive: `proptest_parity::txn_dsl_server_vs_in_memory_parity`, two `merge_test` timing tests), ts-client 3491/3491, dashboard page tests 163, all doc/drift/fixture legs green. `make checkall-ci` now exists (ARC-311) and currently aliases `checkall` (on Darwin, `checkall` already covers every push-triggered CI job).

---

## Resolved Issues ✅

### Phase 2 — committer shutdown + critical architecture
- **Card `01a247c1`** — Committer shutdown after lease loss no longer returns INTERNAL 500: `Committers::submit` evicts a stale entry and resubmits once (option O1); typed `committer_gone`/`committer_dropped_reply` errors replace message matching; the W2 "accepted into channel, reply dropped" window is closed structurally (`close_and_drain` closes the receiver before draining — unreachable-by-design proof appended to the card); a panicked task's dropped reply still reports Internal (unknown outcome). Tests: stale-sender respawn, W2 race pair, panicked-task outcome; docs in ARCHITECTURE.md + CHANGELOG.
- **[ARC-301]** One `notify::run_pg_listener` driver + `ListenerHandler` trait for all six LISTEN loops; schema cache `invalidate_all` on reconnect + 300 s TTL; per-listener reconnect metric; **bonus fix**: the schema listener's payload decode was wrong (tuple vs object) so every cross-replica schema invalidation was silently dropped — now pinned by test.
- **[ARC-302]** `execute_txn_with_side` is `pub(crate)`; tests reach the write path only through the `cfg(test)`/`test-support` `txn::test_support` module; 38 test files migrated; fence limited to crate boundary (documented accurately in CLAUDE.md/ARCHITECTURE.md).
- **[ARC-307]** Five `spec_corpus_*.rs` moved to `server/src/spec_corpus/`; all five gen-spec fixtures byte-identical.

### Phase 3a — Security
- **[SEC-301]** Push-path re-authorization: `fan_out` runs `auth::push_still_authorized` per unique credential per batch (admin-bypass membership, session live/expiry, machine token, allowlist, anonymous). Six WS tests (each: push works → access dropped → push stops); DB error treated as transient, subscriber retained.
- **[SEC-302]** Share-grant mint enforces the caller's table scope, reads the row under the caller's per-row context (hidden row → same 404 as missing) and blob ownership.
- **[SEC-303]** Signed-URL mint enforces blob ownership; admin key keeps instance-wide mint.
- **[SEC-304]** Forwarded-reply decode errors return the fixed generic message; serde detail logged.
- **[SEC-305]** Blob ids are v4 UUIDs from the OS CSPRNG (`util::new_random_id`); document ids stay v7; existing ids valid.
- **[SEC-306]** ts-client dev-dep `ws` 8.21.1 → 8.23.0 via `bun audit fix`; `bun audit` clean.
- **[SEC-307]** `rtdb backup download` writes 0600 (unix-tested; still refuses overwrite).

### Phase 3b — Architecture
- **[ARC-303]** Schedule/workflow guard chains deduplicated into `scheduler::{manage,list_guarded}` + `workflows::{cancel,signal,list}_guarded`; WS arms gained the same rate limit as HTTP via `authorize_rated` (plain `authorize`, NOT `authorize_op`, so admins get no schedule bypass over WS). New test pins WS frame rate limiting.
- **[ARC-305]** `committer/mod.rs` 1901 → 1412 lines; new `committer/registry.rs` (ChannelRegistry/Entries lifecycle) + `committer/quiesce.rs`; lock scopes unchanged, `channel_for` branch-order equivalence checked.
- **[ARC-304]** `compile_search` split by phase (`validate_search`, `snippet_column`, `compile_search_tail`, `match_and_rank`); `is_blocked_ip` table-driven v4/v6, verdicts byte-identical over 19,489 addresses. Untouched by design: `compile_query_window` (38), `execute_aggregate_terminal` (37), `value_expr.rs`, `ddl.rs` (playbook "only if touched").
- **[ARC-306]** **PARTIAL**: `query.rs` → `query/mod.rs` + `query/index_encoding.rs` extracted (676 unit tests green). Remaining: `pagination.rs`, `search.rs`, `aggregate.rs`, `projection.rs` (mod.rs still 2479 lines). Card `01a24e307ce7` left OPEN in backlog with exact remaining steps.
- **[ARC-308]** Scheduler cold guard goes through `ddl::ensure_side_table` (`SideTableGuard::Scheduler`); local Mutex set deleted.
- **[ARC-309]** Multi-instance connection budget documented (README, deploy/README, lease.rs doc comment); **corrects the audit**: the six listeners share the pool — only ownership leases add on top.
- **[ARC-311]** `make checkall-ci` target added (currently aliases `checkall`; CI job mapping commented).
- **[ARC-312]** Deferred per playbook to the next protocol bump: `PROTOCOL_VERSION` unchanged, no frame shipped; deferral recorded on `ScheduleErr`/`StartWorkflowErr` in `core/src/envelope.rs` (+ fixed a wrong `WorkflowAck` comment). Comments only.

### Phase 3c — Code Quality
- **[QA-102]** Write-set invalidations re-fan instead of dropping: publisher falls back to an additive serde-defaulted `all: true` payload on spool failure; receiver re-fans on missing spool row or `all: true`; schema-fetch failure retries once then re-fans. Two new tests fail on the base, pass with the fix. (`forward.rs` unchanged — its loss is bounded by the requester's own timeout.)
- **[QA-103]** Quiesce rollback + lock-release failures logged at error level via `rollback_quiesce` / `log_quiesce_lock_release_failure`; callers keep their original error.
- **[QA-105]** `sendBestEffort` helpers (Kotlin debug log; Swift `os.Logger` in `WsBestEffortSend.swift`) replace 14 silent `try?` sites; Kotlin tests + Swift 687 tests, swiftlint/swiftformat clean.
- **[QA-106]+[QA-110]** `host_policy::patch` decomposed into shared-invariants + per-state `allow_*` functions (verbatim lift; orchestrator reviewed the diff — behavior-preserving, caps intact); `MAX_CLAIM_ID_LEN` → `MAX_STAMP_LEN`. 47 host tests green before/after.
- **[QA-107]** `handle_workflow_advance` decomposed (`advance_signal_step`, `advance_txn_step`, `Flow` enum, gate helpers, `next_gate()` + saturation tests); 48 workflow tests green.
- **[QA-109]** stage4 sleeps → readiness waits (forward-listener markers; lease poll with deadline); 5/5 consecutive clean runs.
- **[QA-111]** Last remaining `useExhaustiveDependencies` ignore removed (`DocumentHistoryPanel.tsx`); audit overstated — the other three pages already passed explicit deps. Lint/typecheck/163 tests green.
- **[QA-112]** "Where floors are enforced" section added; **deviation from plan wording**: docs say CI also runs on pushes to main (verified against CI config), not "weekly-only".
- **[QA-113]** Pre-validated Go parse discards commented; gofmt/go vet clean.
- **[QA-114]** Kotlin `!!` replaced with smart-casts in `Filter.kt`/`Schema.kt`; compile + tests green.

### Phase 3d — Documentation
- **[DOC-101]** CHANGELOG backfill: `schemaRead` grant, `/auth/session/verify`, `AuthedUser.sessionId`, watchdogs, cookie/url advisories, croner 5 (**corrected against the code: not Breaking** — verified parser behavior empirically); mint route corrected to `/admin/mint-token`.
- **[DOC-102]** Source-path sweep across 7 docs; `spec_corpus` paths now `server/src/spec_corpus/`; several FEATURE_MATRIX module attributions corrected (`eq_bind_for` → dsl.rs, `Step`/`Query` → core).
- **[DOC-103]** Error-code counts dropped (Go/Swift READMEs).
- **[DOC-104]** `retry_after` documented as RATE_LIMITED-only; errors.ts JSDoc corrected; TS README Errors section added; typedoc green.
- **[DOC-105]** Kotlin package name fixed; unauthenticated-routes list taken from the actual routers.
- **[DOC-106]** Kotlin version strings genericized.
- **[DOC-107]** All ten HotConfig fields documented with definition/construction sites; lease pool `min_connections(0)` reason.
- **[DOC-108]** New "Degradation watchdogs" section + server/README layout rows; every path in the table verified to exist.
- **[DOC-109]** Rust public-item docs (ErrorCode + variants, RtDbError, quiesce.rs ×14, util, SchemaCache, execute_query, Config); `missing_docs` lint scoped to the three covered files (crate-wide measured non-viable: 693 sites); Kotlin AdminClient KDoc ×53 (**corrected: pushSchema rejects BAD_REQUEST or SCHEMA_VIOLATION depending on failure class**); Go Step comment fixed. cargo doc broken-links gate green.
- **[DOC-110]** docs/README index + CONTRIBUTING link.
- **[DOC-111]** `/healthz` row lists all five watchdog fields (**corrected**: watchdog trip keeps 200/ok; only Postgres outage → 503); `/metrics` row corrected — admin bearer required (SEC-205); INWARIANT typo fixed.
- **[DOC-112]** Go README fence tagged bash.
- **[DOC-113]** Go/Kotlin API-reference notes added.

---

## Requires Manual Intervention 🔧

None. Residual work and review notes:

1. **ARC-306 remainder** (Low): extract `pagination.rs`, `search.rs`, `aggregate.rs`, `projection.rs` from `rust-client/src/in_memory/query/mod.rs` (still 2,479 lines). Card `01a24e307ce7` is OPEN in backlog with the steps — not human work, just un-run agent time under host load ~72.
2. **Behavior changes to be aware of** (reviewed, intentional, per audit intent):
   - SEC-301/302/303: subscribers of de-admined/revoked principals are dropped mid-connection; callers can no longer mint share grants or signed URLs for rows/blobs they cannot read (404/403 where they previously succeeded).
   - ARC-303: WS schedule/workflow frames are now rate-limited like their HTTP counterparts; clients that burst may hit `RATE_LIMITED`.
   - Card `01a247c1`: a request queued behind a plain `Shutdown` still returns Internal (conservative unknown-outcome), by design.
3. **ARC-312** ships at the next protocol bump (prepared, comments in `core/src/envelope.rs`).
4. **Published feature-spec artifact** (`01a17926157b7422ab378097590cd5d5`) — **refresh BLOCKED on par-artifacts storage quota** (update 507s at the 2 GiB cap; high-priority blocker card filed on the par-artifacts backlog). The edited page content was prepared (push-path re-auth, mint denials, WS rate limits, shutdown retry, v4 blob ids, refreshed source stamp) and needs a republish once quota is cleared.

---

## Verification Results

- Build: ✅ (workspace builds; ts-client dist rebuilt for the gate)
- Tests: ✅ (server 2822/2822; ts-client 3491/3491; dashboard 163; go vet/gofmt, kotlin compile+tests, swift 687 — per-domain agent runs; the 3 first-try failures passed on retry and are the known load-contention set)
- Lint: ✅ (clippy `-D warnings` all-features; biome via repo lint script; swiftlint/swiftformat; gofmt; ruff)
- Type Check: ✅ (tsc for ts-client + dashboard; cargo typecheck legs)
- Doc gates: ✅ (cargo doc broken-links, typedoc, cli-docs, gen-spec fixtures byte-identical)

Pre-existing observations (not regressions): typedoc-generated HTML pages carry cramped-padding/skipped-heading findings (generated output — a typedoc theme fix, out of remediation scope); `server/src/spec_corpus_validation_rows.json` `$comment` still names the pre-ARC-207 path (pre-existing).

---

## Files Changed

Across 5 agent branches + 3 merges (Phase 2: 6 commits; 3a: 7; 3b: 9; 3c: 10; 3d: 13; plus 2 merge commits and this report), `git diff 9238bb6..HEAD --stat` covers ~90 files. Highlights:

- `server/src/committer/{mod,lease}.rs`, new `committer/{registry,quiesce}.rs`, `committer/forwarding.rs`, `committer/arms/workflow_advance.rs`
- `server/src/{notify,forward,util,storage,state,error,health}.rs`, `server/src/txn/{mod,steps}.rs`, `server/src/auth/{mod,host_policy,session}.rs`, `server/src/subs/{mod,liveness,tests}.rs`, `server/src/ws.rs`, `server/src/scheduler.rs`, `server/src/workflows.rs`, `server/src/query/{search,terminals,webhook,value_expr,ddl}.rs`, `server/src/http_api/{share,storage,workflow,schedule,bulk}.rs`, `server/src/metrics/*`, `server/src/config/mod.rs`, `server/src/db/{mod,quiesce}.rs`, `server/src/spec_corpus/` (moved), gen-spec bins
- `server/tests/` (~40 files incl. new `listener_recovery_test.rs` cases, `ws_test` push-auth suite, `share_grants_test` denials, `storage_signed_url_test`, `idle_reclaim_test`, `multi_instance_stage4_test`, `scheduler_lifecycle_test`, `workflows_test`, `host_policy` tests, `common/cluster.rs`)
- `core/src/envelope.rs` (comments only), `cli/src/commands/backups.rs`
- `rust-client/src/in_memory/query/{mod,index_encoding}.rs`
- `ts-client/{package.json,bun.lock,src/errors.ts}`, `dashboard/src/pages/DocumentHistoryPanel.tsx`
- `go-client/inmemory/{field_guard,schema}.go`, `go-client/wire/{tagged,mutation}.go`
- `kotlin-client` RtDbWsClient.kt, AdminClient.kt, inmemory Filter/Schema.kt
- `swift-client` WsClient/ChangeFeed/WsPresence/WsSubscriptions + new `WsBestEffortSend.swift`
- Docs: `CHANGELOG.md`, `CLAUDE.md`, `README.md`, `docs/ARCHITECTURE.md`, `docs/README.md`, `docs/coverage-floors.md`, `FEATURE_MATRIX.md`, `deploy/README.md`, `server/README.md`, `wire-corpus/README.md`, `CONTRIBUTING.md`, go/swift/rust/ts/kotlin/python client READMEs

---

## Next Steps

1. Merge `fix/audit-remediation` into local `main` (wrap-up step, awaiting Paul's go-ahead), then decide on the push separately.
2. Clear the par-artifacts storage quota, then republish the prepared feature-spec refresh (card on the par-artifacts backlog).
3. Next session: pick up ARC-306 remainder from card `01a24e307ce7`.
4. Optional: ARC-304's deliberately-untouched oversized functions (`compile_query_window`, `execute_aggregate_terminal`) if a future pass wants them; the typedoc theme a11y findings; the stale `$comment` in `spec_corpus_validation_rows.json`.
5. Re-run `/audit` on the merged tree for a fresh AUDIT.md.
