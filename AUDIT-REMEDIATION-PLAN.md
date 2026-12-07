# Audit Remediation Plan — 2026-12-06

Per-issue execution playbook for the 2026-12-06 `/opus-audit` (`AUDIT.md`, HEAD `7bbc8ac`).
Entries follow the order of `AUDIT.md`'s `## Remediation Plan` phases. Each finding has a board
card tagged `audit-2026-12-06`, and its id is listed after the title.

## Conventions for every entry

**Gate.** `make checkall` at the repo root is the definition of done, run as
`make -C /Users/probello/Repos/par-rt-db checkall`. On Darwin it covers every push-triggered CI
job.

**Targeted Rust runs.** Run from the repo root, with the dev DB up (`make dev-db-up`, Postgres on
127.0.0.1:55434):

```bash
cargo nextest run -p rtdb-server --all-features --retries 0 --no-fail-fast \
  -E 'test(/^<module>::/)' > /tmp/nt.log 2>&1; echo "rc=$?"; tail -20 /tmp/nt.log
```

- Always pass `--all-features`. Bare `cargo check --all-targets` false-fails on test-support items.
- `-E 'test(/regex/)'` takes a regex.
- Every integration test is one binary (`server/tests/main.rs`). A new test file needs a
  `mod <stem>;` line there.

**Server-change invariants.** Never call `execute_txn` outside a committer arm. Never put
sqlx or serde text in a client-facing 500; log it with `tracing` instead. A wire change must be
mirrored in all six clients, with a wire-corpus case. Docs that a change contradicts are updated
in the same change: `FEATURE_MATRIX.md`, `README.md`, `docs/ARCHITECTURE.md` and `CHANGELOG.md`.

**Commit trap.** Pre-commit clippy can run longer than 2 minutes, so commit with a long timeout.

**Shared files.** Read the current file before editing any file listed in the File Conflict Map.
An earlier phase may already have changed it.

---

## Phase 1 — Critical Security

No issues in this phase.

---

## Phase 2 — Blocking Architecture (sequential)

### [ARC-301] Unify the six PgListener loops; recover every listener from silent reconnects — card `01a24e3060e8`

**Files**
- `server/src/notify.rs`:
  - `run_schema_listener` at about 405-465 (plain `recv()` at 439)
  - `run_listener` at about 776 (op-feed)
  - `run_presence_listener` at about 883
  - The working template: `run_write_set_listener` at about 612-740 and `run_config_listener` at about 489-590
- `server/src/forward.rs`: `run_forward_listener` at about 695-760
- `server/src/util.rs:54-97`: `SchemaCache`, a moka builder at line 77 with no `time_to_live`
- `server/tests/listener_recovery_test.rs`
- `server/src/metrics/` for a per-channel reconnect counter, next to the existing `record_notify_write_set_reconnect`

**Steps**
1. In `notify.rs`, add a private driver whose loop body is the write-set listener's skeleton:

   ```rust
   async fn run_pg_listener<C, CFut, N, NFut>(
       pool: &PgPool, name: &'static str, channels: &[&str],
       own_instance_id: &str, metrics: &Metrics,
       mut on_connect: C,        // called with `reconnected: bool` after every successful LISTEN
       mut on_notification: N,   // called per notification
   ) where C: FnMut(bool) -> CFut, CFut: Future<Output = ()>, N: FnMut(PgNotification) -> NFut, NFut: Future<Output = ()>
   ```

   The driver does the following:
   - Calls `connect_with`, then `listen_all(channels)`. On failure it logs with `name`, sleeps a 2 s backoff, and retries.
   - Calls `listener.eager_reconnect(false)`.
   - When `ever_connected` is already true, increments the reconnect metric for `name`.
   - Awaits `on_connect(ever_connected)`, then sets `ever_connected = true`.
   - Under `#[cfg(any(test, feature = "test-support"))]`, calls `mark_listener_ready(own_instance_id, ch)` for each channel.
   - Runs the inner loop on `try_recv()`: `Ok(Some(n))` passes `n` to `on_notification`, and `Ok(None)` or `Err` breaks out to reconnect.
2. Port `run_write_set_listener` first. Its `on_connect(true)` is the existing `record_notify_write_set_reconnect` plus `refan_all_dbs`. Run `listener_recovery_test` to prove the driver behaves exactly like the old loop before porting anything else.
3. Port `run_config_listener` and keep its `CONFIG_CONNECTION_LOST` and `reload_with_retry` semantics. The ready marker must still fire at the same points the existing tests wait on.
4. Port `run_schema_listener`. Its `on_connect(true)` calls `schemas.invalidate_all()` on the moka cache. The next read reloads the schema, so this is cheap and covers every invalidation published during the gap.
5. Port `run_listener` (op-feed). Its `on_connect(true)` logs `tracing::warn!("op-feed listener reconnected; peer events published during the gap were not received")`. The feed is best-effort, so it does not replay.
6. Port `run_presence_listener` the same way, with a warn on reconnect.
7. Port `run_forward_listener` in `forward.rs`. Expose the driver as `pub(crate)` or move it to a shared module. Its `on_connect` does nothing, because the requester's `RTDB_FORWARD_TIMEOUT_MS` and takeover path already bound the loss. The forward channel then publishes readiness, which QA-109 needs.
8. In `util.rs`, add `.time_to_live(Duration::from_secs(300))` to the `SchemaCache` builder as defence in depth. A schema load is one indexed read, so the TTL costs little.
9. Delete the comment near `notify.rs:803` that says "`recv` resolves to `Err` on a connection failure". It is false under sqlx 0.9.
10. Add a test to `listener_recovery_test.rs` modelled on the write-set reconnect test at line 48, which uses `pg_terminate_backend`. Start two instances, cache the schema on B, terminate B's schema-listener backend, then push a schema change through A while B is disconnected. After B reconnects, assert that `schemas.get` on B returns the new schema within a deadline.

**Method**
- Each listener's behaviour after reconnect differs, and that difference is all that belongs in the callbacks. Keeping one skeleton means the next sqlx behaviour change gets fixed once.
- The write-set and config listeners already pass `listener_recovery_test`, which is why step 2 ports one of them first and uses it as the regression check.
- Pitfall: `mark_listener_ready` is test-only, so keep its `cfg`.
- Pitfall: `on_notification` borrows `pool`, `subs` and `schemas`. Clone the `Arc`s into the closure, or move the shared state into a struct.
- To enumerate every caller, run parsight `get_symbol_context` on `run_schema_listener`, `run_listener`, `run_presence_listener` and `run_forward_listener` (spawn sites in `state.rs` and `lib.rs`).

**Verify**
```bash
cargo nextest run -p rtdb-server --all-features --retries 0 --no-fail-fast -E 'test(/^listener_recovery_test::/) | test(/^multi_instance/)' > /tmp/nt.log 2>&1; echo rc=$?
grep -n "listener.recv()" server/src/notify.rs server/src/forward.rs   # expect no matches
make -C /Users/probello/Repos/par-rt-db checkall
```

### [ARC-302] Compile-fence `execute_txn` — card `01a24e3062ff`

**Files**: `server/src/txn/mod.rs:392` (`execute_txn_with_side`) and `:545` (`execute_txn`), `server/src/lib.rs:65`, `server/Cargo.toml` (the `test-support` feature, line 49), and 42 `server/tests/*.rs` files.

**Steps**
1. Change both functions to `pub(crate) async fn`.
2. In `txn/mod.rs`, add this block:

   ```rust
   #[cfg(any(test, feature = "test-support"))]
   pub mod test_support {
       pub use super::{execute_txn, execute_txn_with_side};
   }
   ```

   A `pub use` of a `pub(crate)` item does not compile. Instead, make the test-support functions thin `pub async fn` wrappers that forward their arguments.
3. In each test file, rewrite `use rtdb_server::txn::{…, execute_txn}` so that `execute_txn` comes from `rtdb_server::txn::test_support`. Leave `Step` and `Transaction` on `rtdb_server::txn`. Find the files with `grep -rln "execute_txn" server/tests`.
4. Confirm that integration tests already build with `--features test-support`. The Makefile `test` leg and nextest use `--all-features`.
5. Update CLAUDE.md's invariant line to say the compiler now enforces it, using the phrase "`pub(crate)`; tests reach it through `txn::test_support`".

**Method**: Code in `server/src` keeps calling it unchanged: the committer arms (`mutate`, `scheduled`, `workflow_advance`) and any non-arm callers. Run `grep -rn "execute_txn" server/src | grep -v "^server/src/txn/"` first. Only arms should remain; doc comments and `error.rs` mentions are fine. Pitfall: the `cli` and `rust-client` crates must not depend on the function. Grep both.

**Verify**
```bash
grep -rn "pub async fn execute_txn" server/src/txn/mod.rs   # only the test_support wrappers
cargo check -p rtdb-server --all-targets --all-features
make -C /Users/probello/Repos/par-rt-db checkall
```

### [ARC-307] Move the five top-level `spec_corpus_*.rs` into `spec_corpus/` — card `01a24e306505`

**Files**: `server/src/spec_corpus_{counter_ops,cursor_encoding,filter_operators,patch_semantics,search_modes}.rs`, `server/src/lib.rs:55-60`, `server/src/spec_corpus/mod.rs`, the five matching `server/src/bin/gen-spec-*.rs` files, Makefile comments, and the generated fixtures' `$comment` source paths.

**Steps**
1. Run `git mv server/src/spec_corpus_X.rs server/src/spec_corpus/X.rs` for each of the five.
2. Remove the five `pub mod spec_corpus_X;` lines from `lib.rs`. Add `pub mod X;` to `spec_corpus/mod.rs`.
3. Rewrite `crate::spec_corpus_X` and `rtdb_server::spec_corpus_X` to `…::spec_corpus::X` in the bins, tests and src. Find them with `grep -rn "spec_corpus_" server cli Makefile docs wire-corpus`.
4. Regenerate the fixtures with each generator's `make gen-spec-<name>` target. ARC-207 showed that the `$comment` source-path text changes when a file moves.

**Method**: This is a pure move, the same as ARC-207 (`e18f0b6`). The `gen-spec-*-check` legs catch any stale fixture comment, which is how you know you're done. No wire-corpus case is needed because behaviour does not change.

**Verify**
```bash
ls server/src/spec_corpus_*.rs 2>/dev/null | wc -l   # 0
make -C /Users/probello/Repos/par-rt-db gen-spec-counter-ops-check gen-spec-cursor-encoding-check gen-spec-filter-operators-check gen-spec-patch-semantics-check gen-spec-search-modes-check
make -C /Users/probello/Repos/par-rt-db checkall
```

---

## Phase 3a — Security

### [SEC-301] Re-authorize every subscription on the push path — card `01a24e306710`

**Files**
- `server/src/subs/mod.rs`: `SubEntry` at line 72 (`principal_ctx`, `live_host_principal`), the fan-out liveness pass at about 620-639, and `register`
- `server/src/subs/liveness.rs`: `host_token` at 20, `host_liveness` at 27, `apply_host_liveness` and `host_may_push` at about 70-83, `session_liveness` at about 85-150
- `server/src/ws.rs:557-580` (`authorize_op`) and the subscribe arm that calls `register`
- `server/src/auth/mod.rs:478-483` (`admin_bypass`) and `is_admin`
- `server/src/auth/session.rs:486-500` (`session_fan_out_alive`)
- `docs/ARCHITECTURE.md:876-879`
- Tests: `server/tests/ws_test.rs`, next to `revoked_admin_session_is_rejected_on_next_ws_op` at about line 1190

**Steps**
1. Rename `live_host_principal: Option<Principal>` to `live_principal: Option<Principal>` and populate it for every subscription, not only host-capability tokens. `register` already receives the live `Principal` from `ws.rs` (`bind_host_principal` is the existing path), so pass it through unconditionally. Also store `admin: bool` from `authorize_op`'s second return value.
2. Generalize `host_liveness` into `principal_liveness(entries, db, check)`:
   - Key: one per unique credential. For `Machine`, the key is `token_id`. For `User`, it is `session_hash` (or `user_id` plus `session_hash`), with an `admin`/`user` tag, because the same session can hold both kinds of subscription.
   - Check, called once per key:
     - Admin entries: `is_admin(pool, principal)`, then `session_still_valid`, then the expiry comparison that `authorize_op` uses (`expires_at < now_ms()`).
     - All other entries: `crate::auth::authorize(pool, &principal, db)`. That already covers the machine-token revocation, allowlist and anonymous-access rules.
   - Result mapping: `Ok` is `Live`; `UNAUTHORIZED`/`FORBIDDEN` is `Dead`; any other error is `Transient`. Use the classification `host_liveness` already applies.
3. In `fan_out_inner`, replace `host_liveness` and `apply_host_liveness` with `principal_liveness` and `apply_principal_liveness`, which drops entries marked `Dead`. Keep `host_may_push` semantics: host-capability entries push only when `Live`. Keep `session_liveness` as is (it is cheap and already tested) or fold it in; either way the per-key check must not run twice.
4. Keep the bound: one lookup per unique credential per batch, run with `buffer_unordered(FAN_OUT_CONCURRENCY)`. Never do one lookup per subscription.
5. Fix `docs/ARCHITECTURE.md:876-879`. The current claim is "no stale-auth window". Replace it with: revocation and expiry take effect on open subscriptions at the next fan-out batch for that database, with no per-op wait.
6. Add tests to `ws_test.rs`. Each test subscribes, triggers the loss of access, then writes a row through a second admin-key client and asserts that no `Update` frame for that query arrives within a bounded wait. Use the `subscription stops` helper pattern from the existing session fan-out liveness tests (search `ws_test.rs` for `fan_out` / `revoked`). Cases:
   - admin removed from `rtdb_auth.admins`
   - admin session revoked
   - admin session expired (backdate `expires_at` through the test helper the SEC-201 test uses)
   - unrestricted machine token revoked
   - user removed from the database allowlist
   - anonymous access disabled for an anonymous subscriber
7. Add a CHANGELOG `Security` line.

**Method**
- A push carries data without any new client frame, so per-op checks can never close this hole. Only a fan-out check can.
- Running `authorize` per credential reuses the single source of truth for database access, which avoids re-implementing allowlist logic.
- `Transient` must never drop a subscription. A Postgres blip must not sever healthy clients, matching `apply_host_liveness`.
- Pitfall: `PrincipalCtx` is forwarded between replicas with `#[serde(default)]` fields. Do not add fields to `PrincipalCtx` for this. The new state lives on `SubEntry`, which is never serialized.
- To find every construction site, run parsight `get_symbol_context` on `SubscriptionManager::register` and on `host_liveness`.

**Verify**
```bash
cargo nextest run -p rtdb-server --all-features --retries 0 --no-fail-fast -E 'test(/^ws_test::/) | test(/^host_auth_test::/) | test(/subs::/)' > /tmp/nt.log 2>&1; echo rc=$?
make -C /Users/probello/Repos/par-rt-db checkall
```

### [SEC-302] Per-row, table-scope and blob-owner checks on share-grant mint — card `01a24e30693e`

**Files**: `server/src/http_api/share.rs:234-291` (`mint_share_grant_handler`) and `:170-200` (`read_granted_doc`); `server/src/auth/mod.rs:578` (`authorize_table`); `server/src/http_api/storage.rs:315` (`enforce_blob_owner`, currently private); `server/src/storage.rs:745` (`get_meta`); `server/tests/share_grants_test.rs`.

**Steps**
1. After `authed(...)`, call `crate::auth::authorize_table(&principal.row_ctx(), &body.table)?`.
2. Replace the existence check. Read the row through the caller's own context instead of `read_granted_doc`'s bypass. Use the same `execute_query` point-read shape that `read_granted_doc` uses, but pass `&principal.row_ctx()`. If the row is not visible, return `RtDbError::not_found("unknown document")`, so a hidden row and a missing row look the same.
3. For `blob_id`, after the `resolve_db` check, add this and make `enforce_blob_owner` `pub(crate)`:

   ```rust
   let meta = storage::get_meta(&state.pool, &db, blob_id).await?.ok_or_else(|| RtDbError::not_found("unknown file"))?;
   enforce_blob_owner(&principal, &meta.owner_id)?;
   ```
4. Leave `read_granted_doc` and its bypass on the public `/share/{token}` serve path. There the grant is the authority.
5. Add tests to `share_grants_test.rs`:
   - User A cannot mint a grant on user B's row in an `ownerField` table: expect 404 and no grant row created.
   - A machine token with `tables:["public"]` cannot mint for another table: expect 403.
   - User A cannot mint a grant naming user B's blob: expect 403.
   - The owner can still mint for their own row and blob: expect 200.

**Method**: Minting a capability must require at least the access it confers. Reading through the caller's context reuses `ownerField`, `collaboratorsField` and `authorize` with no new rule code. Pitfall: an admin minting through the admin key, if any route allows that, should keep bypass behaviour. Check how `authed` treats the admin key before changing the read context.

**Verify**
```bash
cargo nextest run -p rtdb-server --all-features --retries 0 --no-fail-fast -E 'test(/^share_grants_test::/)' > /tmp/nt.log 2>&1; echo rc=$?
make -C /Users/probello/Repos/par-rt-db checkall
```

### [SEC-303] Blob-owner check on signed-URL mint — card `01a24e306b7e`

**Files**: `server/src/http_api/storage.rs:173-216` (`signed_url_handler`), `:315` (`enforce_blob_owner`); `server/tests/storage_signed_url_test.rs`.

**Steps**
1. Inside the existing non-admin branch, which already holds `principal`, keep the principal in an `Option<Principal>`.
2. After the `owner_db != db` check, when the caller was not admin, fetch the metadata and check ownership:

   ```rust
   if let Some(p) = &principal {
       let meta = storage::get_meta(&state.pool, &db, &id).await?.ok_or_else(|| RtDbError::not_found("unknown file"))?;
       enforce_blob_owner(p, &meta.owner_id)?;
   }
   ```
3. Add tests:
   - User B minting a signed URL for user A's blob returns 403.
   - The owner can still mint.
   - The admin key can still mint for any blob.

**Method**: This mirrors `serve_authed_handler` (`storage.rs:359-366`, SEC-118). Machine-owned (`machine:` prefix) and unowned blobs stay readable by the whole database, per `enforce_blob_owner`'s documented semantics.

**Verify**: `cargo nextest … -E 'test(/^storage_signed_url_test::/) | test(/^storage_test::/)'`, then `make checkall`.

### [SEC-304] Genericize forwarded-reply decode errors — card `01a24e306dc1` (depends on `01a247c1`)

**Files**: `server/src/committer/forwarding.rs:115-128`.

**Steps**
1. Wait until card `01a247c1` is done. It edits this file and `committer/mod.rs`.
2. Replace the `Err(err)` arm with:

   ```rust
   Err(err) => {
       tracing::error!(error = %err, ty = std::any::type_name::<T>(), "forwarded reply failed to decode");
       let _ = reply.send(Err(RtDbError::internal("forwarded reply failed to decode")));
   }
   ```
3. Check whether any test asserts on the old message text: `grep -rn "failed to decode" server/tests`.

**Method**: This matches the mutate arm at `committer/mod.rs:836-842` and the CLAUDE.md error invariant.

**Verify**: `grep -n 'format!("forwarded reply' server/src/committer/forwarding.rs` returns nothing, then `make checkall`.

### [SEC-305] v4/random blob ids — card `01a24e307005`

**Files**: `server/src/storage.rs:214,342` (`new_id()` calls), `server/src/util.rs:26-28`.

**Steps**
1. Add `pub fn new_random_id() -> String { uuid::Uuid::new_v4().to_string() }` to `util.rs`, or reuse `random_token()` if its alphabet passes the storage id validation.
2. Use it at the two blob-id mint sites in `storage.rs`. Leave every other `new_id()` caller on v7, because document ids benefit from time ordering.
3. Check that the storage id validator accepts v4. Find it with grep `fn validate_storage_id` or the `/storage/{id}` path parse.
4. Add a unit test asserting the version nibble is 4.

**Method**: The blob id is the sole credential on `GET /storage/{id}` when signed-URL mode is off. Existing v7 ids stay valid.

**Verify**: `cargo nextest … -E 'test(/^storage_test::/)'`, then `make checkall`.

### [SEC-306] Drop vulnerable `ws` from ts-client dev deps — card `01a24e30720b`

**Files**: `ts-client/package.json:56`, `bun.lock`.

**Steps**
1. `cd ts-client && bun update happy-dom` to the newest version that pulls in `ws` ≥ 8.23.0. If happy-dom pins an older `ws`, add an `overrides` entry `"ws": "^8.23.0"` instead.
2. Run `bun audit` and confirm GHSA-37g9-w4hg-h9qr is gone.

**Verify**: `make -C … ts-client-checkall` and `bun audit`, then `make checkall`.

### [SEC-307] 0600 backup downloads — card `01a24e307425`

**Files**: `cli/src/commands/backups.rs:37-40`.

**Steps**: Before `.open(path)`, add:

```rust
#[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; opts.mode(0o600); }
```

Add a unix-only unit test that downloads into a tempdir, or factor out an `open_private(path)` helper and test the helper.

**Verify**: `cargo nextest run -p rtdb-cli --all-features`, then `make checkall`.

---

## Phase 3b — Architecture (remaining)

### [ARC-303] Transport-neutral schedule/workflow guards and WS rate limiting — card `01a24e307658` (after SEC-301)

**Files**
- `server/src/ws.rs`: the doc comment at 584-587, and the arms `handle_schedule` (791), list schedules (828), start (865), cancel (905), signal (942), and list workflows (1009)
- `server/src/http_api/schedule.rs`: 45, 102, 162, 274, 331
- `server/src/http_api/workflow.rs`: 40, 73, 100, and the signal handler at about 125-160
- `server/src/scheduler.rs`, `server/src/workflows.rs`, `docs/ARCHITECTURE.md`

**Steps**
1. For each operation, write one function in `workflows.rs` or `scheduler.rs` that takes `(&AppState, &Principal, db, request)` and returns `Result<Response, RtDbError>`. The function holds the whole guard chain the HTTP handler runs today:
   - the read-only check
   - `check_owner_of`
   - the freeze check
   - `ensure_table_cached`
   - delivery mapping
   - the committer submit
2. The HTTP handlers become `authed`, then `check_http_rate_limits`, then the shared function, then JSON.
3. Make the same change in the WS arms: `authorize_op`, then `check_rate_limit` (the same per-op limiter `handle_mutate` uses), then the shared function, then the ack or error frame.
4. Update the `ws.rs:584-587` comment and add one line to ARCHITECTURE.md's transport section: schedule and workflow operations are RPM-limited on both transports. Presence stays exempt.
5. Add a test that a token over its RPM on WS gets `RATE_LIMITED` for `startWorkflow`, the same as over HTTP.

**Method**: Start from the HTTP guard chain, which is the stricter, tested one. Diff each WS arm against it before deleting the WS version, and record any difference in the commit message. Pitfall: the WS error frames for list operations reuse `StartWorkflowErr` (ARC-312), so keep the frame types unchanged. Run parsight `get_impact` on `handle_signal_workflow` (hotspot) first.

**Verify**: `cargo nextest … -E 'test(/^workflows_test::/) | test(/^ws_test::/) | test(/schedule/)'`, then `make checkall`.

### [ARC-305] `ChannelRegistry` and quiesce extraction — card `01a24e3078c4` (depends on `01a247c1`; run after QA-103)

**Files**: `server/src/committer/mod.rs`: the `Committers` struct at 273-312, quiesce at 555-656, `channel_for` at 937-1162, plus new `committer/registry.rs` and `committer/quiesce.rs`.

**Steps**
1. Re-read `mod.rs` after card `01a247c1` and QA-103 land. Line numbers will have moved.
2. Move the quiesce, barrier and unquiesce functions verbatim to `committer/quiesce.rs` as `impl Committers` blocks. Methods stay on `Committers`, so callers don't change.
3. Introduce `ChannelRegistry` to wrap the `HashMap<String, ChannelEntry>` and its lock. It has named methods for each state transition currently inlined in `channel_for`:
   - `lookup_live(db)`
   - `begin_drain(db)`
   - `spawn_owned(db, ctx)`
   - `spawn_shadow(db, ctx)`
   - `evict_if_same(db, &sender)`

   Move each invariant comment onto its method's doc comment.
4. Rewrite `channel_for` as a short sequence over those methods. Keep lock scopes byte-for-byte equivalent: no new await points while the lock is held.
5. Do not change behaviour. If an invariant turns out to be wrong, file it separately.

**Method**: This is a pure refactor, and the multi-instance stage tests are the regression net. Before moving any method, run parsight `get_impact` on `Committers::channel_for` and `Committers::submit`.

**Verify**: `cargo nextest … -E 'test(/^multi_instance/) | test(/committer/) | test(/quiesce/)'`, `wc -l server/src/committer/mod.rs` (expected well below 1,774), then `make checkall`.

### [ARC-304] Split server functions above cyclomatic 30 — card `01a24e307af1`

**Files**: `server/src/query/search.rs:184`, `server/src/webhook.rs:136`, `server/src/query/terminals.rs:264,1033`, `server/src/value_expr.rs:29`, `server/src/ddl.rs:722`.

**Steps**
1. `compile_search`: split by mode into `compile_search_fts`, `compile_search_trgm` and `compile_search_vector` (match the mode enum variants), plus shared helpers for the ranking and filter tail.
2. `is_blocked_ip`: split into `is_blocked_v4` and `is_blocked_v6`, plus a table of `(network, prefix)` ranges iterated with `contains`. Behaviour must stay identical. The SSRF tests are the net.
3. Split the others only if they are touched for another reason, and record which ones remain in the card note.

**Method**: Re-measure with parsight `audit_repository` section `most_complex_functions` after each split.

**Verify**: `cargo nextest … -E 'test(/search/) | test(/webhook/)'`, then `make checkall`. The wire-corpus `search` cases must stay green.

### [ARC-306] Decompose rust-client in-memory `query.rs` — card `01a24e307ce7`

**Files**: `rust-client/src/in_memory/query.rs` (2,798 LOC) becomes `rust-client/src/in_memory/query/`.

**Steps** (from ARC-202's closing plan)
1. `git mv query.rs query/mod.rs`.
2. Leaf-move the index-encoding block (about lines 1970-2184 at the time of ARC-202; re-locate it with parsight `list_symbols file_path=rust-client/src/in_memory/query.rs`) into `query/index_encoding.rs`. Commit.
3. Move the cursor and ranked pagination code into `query/pagination.rs`, search into `query/search.rs`, aggregate into `query/aggregate.rs`, and projection and lookups into `query/projection.rs`, leaving dispatch and scan in `mod.rs`.
4. `mod.rs` re-exports the 8-item public surface, so all 92 `run_query` call sites stay untouched.

**Method**: One pure-move commit per step, so the wire-corpus authoring rule needs no new cases. Use parsight `audit_repository section=decomposition file_path=rust-client/src/in_memory/query.rs` to confirm the cluster boundaries. It previously derived six clusters with modularity 0.56.

**Verify**: `make -C … rust-client-checkall`, the corpus runner, then `make checkall`.

### [ARC-308] Scheduler side-table guard — card `01a24e307f49`

**Files**: `server/src/scheduler.rs:235-258`, `server/src/ddl.rs:63-103`.

**Steps**: Add `SideTableGuard::Scheduler` and route the scheduler's ensure-table through `ddl::ensure_side_table(pool, SideTableGuard::Scheduler, db, || ensure_schedule_table(...))`, matching the other four guards. Delete the local `Mutex<HashSet<String>>`.

**Method**: The shared registry keys by guard, database and pool, and single-flights cold starts. The scheduler memo does neither.

**Verify**: `cargo nextest … -E 'test(/^scheduler/)'` (including `scheduler_lifecycle_test`), then `make checkall`.

### [ARC-309] Document the multi-instance connection budget — card `01a24e308183`

**Files**: `README.md` near 714, `deploy/README.md` (multi-instance section), and the `server/src/committer/lease.rs:59-72` doc comment.

**Steps**: Document that the Postgres connections per replica equal `RTDB_POOL_MAX_CONNECTIONS` + (databases this replica currently owns, one lease backend each) + listener connections (count them after ARC-301; six today). Advise setting Postgres `max_connections` to at least replicas × that sum. Note that the idle reclaimer releases the leases of idle databases, and label that as inferred unless you verify it in `committer/mod.rs:~1399`.

**Verify**: docs only. `make checkall` (markdown lint and links).

### [ARC-311] `checkall-ci` target — card `01a24e308396`

**Files**: `Makefile` near 712.

**Steps**: Add `checkall-ci: checkall` with a preceding comment: "CI-parity gate. On Darwin `checkall` runs every leg of the push-triggered jobs in `.github/workflows/ci.yml` (list them); the weekly coverage job is excluded by design." Add the target to `.PHONY`.

**Verify**: `make -n checkall-ci` shows the checkall chain, then `make checkall-ci`.

### [ARC-312] Dedicated `List*Err` frames — card `01a24e308579`

Defer this to the next `PROTOCOL_VERSION` bump. When one happens:
1. Add `ListWorkflowsErr` and `ListSchedulesErr` to `core/src/envelope.rs`.
2. Mirror them in the five non-Rust wire modules.
3. Add a wire-corpus case.
4. Keep the old frame for a deprecation window.

Do not do this on its own.

---

## Phase 3c — Code Quality

### [QA-103] Log quiesce rollback failures — card `01a24e30879c` (after card `01a247c1`)

**Files**: `server/src/committer/mod.rs:586,592,633,646`.

**Steps**: Replace each `let _ = clear_quiesce(...).await;` and `let _ = release_quiesce_lock(...).await;` with:

```rust
if let Err(e) = clear_quiesce(...).await {
    tracing::error!(db = %db, generation, error = %e, "quiesce rollback failed; database may remain quiesced");
}
```

Use the variables in scope at each site.

**Verify**: `grep -n "let _ = clear_quiesce\|let _ = release_quiesce_lock" server/src/committer/mod.rs` returns nothing, then `make checkall`.

### [QA-102] Re-fan instead of dropping write-set invalidations — card `01a24e3089e6` (after ARC-301)

**Files**: `server/src/notify.rs` (`publish_write_set` near 362, and the write-set `on_notification` from ARC-301, formerly about 692 and 717), `server/src/forward.rs` (`spool_broadcast`, `spool_load_broadcast`), `server/tests/listener_recovery_test.rs`.

**Steps**
1. Publish side: when `spool_broadcast` fails, log `tracing::warn!(db, error, "write-set spool failed; publishing db-only invalidation")` and `pg_notify` a compact inline payload, `{"db": "<db>", "all": true}`. Add an optional `all: bool` with `#[serde(default)]` to `WriteSetNotifyPayload` so older replicas ignore it.
2. Receive side:
   - When `spool_load_broadcast` returns `None`, the notification's database is unknown, so call `refan_all_dbs(&pool, &subs, &schemas)` instead of `continue`.
   - When the schema fetch fails for a known database, retry once after 200 ms, then call `subs.refan(pool, db, schema)` if the retry succeeds, and log otherwise.
   - When the payload has `all: true`, call `refan` for that database.
3. Add a test that injects a spool-load failure: delete the spool row before the receiver loads it, through the chaos/test-support hook if one exists, or by notifying an unknown uuid. Assert that a subscriber on replica B still receives the update within a deadline.

**Method**: This converges rather than replays, matching the ARC-205 contract. `refan` pushes only on an actual change, so a spurious refan is cheap. Note that `refan_all_dbs` is bounded by live subscriptions.

**Verify**: `cargo nextest … -E 'test(/^listener_recovery_test::/) | test(/^multi_instance/)'`, then `make checkall`.

### [QA-105] Kotlin/Swift best-effort send logging — card `01a24e308c24`

**Files**: `kotlin-client/src/main/kotlin/dev/parrtdb/ws/RtDbWsClient.kt` (`runCatching { send(...) }` at 212, 226-228, 279, 303, 347, 379, 383 and 497, and the `@Suppress("RETURN_VALUE_NOT_USED")` lines), `swift-client/Sources/ParRtDbClient/{ChangeFeed.swift:106,117, WsClient.swift:776, WsPresence.swift:144}`, plus `grep -rn "try? await transport.send" swift-client/Sources` for the remaining six.

**Steps**
1. Kotlin: add `private fun sendBestEffort(kind: String, frame: String)` that calls `runCatching { send(frame) }.onFailure { logger.log(System.Logger.Level.DEBUG, "best-effort $kind send failed", it) }`, using the client's existing logger if it has one. Replace every site and remove the now-unneeded `@Suppress` annotations.
2. Swift: add `func sendBestEffort(_ kind: String, _ frame: ...) async` that runs `do { try await transport.send(frame) } catch { logger.debug("best-effort \(kind) send failed: \(error)") }` with an `os.Logger(subsystem: "ParRtDbClient", category: "ws")`. Replace every site.

**Method**: This mirrors Go's `sendFrameBestEffort` (`go-client/wsclient/client.go:421-425`). Debug level keeps normal disconnect noise out of default logs.

**Verify**: `make -C … kotlin-client-checkall swift-client-checkall`, then `make checkall`. On a Swift toolchain drift, check the swift-toolchain memory note about SwiftFormat stripping `return`.

### [QA-106] Table-drive `host_policy::patch` — card `01a24e308ed0`

**Files**: `server/src/auth/host_policy.rs:193-267`, with tests in the same file and in `server/tests/host_auth_test.rs`.

**Steps**
1. Split the four target-state branches (`delivered`, `acked`, `expired`, `queued`) into `fn allow_<state>(previous: &Value, fields: &Map) -> bool`. Keep each function's `fields.len()` shape rule and its exact field-name set.
2. Keep the shared invariants (routing, field preservation, host check) in one guard function called before dispatch.
3. Dispatch with a `match` on the target state, or a `const TRANSITIONS: &[(&[&str], &str, &[&str])]` table where the shapes are uniform.
4. Do QA-110 in the same change: rename `MAX_CLAIM_ID_LEN` to `MAX_STAMP_LEN`.

**Method**: Behaviour-preserving. Run the existing tests before you change anything, to get a baseline. Request a security-focused review of the diff, because this is authorization policy.

**Verify**: `cargo nextest … -E 'test(/host_policy::tests::/) | test(/^host_auth_test::/)'`, then `make checkall`.

### [QA-107] Decompose `handle_workflow_advance` — card `01a24e30911b`

**Files**: `server/src/committer/arms/workflow_advance.rs:18`.

**Steps**
1. Add `enum Flow { Continue, Return }`.
2. Extract `async fn advance_signal_step(...) -> Result<Flow, RtDbError>`, covering the `awaitSignal` delivered, first-arrival and expired branches, and `async fn advance_txn_step(...) -> Result<Flow, RtDbError>`, covering txn steps plus retry and terminal handling.
3. Extract `fn next_gate(now: i64, delay_ms: u64) -> i64` for the duplicated u64-to-i64 clamp at about 121 and in the timeout gate, and unit-test its saturation.
4. The loop body becomes the cancel check, a match on step kind, and the `Flow` handling.

**Method**: The `execute_txn_with_side` call stays in this arm, which preserves the single-writer invariant. Run parsight `audit_repository section=cyclomatic_complexity target=handle_workflow_advance` before and after.

**Verify**: `cargo nextest … -E 'test(/^workflows_test::/) | test(/workflow/)'`, then `make checkall`.

### [QA-109] Readiness waits instead of sleeps — card `01a24e3093c9` (after ARC-301 and ARC-302)

**Files**: `server/tests/multi_instance_stage4_test.rs:228,651,846`.

**Steps**
1. At line 651, replace the 200 ms sleep with `assert!(notify::wait_listener_ready(&instance_id, WRITE_FORWARD_CHANNEL, Duration::from_secs(10)).await)` for both replicas. Use the forward channel constant from `forward.rs`. ARC-301 makes it publish readiness.
2. At line 228, after `kill(A)`, poll `SELECT pg_try_advisory_lock($1)` on a side connection every 25 ms until it returns true or a 10 s deadline passes, then release it.
3. At line 846, identify what the 50 ms sleep waits for and replace it with the matching readiness or poll.

**Verify**: Run the file 5 times with `cargo nextest … -E 'test(/^multi_instance_stage4_test::/)'`. All runs must pass. Then `make checkall`.

### [QA-110] Rename `MAX_CLAIM_ID_LEN` — card `01a24e3095b1`

Done inside QA-106. If QA-106 is deferred, rename the constant (`auth/host_policy.rs:191,242`) to `MAX_STAMP_LEN`, update its doc comment to say it caps both the claim id and `ack_note`, and run `make checkall`.

### [QA-111] Remove the remaining `useAsync` biome-ignores — card `01a24e309881`

**Files**: `dashboard/src/pages/{SubscriptionsPage,SlowQueriesPage,MigratePage,DocumentHistoryPanel}.tsx`, `dashboard/src/lib/useAsync*`.

**Steps**: Add `useAsyncWith(fn, deps)` (or extend `useAsync`) so it takes the dependency array explicitly and memoizes `fn` with `useCallback` internally, which satisfies `useExhaustiveDependencies`. Migrate the four pages and delete their `biome-ignore` lines.

**Verify**: `grep -rn "biome-ignore" dashboard/src/pages | grep -c useAsync` returns 0, then `make -C … dashboard-checkall`. Click through the four pages in `make dev` via agentchrome to confirm their data still loads.

### [QA-112] Document weekly-only engine floors — card `01a24e309c5d`

**Files**: `docs/coverage-floors.md`.

**Steps**: Add a "Where floors are enforced" section:
- The floors run in `make coverage-*` (locally) and in the scheduled `coverage-weekly` CI job (`ci.yml:518`; that job skips the Rust, Kotlin and Swift floors).
- They are never in `checkall`. This follows the standing "CI must stay lean" decision (ENH-054).
- Run `make coverage-fast` locally before merging engine changes.

**Verify**: docs only. `make checkall`.

### [QA-113] Comment the pre-validated Go parse discards — card `01a24e309ed9`

**Files**: `go-client/inmemory/field_guard.go:50`, `go-client/inmemory/schema.go:684`, `go-client/wire/tagged.go:68`.

**Steps**: Add one comment above each `_` discard, stating which earlier validation guarantees success. Example: "`n` is a `wire.Number` validated at decode; ParseFloat cannot fail."

**Verify**: `make -C … go-client-checkall`.

### [QA-114] Kotlin smart-cast instead of `!!` — card `01a24e30a0d6`

**Files**: `kotlin-client/src/main/kotlin/dev/parrtdb/inmemory/Filter.kt:266,268`, `Schema.kt:20`.

**Steps**: Bind the checked value to a local `val x = ...`, null-check the local, and let the compiler smart-cast, or use `?.let { }`.

**Verify**: `make -C … kotlin-client-checkall`.

---

## Phase 3d — Documentation

### [DOC-101] CHANGELOG backfill — card `01a24e30a31a`

**Files**: `CHANGELOG.md` (`[Unreleased]`, line 16).

**Steps**
1. Read `git show --stat 3bf06d7 8967400 91db350 d207a6b` and each commit message.
2. **Added**:
   - the `schemaRead` machine-token grant
   - `POST /auth/session/verify`, an unauthenticated route: say what it returns
   - the additive `AuthedUser.sessionId` wire field
   - the committer watchdog (`degraded_reason` on `/healthz`, the `rtdb_committer_degraded` metric)
   - the pool-stall watchdog (`pool_stalled`, `degraded_reasons`, `pool_probe_wait_us`, the `rtdb_pool_stalled*` metrics, and Postgres checkpoint tuning in compose)

   Cross-reference the FEATURE_MATRIX rows where they exist.
3. **Security**: `cookie 0.18.3` (RUSTSEC-2026-0594) and `url 2.5.9` (RUSTSEC-2026-0592).
4. **Changed or Breaking**: croner 4 → 5.0.1.
   - Check the croner 5 changelog, or write a scratch test that parses a few weekday and month-name specs that croner 4 accepted, such as `0 0 * * MON-FRI`, `0 0 * JAN *` and `0 0 * * mon`. File the entry under Breaking if any is rejected, and name the rejected forms.
5. Add any audit-2026-12-06 fixes that have already landed by the time this runs: SEC-301, SEC-302 and SEC-303 under Security.

**Verify**: `grep -nE "schemaRead|session/verify|RUSTSEC-2026-0594|RUSTSEC-2026-0592|pool_stalled|croner" CHANGELOG.md` must find every item, then `make checkall`.

### [DOC-102] Source-path sweep — card `01a24e30a570` (after ARC-307)

**Files**: `CLAUDE.md:40,41`; `docs/ARCHITECTURE.md:56,118,347,513-514,716,936,963,1020,1123`; `wire-corpus/README.md:476`; `server/README.md:74,306`; `deploy/README.md:404`; `python-client/README.md:154`; and the per-row notes in `FEATURE_MATRIX.md` (53, 89, 95, 152 and others).

**Steps**
1. Enumerate the stale references with
   `grep -rnE '\b(http_api|txn|subs|presence|db|schema|query|committer|admin|auth|spec_corpus|config|metrics)\.rs\b' --include=*.md . | grep -v -e '^./AUDIT' -e '^./docs/fable/' -e '^./docs/opus/' -e '^./docs/superpowers/' -e '/node_modules/'`.
2. For each hit, write the directory (`server/src/txn/`), or the exact file where a symbol is named. Known targets:
   - `serve_bytes` is in `http_api/storage.rs:371`
   - `validate_computed` is in `schema/computed.rs:114`
   - `cmp_binds` is in `subs/read_set.rs:171`
   - `MAX_STEPS` is in `txn/mod.rs:43`
   - `spec_corpus` paths go to `server/src/spec_corpus/` (after ARC-307)
3. FEATURE_MATRIX: update the notes. If any note is a historical "as shipped" record, add one sentence at the top of the file saying that pre-split paths in historical notes are as-shipped, and leave those notes alone.
4. Run parsight `doc_links mode=broken repository_id=par-rt-db`. No non-AUDIT hit may remain.

**Verify**: Re-run the grep in step 1. Only intentional historical hits may remain, and list them in the card note. Then `make checkall`.

### [DOC-103] Drop error-code counts — card `01a24e30a7a4`

Edit `go-client/README.md:35` ("thirteen `ErrorCode` constants") and `swift-client/README.md:509` ("all ten `ErrorCode` cases") to "every `ErrorCode` in `wire-corpus/error-codes.json`". **Verify**: `grep -nE "(ten|thirteen|fourteen) .?ErrorCode" */README.md` returns nothing.

### [DOC-104] `retryAfter` docs — card `01a24e30a9db`

1. In `rust-client/README.md:429-434`, add `retry_after: Option<u32>` to the `RtDbError` description: "set on `RATE_LIMITED` only; seconds to wait".
2. In `ts-client/src/errors.ts:23-24`, delete the claim that `QUOTA_EXCEEDED` carries `retryAfter`. Only `RATE_LIMITED` does (`server/src/error.rs:107-111`).
3. In `ts-client/README.md`, add an "Errors" section modelled on `python-client/README.md:580`: the `RtDbError` class, the `code` values, `retryAfter` on `RATE_LIMITED`, and an `instanceof` example.

**Verify**: `make -C … ts-client-checkall`. The typedoc leg covers errors.ts. If a new type is exported, re-export it from `src/index.ts`.

### [DOC-105] CLAUDE.md fixes — card `01a24e30ac05`

1. At `CLAUDE.md:22`, change `par-rt-db-clientkt` to `dev.parrtdb:par-rt-db-kotlin-client`.
2. In the CLAUDE.md "File storage" bullet, replace "`GET /storage/{id}` is the one unauthenticated route" with "unauthenticated routes: `GET /storage/{id}`, `GET /share/{token}` and `GET /share/{token}/signed-url` (flag-gated), `POST /auth/session/verify`, plus the OAuth begin/callback and health routes". Verify the set against the router (`server/src/http_api/mod.rs`, `auth/` routes) before writing it, and if ENH-059 has landed, point at its allowlist instead.

**Verify**: re-read the router; `make checkall`.

### [DOC-106] Kotlin version references — card `01a24e30ae50`

Replace the "Kotlin 2.4.21" and "Kotlin 2.4" strings in `kotlin-client/README.md:211` and `README.md:117,2010` with "Kotlin 2.x (exact pin in `kotlin-client/build.gradle.kts`)". **Verify**: `grep -rn "Kotlin 2\.4" README.md kotlin-client/README.md` returns nothing.

### [DOC-107] ARCHITECTURE hot-config and lease paragraphs — card `01a24e30b028`

1. At `docs/ARCHITECTURE.md:1352-1355`, list all ten `HotConfig` fields. Read them from `server/src/config/hot.rs` rather than copying the README. Replace the `lib.rs` reference with `config/hot.rs` (definition) and `state.rs` (construction).
2. At `:567-569`, rewrite: the lease pool is `max_connections(1)` with `min_connections(0)`, and the reason is given at `committer/lease.rs:47-52,64`. The committer's pollers run on the main pool (`committer/mod.rs:1020-1027`), not on the lease pool.

**Verify**: Re-read the cited lines in the code. `make checkall`.

### [DOC-108] Watchdogs section and layout table — card `01a24e30b22c`

1. In `docs/ARCHITECTURE.md`, add a "Degradation watchdogs" section under performance characteristics. Read `server/src/watchdog.rs`, `server/src/pool_watch.rs` and `server/src/health.rs:40-70`. Cover:
   - the committer queue-wait rule and the pool-probe rule
   - that both only detect, with no shedding
   - that a probe holds at most one pool slot
   - that `/healthz` stays 200 while degraded, and why
   - the metric names

   Link to `deploy/README.md` Monitoring and `docs/FLAP_CAPTURE.md`.
2. In `server/README.md:104-140`, add rows for `watchdog.rs`, `pool_watch.rs`, `state.rs`, `bulk/`, `ws_feed.rs`, `schema_gate.rs` and `openapi.rs`, with one line each from their `//!` docs. Change row 109 to `committer/arms/workflow_advance.rs`. Check that every row's path exists: `ls` each one.

**Verify**: For each path in the server/README table, `test -e server/src/<path>`. `make checkall`.

### [DOC-109] Public-item docs — card `01a24e30b4f5`

1. Server: add `///` docs to `error::ErrorCode` and each of its variants, to every public function in `db/quiesce.rs`, and to `util::{now_ms,new_id,sha256_hex}`, `query::execute_query` and `config::Config`. Then measure the rest with parsight `list_symbols repository_id=par-rt-db visibility=public documented=false scope_path=server`.
   - If the residue is small, add `#![warn(missing_docs)]` to `server/src/lib.rs` and fix the remainder. The clippy leg runs `-D warnings`, so this becomes a hard gate.
   - Otherwise, put the lint on documented modules only and note it in the card.
2. Kotlin: KDoc every public `fun` in `kotlin-client/src/main/kotlin/dev/parrtdb/admin/AdminClient.kt`. One line each, plus `@throws` where the function maps `RtDbError`.
3. Go: in `go-client/wire/mutation.go:4`, change "Step (17 variants)" to "Step (one type per DSL op)". Leave the exported-type docs for a separate pass, unless golint (`go vet`) flags them.

**Verify**: `make checkall`. The server lint leg proves the lint is satisfied.

### [DOC-110] Docs index — card `01a24e30b85e`

Add `FLAP_CAPTURE.md` and `coverage-floors.md` under "Project guides" in `docs/README.md`. Add a line saying `docs/fable/` and `docs/opus/` hold audit-era implementation plans that are historical once their cards close. Link `coverage-floors.md` from CONTRIBUTING's testing section. **Verify**: parsight `doc_links mode=list` shows inbound links for both files.

### [DOC-111] `/healthz` README row — card `01a24e30ba7f`

Update `README.md:265` to list `degraded_reason`, `degraded_reasons`, `pool_probe_wait_us`, `committer_queue_wait_p99_us` and `committer_queue_depth`. Add: "a watchdog trip sets `degraded_reason` while `status` stays `ok` and HTTP stays 200; only a Postgres outage returns 503". Link to the deploy/README Monitoring section. Fix the "INWARIANT" typo at `server/src/health.rs:52`. **Verify**: compare against the `HealthResponse` struct fields in `health.rs`.

### [DOC-112] Go README fence language — card `01a24e30bc45`

Change the bare fence at `go-client/README.md:47` to ` ```bash `. **Verify**: `awk '/^```$/{c++} END{print c}'`. The count of bare opening fences should drop by one. Every bare fence that remains must be a closing fence.

### [DOC-113] Go/Kotlin API reference note — card `01a24e30be6d`

Add one line to the "API reference" section of `go-client/README.md` (pkg.go.dev once a module version is tagged; until then, `go doc ./...`) and to `kotlin-client/README.md` (no generated reference yet; KDoc in source). Optional: a Dokka task in `docs-api`, filed separately if wanted.

---

## Phase 4 — Verification

After every phase-3 agent has finished:

```bash
make -C /Users/probello/Repos/par-rt-db checkall > /tmp/gate.log 2>&1; echo GATE_EXIT=$?; tail -30 /tmp/gate.log
```

Close each card only after its **Verify** commands pass and the full gate is green. Report the outcome for each criterion.
