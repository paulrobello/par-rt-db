# ENH-058 — Listener health on `/healthz` and Prometheus

> Source: 2026-12-06 `/opus-audit`. Card tags `enhancement`, `audit-2026-12-06`.
> Depends on ARC-301, which gives every LISTEN loop one shared driver.

## Goal

Make multi-instance LISTEN coherence observable. Today a replica whose schema, op-feed,
presence or forward listener is disconnected, or is reconnecting in a loop, looks healthy, and
only the write-set listener counts its reconnects. After this change, an operator or the
par-obs prober can see each listener's connected state and reconnect count, and `/healthz`
names a degraded reason when a listener has been down past a threshold.

## Current-state context

- `server/src/notify.rs` runs the write-set, config, schema, op-feed and presence listeners.
  `server/src/forward.rs` runs the forward listener. After ARC-301, all of them share
  `run_pg_listener(name, channels, …)`.
- `server/src/health.rs:40-70` `HealthResponse` already has the additive `degraded_reason` and
  `degraded_reasons` fields, with the documented rule that new reasons arrive as new values and
  the body is never reshaped. HTTP status is bound to `postgres` only, so the response stays 200
  while degraded.
- The watchdog pattern to mirror is `server/src/watchdog.rs` / `server/src/pool_watch.rs`:
  detection only, a sustained-threshold rule, a gauge, and a reason string.
- Metrics live in `server/src/metrics/`. `record_notify_write_set_reconnect` and its
  Prometheus rendering in `snapshot.rs` are the template.
- Listeners run only when `RTDB_MULTI_INSTANCE=true`. Production is single-instance, so in
  single-instance mode the new surface must be absent or neutral.

## Implementation steps

1. In the shared driver from ARC-301, keep a `ListenerHealth` registry on `AppState` (an
   `Arc<DashMap<&'static str, ListenerState>>`, or a `Mutex<HashMap>`):
   - `connected: bool`
   - `since_ms: i64` (the last state change)
   - `reconnects: u64`

   The driver sets `connected = true` after a successful `listen_all`, sets it to false when
   `try_recv` yields `Ok(None)` or `Err`, and increments `reconnects` when it reconnects.
2. Add metrics:
   - `rtdb_listener_connected{listener="schema"} 0|1`
   - `rtdb_listener_reconnects_total{listener="..."}`

   Keep `rtdb_notify_write_set_reconnects_total` as an alias for one release, documented as
   deprecated, so existing dashboards keep working.
3. Add a health rule in `pool_watch.rs` style, in a new `server/src/listener_watch.rs` or inside
   `health.rs`: a listener disconnected for longer than `RTDB_LISTENER_DOWN_DEGRADED_MS`
   (default 30000) adds the reason `listener_disconnected` to `degraded_reasons`. Add the env var
   to `server/src/config/`, to `.env.example` with a comment, and to `docker-compose.yml`'s
   environment block. Without all three, `env-drift-check` fails.
4. Add an optional `listeners` field to `HealthResponse`:
   `#[serde(skip_serializing_if = "Option::is_none")] pub listeners: Option<BTreeMap<String, ListenerHealthView>>`,
   populated only when multi-instance is on, so the single-instance body is byte-identical.
   This is an additive wire change. `/healthz` is not a client SDK surface, so check whether
   any client models `HealthResponse` (`grep -rn "degraded_reasons" */src`) and mirror the
   field where one does. Never let a client reject an unknown field. The python admin models
   use `extra=forbid` (see memory), so mirror there if it parses healthz.
5. Docs:
   - README `/healthz` row: the new field and reason;
   - `deploy/README.md` Monitoring: an alert on `rtdb_listener_connected == 0 for 1m`;
   - ARCHITECTURE "Degradation watchdogs" section (DOC-108);
   - CHANGELOG Added;
   - FEATURE_MATRIX row if there is an observability row.
6. Tests:
   - a unit test of the threshold rule using a fake clock;
   - an integration test in `listener_recovery_test.rs` that terminates the schema listener's
     backend, then asserts `rtdb_listener_reconnects_total{listener="schema"}` increments, and
     that `/healthz` lists `listeners.schema.connected == true` again after recovery.

## Files to touch

- `server/src/notify.rs` (driver), `server/src/forward.rs`
- `server/src/state.rs` (registry on `AppState`)
- `server/src/metrics/*` (gauges and render)
- `server/src/health.rs`, new `server/src/listener_watch.rs`
- `server/src/config/mod.rs`, `.env.example`, `docker-compose.yml`
- `README.md`, `deploy/README.md`, `docs/ARCHITECTURE.md`, `CHANGELOG.md`
- `server/tests/listener_recovery_test.rs`
- Any client that parses `/healthz` (check python `admin_models.py`)

## Verify

1. `cargo nextest run -p rtdb-server --all-features --retries 0 --no-fail-fast -E 'test(/^listener_recovery_test::/) | test(/health/) | test(/listener_watch/)'` exits 0.
2. With single-instance defaults, a `/healthz` body captured before and after the change is
   byte-identical apart from timestamps. Capture it with `curl -s :8300/healthz` against a local
   server (`run-server-locally-for-live-client-tests` memory recipe).
3. With `RTDB_MULTI_INSTANCE=true` locally, `curl -s -H "Authorization: Bearer $ADMIN" :8300/metrics | grep rtdb_listener_`
   shows six `connected 1` gauges.
4. `make checkall` is green, including `env-drift-check`.

## Rollback

The change is additive. Revert the commit. The health body returns to its prior shape because
the field was optional, and dashboards keyed on the deprecated alias keep working.
