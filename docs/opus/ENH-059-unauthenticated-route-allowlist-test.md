# ENH-059 — Unauthenticated-route allowlist test

> Source: 2026-12-06 `/opus-audit`. Card tags `enhancement`, `audit-2026-12-06`.
> Root-causes the class behind SEC-302/SEC-303 and DOC-105. The set of routes reachable without
> credentials grew (`/share/{token}`, `/share/{token}/signed-url`, `/auth/session/verify`) while
> CLAUDE.md still said `GET /storage/{id}` was "the one unauthenticated route", and no test
> pinned the set.

## Goal

Pin, in one executable list, every route that answers a credential-less request with anything
other than 401/403. A new route that is accidentally public, or a route whose auth regresses,
fails `make checkall`. A deliberately public route needs an allowlist edit, which a reviewer can
see.

## Current-state context

- `server/tests/openapi_drift.rs` already recovers every registered route by scanning
  `server/src/**/*.rs` for `.route("…")` literals (about 120 sites). Its `scan_route_paths` and
  `collect_rs_files` helpers are reusable: hoist them into `server/tests/common/` rather than
  copying them.
- The router is built by `server/src/lib.rs:621 build_router(state)`. The integration test
  harness starts servers with a fresh test DB; follow an existing route test (`ws_test.rs`,
  `share_grants_test.rs`) for the harness call.
- Known public routes at HEAD (verify each one while building the list):
  - `GET /healthz`
  - `GET /storage/{id}`
  - `GET /share/{token}` and `GET /share/{token}/signed-url` (flag-gated)
  - `POST /auth/session/verify`
  - the OAuth begin and callback routes under `/auth/`
  - `GET /openapi.json`, if public
  - the static dashboard fallback
  - `/sync` (it upgrades and then authenticates in-band, so it closes with the auth close code
    rather than returning 401)
- Some routes have their own 404/400 paths, which can fire before auth on a bogus id. The test
  must classify "returns 401/403" as protected and "anything else" as public, and use realistic
  path params so that a 404 means "auth passed and the row was missing".

## Implementation steps

1. Move `collect_rs_files` and `scan_route_paths` from `openapi_drift.rs` into
   `server/tests/common/routes.rs`, and re-import them in `openapi_drift.rs`. This is a pure move.
2. Also scan each route's method chain (`get(`, `post(`, `patch(`, `delete(`, `put(`), or
   simpler, call every route with each method the OpenAPI document lists for that path. Read
   them from `GET /openapi.json` in the test, which is already gated to match the router.
3. Create `server/tests/unauthenticated_routes_test.rs` (add `mod unauthenticated_routes_test;`
   to `server/tests/main.rs`):
   1. Start a test server with `RTDB_SHARE_GRANTS_ENABLED=true`, anonymous access off, and no
      credentials on the client. Enable every flag-gated route so the test covers it.
   2. For every `(method, path)` pair, substitute path params with syntactically valid values:
      `{db}` becomes the test db name, `{id}` a fresh uuid, `{token}` a random 43-char token,
      `{provider}` `github`, `{token_hash}` 64 hex characters. Send a request with an empty JSON
      body where the method has one.
   3. Classify each response: 401 or 403 is protected. Anything else is public. For `/sync`, a
      WS close with the auth close code is protected.
   4. Compare the public set to `const PUBLIC_ROUTES: &[(&str, &str, &str)]`, where each entry is
      `(method, path, why)` and `why` is a one-line justification. Assert set equality in both
      directions, printing the difference.
   5. Add a sanity guard: fail if fewer than 100 route-method pairs were exercised, so an empty
      scan cannot go green.
4. Seed `PUBLIC_ROUTES` from the first run. Review each entry by reading its handler before
   accepting it, and record the reason for each.
5. Replace the CLAUDE.md storage bullet's "one unauthenticated route" wording with a pointer to
   `server/tests/unauthenticated_routes_test.rs::PUBLIC_ROUTES` (DOC-105), and mention it in
   `docs/ARCHITECTURE.md`'s auth section.

## Files to touch

- `server/tests/common/routes.rs` (new), `server/tests/common/mod.rs`
- `server/tests/openapi_drift.rs` (imports only)
- `server/tests/unauthenticated_routes_test.rs` (new), `server/tests/main.rs`
- `CLAUDE.md`, `docs/ARCHITECTURE.md`

## Verify

1. `cargo nextest run -p rtdb-server --all-features --retries 0 --no-fail-fast -E 'test(/^unauthenticated_routes_test::/) | test(/^openapi_drift::/)'` exits 0.
2. A negative control: temporarily drop the `authed(...)` call from one handler, e.g.
   `GET /api/db/{db}/query`, in a scratch tree. The test must fail and name that route. Revert.
3. The test's sanity guard reports at least 100 exercised route-method pairs (print the count).
4. Every `PUBLIC_ROUTES` entry has a non-empty `why`.
5. `make checkall` is green.

## Rollback

Test-only. Delete the test file and its `mod` line. The helper hoist in `openapi_drift.rs` can
stay.
