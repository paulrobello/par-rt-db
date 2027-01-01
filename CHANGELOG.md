# Changelog

All notable changes to par-rt-db will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
All packages version in lockstep (see [`docs/RELEASING.md`](docs/RELEASING.md)):
one version for the whole protocol surface. `swift-client`
carries no manifest version — the repo's release tag is its version.

Feature entries cross-reference the rows in
[`FEATURE_MATRIX.md`](FEATURE_MATRIX.md), which is the authoritative parity
contract against Convex. Unless a path says otherwise, bare `.rs` file
references in server entries are relative to `server/src/`.

## [Unreleased]

### Upgrade notes

- **Upgrade all replicas together.** An older owner cannot decode the forwarded bulk delete, and an older replica skips the parts of a large presence snapshot.
- **OAuth logins in flight across the upgrade answer `expired`** and must be started again.
- **Idle connections are now closed.** Keep a proxy's or client's idle connection pool below 120 s.
- **A live query that starts to fail now ends with `subscribeErr`**, so the app has to subscribe again.
- **Check schemas and queries against the new refusals** under Changed: `softDelete` removal, an index `where` that names an undeclared field, very large filters, a push whose `authorize` rule cannot compile against its field types, and `eq` on `any` and `union` fields.
- **A read-only machine token can no longer mint or revoke share grants** (`403 FORBIDDEN`).
- **More refusals from this release's later fixes**: an upload `Content-Type` over 1024 bytes, a new partial index whose `where` does not fit its fields, a push that only changes indexes when it would stop an `authorize` rule from compiling, a `changeType` `default` on a computed field, a `changeType` of a computed field whose derived value does not fit the new type, and a legacy `evalExpr` that leaves a value outside the declared type. A search index without `language` now queries in `english` whatever the cluster default is.
- **Breaking, webhook deliveries ignore proxy variables.** A host that reaches the internet only through `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY` stops delivering webhooks.
- **The first boot changes the auth tables** (bootstrap version 14): `rtdb_auth.forward_queue.payload` becomes `json`, and two indexes are added.
- **Abandoned anonymous users are now removed**, 30 days after their sessions expire. The first sweep runs about a minute after boot, so merge any guest you still want whose session expired more than 30 days ago with `POST /admin/merge-users` BEFORE the upgrade. The route answers `404` for a removed guest, and the guest's documents and files stay under the old owner id.
- **More refusals and changed shapes from the last fixes**: a `subscribe` can be refused with `OVERLOADED` once the live results of every connection together reach 128 MiB, a lock wait over 30 s answers `409 CONFLICT`, `_searchSnippet` escapes document text as HTML, the bundled clients refuse a presence state ttl that is not a positive integer, and a replica needs up to 8 Postgres connections beyond its pool limit, an HTTP answer whose client accepts no byte for 60 s is cut off, as blob downloads already were, and behind `RTDB_TRUSTED_PROXY=true` a proxy that appends `ip:port` or `unknown` to `X-Forwarded-For` now keys per-IP limits on the proxy address.

### Added

- **Go optimistic layer**: `Layer.Value` reads the overlaid result, which there was no way to read before.

### Changed

- **Breaking, `any` and `union` fields**: `eq`, `neq` and `in` compare by JSON kind, so `eq "5"` no longer finds the number 5. A partial index created earlier keeps its old predicate until it is dropped and pushed again.
- **Breaking, `softDelete` removal** (push, import or restore) is refused with `SCHEMA_VIOLATION` while the table holds deleted rows, which would otherwise become visible again.
- **New limits**: an index `where` may name only declared fields, refused at push. A filter holds at most 60000 values in total and answers `BAD_REQUEST` above that; one with more than about 65535 values used to answer a retryable `OVERLOADED`. `hybridSearch` query text follows the `search` rules (at most 4096 bytes, no NUL).
- **Over-wide indexes answer `SCHEMA_VIOLATION`** naming the index and the limit instead of a 500: a vector index takes at most 2000 dimensions, a non-unique btree index 31 fields, and a unique btree or `trgm` search index 32. A table with more than 1600 Postgres columns is refused the same way, naming the table, the count and the limit: the columns are the four fixed ones, one per indexed field, one per search or vector index, and `deleted_at` on a `softDelete` table. The in-memory engines of all six clients refuse the same table. Such a push always failed.
- **HTTP request timeouts**: a request head must arrive within 120 s, which also closes a keep-alive connection idle that long, and a request body may pause at most 90 s between chunks.
- **A write transaction is bounded at 75 s**, and at 30 s idle in transaction. A write whose commit outcome is unknown answers `OVERLOADED`; retry it with the same `idempotencyKey`.
- **Breaking, a live query that starts to fail** ends with `subscribeErr` instead of keeping its last result, so the app has to subscribe again.
- **`import-db` receives the whole body before it alters or locks a table**, and answers `409 CONFLICT` if the schema changed or documents were written meanwhile.
- **Breaking, a TTL default on an `int64` field** is stored and returned as a decimal string where it was a number, including rows that a schema push repairs. A very large `ttl.defaultDurationMs` saturates.
- **Breaking, `count` with a vector index in `index`** answered 200 and is now `BAD_REQUEST`, as is every other query that names a vector index there.
- **Clients retry a subscription refused with `RATE_LIMITED`, `INTERNAL` or `OVERLOADED`**; any other code ends it. A reply a client cannot decode fails its call, subscription or feed with `INTERNAL` instead of hanging.
- **Admin clients expose the counters and stage timings the server already sends** in `GET /admin/metrics` and `GET /admin/slow-queries`. The Kotlin constructors changed, so recompile callers.
- **Breaking, read-only tokens** are refused `POST` and `DELETE` on share grants with `403 FORBIDDEN`.
- **New limits**: an upload whose `Content-Type` is longer than 1024 bytes is `400 BAD_REQUEST` on both upload routes.
- **Breaking, more push refusals**: a new partial index whose `where` does not fit its field types or is too large for Postgres to store, and a push that only changes indexes when that would stop an `authorize` rule from compiling, are each `400 BAD_REQUEST`.
- **A search index without `language` searches and builds snippets in `english`**, as its column is built, instead of the cluster's `default_text_search_config`.
- **Breaking, more migrate refusals**: a `changeType` `default` on a computed field is `400` (without one the field is derived again from its expression, and `400` when a value does not fit the new type), and a legacy raw-SQL `evalExpr` that leaves a value breaking the declared type or a constraint is `422 SCHEMA_VIOLATION` and rolls back.
- **`schema/preview` lists a removed table under `rejected`**, as a push refuses it, and no longer rejects a change of an index's `trgm` flag, which a push ignores.
- **A frame on `/sync` that cannot be decoded but names its operation** (`subscribe`, `presence`, `presenceState`, `feedSubscribe`, or a `mutate` holding an unpaired surrogate) is answered on its own id (`subscribeErr`, `presenceErr`, `feedErr`, `mutateErr`; `BAD_REQUEST`) and the socket stays open. It used to close the session, again after every reconnect.
- **A change feed on a quiet table is sent `feedEvents` frames with no ops**, carrying a `head` that is a safe resume cursor.
- **Breaking, a signal payload** may nest at most 100 levels of arrays and objects; a deeper one is `BAD_REQUEST`.
- **Breaking, a push that adds or changes `authorize`**, or a field type of a table with `authorize`, is refused with `BAD_REQUEST` when the rule cannot compile against the field types. It used to be accepted and then fail every user's scan.
- **Webhook retries**: a request error, 5xx, 408 or 429 gets 20 attempts over about 64 minutes instead of 6 over about one minute. Later events of the same webhook wait while one is retrying.
- **Breaking, a computed field reads a number as it is stored**: `-0.0` as `0.0`, and a float of magnitude 1e16 or more that fits a 64-bit integer as that integer.
- **Breaking, `rtdb mutate-batch`** refuses the whole batch for an `idempotencyKey` that is not a string or an unknown entry field, instead of sending the entry without a key.
- **Breaking, migrate refuses more**: `changeType` when a partial-index predicate literal or the `authorize` rule would no longer fit the new type, `setDefault` on a computed field, and a `setDefault` or `evalExpr` that leaves a value the `autoIncrementField` cannot count past, each with `400`.
- **A gated push, migrate, restore or import whose lock wait reaches its 30 s `lock_timeout` answers `409 CONFLICT`** (`database is busy; retry`) with nothing applied, instead of `500 INTERNAL`. A push waiting for a table lock also no longer holds the server-wide extension advisory lock: it takes the lock only when `vector` or `pg_trgm` is missing, so create-db and the push of every other database no longer wait behind it for up to 30 s.
- **`DELETE /admin/sessions?user=` accepts an email address as well as a user id**, the value the session listing filters by. An address used to answer `{ok: true, revoked: 0}` and leave every session of that user alive.
- **`POST /admin/enrollment-grants` holds `name` to the `POST /admin/mint-token` rule** (1 to 128 characters, no control characters) and answers `400`; it used to create a grant for any name.
- **The bundled clients refuse a presence state update whose `ttlMs` is not a positive integer** with `BAD_REQUEST` "ttl must be positive", before it is cached or sent. Go, Rust and Swift take an unsigned ttl and refuse zero. Such a ttl used to be cached and took effect at the next re-join, where a zero one cleared the room's state. A ttl over `RTDB_PRESENCE_MAX_TTL_MS` is unchanged: the client still caches and sends it and the server still refuses it.

### Security

- **The OAuth poll cookie `rtdb-oauth-state` is a server-keyed HMAC of `state`**, and `GET /auth/login` no longer sets it. Knowing a `state` value was enough to collect the session token.
- **`authorize` rules on point reads and writes compare by the declared field type**, as queries do. `int64` values compare as numbers (they compared as text, so forbidden rows could be read and changed), `5` equals `5.0`, and a null or absent field matches no operator, `neq` included. A rule using `$email` no longer fails every scan for a user without an email; the comparison matches nothing.
- **A `fit=cover` image transform of an extreme-aspect source could abort the server** from one unauthenticated request. The source is now cropped first.
- **A transform parameter on a non-image blob, or an ignored `Range` header, streams** like a plain fetch instead of loading the whole blob into memory. This includes a non-image blob stored with an image `Content-Type`, which is now judged by its first bytes.
- **A slow download of a chunked blob** reads one chunk at a time, so it holds about one chunk on the server instead of four, and a download whose socket write stalls for 60 seconds is closed.
- **Unfinished HTTP requests are no longer held forever** (see the request timeouts above).
- **Control-frame and fragment floods on `/sync`** ran without limit, before auth too. A client that flooded pings without reading the answers could grow server memory without logging in. PING and PONG frames now count against the frame-rate limit, and inbound bytes are capped: 256 KiB before auth, then 25 MiB per 10 s, also on `/admin/stream`. An unsolicited PING or PONG no longer keeps an idle connection open: of the control frames, only the answer to a server ping counts as activity.
- **Abandoned ranked and large reads could hold every pool connection.** A search, vector, hybrid, count, distinct, aggregate, collect or paginate read whose client disconnects now frees its connection at once, and Postgres stops the statement.
- **Breaking, the document text in `_searchSnippet` is HTML-escaped.** `&`, `<` and `>` in a searched field came back raw in the snippet beside the server's own `<mark>` tags, so a client that rendered the snippet as HTML ran markup stored by anyone who could write the field. Only the `<mark>` tags are markup now, and a client that showed the snippet as plain text sees `&amp;`, `&lt;` and `&gt;` instead of the characters. The in-memory engines of the Rust, Go, Kotlin and Python clients escape the same way; the TypeScript and Swift engines build the snippet from words and do not change.
- **WebSocket live results are bounded per server process.** The serialized size of every live query result held for subscriptions is summed over all connections, and a `subscribe` whose result would take that total past 128 MiB is refused with `subscribeErr` `OVERLOADED` (the message names the server total and the limit); nothing is registered and the bundled clients retry with backoff. The budgets were per connection only, so 100 connections that each subscribed once to an 8.4 MB result and never read held about 1.7 GB of server memory. The budget is per replica under `RTDB_MULTI_INSTANCE`.
- **The server's calls to identity providers no longer follow HTTP redirects.** A 307 or 308 from a token endpoint sent the client secret and the authorization code on to whatever address the `Location` header named, and a 302 there or on the userinfo endpoint fetched any address. A 3xx from a token or userinfo URL is now a failed exchange and answers `400`.
- **With `RTDB_TRUSTED_PROXY=true`, the per-IP rate-limit key falls back to the connection's peer address when the rightmost `X-Forwarded-For` hop is not a bare IP address** (a proxy that appends `ip:port`, `[v6]:port` or `unknown`). The server used to take the next entry to the left, which the caller had written, so the caller chose the key.
- **An HTTP answer nobody reads is cut off after 60 s**, like a stalled blob download. The JSON answers of the data-plane and admin routes, such as a large `POST /api/query` result, were held for as long as its connection stayed open: 80 connections that each read only the status line of a 16.8 MB answer held 1.8 GB with nothing to end them. The bound limits how long one unread answer is held, not how many are held at once, and released memory stays with the allocator, so resident size does not fall at once.
- **The build commit is no longer public on the operator page.** `version.json` and the JS bundle carry the UTC build time alone; the commit stays admin-only on `/healthz` and `/metrics`, and the `dashboard` build stage no longer receives `RTDB_BUILD_COMMIT`.

### Fixed

- **Schema and migrations**: `renameField` carries partial-index predicates and vector `filterFields` along, and `dropIndex` or a restore keeps surviving partial indexes, so unique constraints are no longer lost. Dropping a vector index no longer blocks inserts. `dropField` refuses a field a partial index reads, `renameField` a name documents still hold, and `changeType` a value or default outside the new type. `changeType` on a searched field, redeclaring a removed field over values that do not fit, and `renameTable` onto `x_pkey` no longer answer 500, and tables `x` and `x_pkey` can coexist. `evalExpr` and `setDefault` refresh vector columns. `renameTable` follows `id` references inside container types; to repair a schema damaged earlier, rename the table to its old name and back. The computed-field backfill stores what a write stores (rows backfilled earlier keep their value until rewritten).
- **Queries**: an indexed value too large for Postgres is a `400` instead of a 500, `vectorSearch` returns up to `limit` rows instead of stopping early in the HNSW scan, `distinct` over `int64` orders as numbers, and paginated ranked searches resume over NaN and infinite distances. A `pattern` constraint is compiled once instead of per written value, which stalled writes during large imports.
- **Live queries and the change feed**: subscriptions keep updating after a migration renames or retypes an indexed field, after delete, undelete and patch in one transaction, and after a subscribe that overlapped a write on a non-owner replica. A paginated query drops a stale `nextCursor`. A quiet WebSocket change feed is no longer ended with `CURSOR_EXPIRED`, and it pauses at 2000 unacknowledged ops as documented.
- **Scheduling and workflows**: a lost lease, a Postgres restart or another transient fault no longer strands or ends claimed work, a job cancelled while queued does not run, a huge `afterMs` no longer fires at once, idle reclaim no longer retires a database that has a running job or workflow run, and a table-scoped or insert-ruled worker claims past older jobs it is refused.
- **Writes**: a silent Postgres connection no longer blocks a database's writes, a commit of unknown outcome re-runs live queries, a keyed retry of a committed write replays even over the storage cap, and an idle reclaim that met a full queue no longer leaves the database refusing writes until restart.
- **Large settings** no longer wrap: a huge `idempotencyTtlMs` disabled deduplication, and a huge `changeLogMaxRows` emptied the change log.
- **Multi-instance**: `POST /api/bulk/delete` works on a replica that does not own the database, `import-db` and `clone-db` reach peers' schema caches, `delete-db` evicts the database everywhere, a silent `LISTEN` connection is replaced, subscription counts stay correct for `maxSubsPerDb` across replicas and restarts, and large presence rooms reach peers. `import-db` into an empty database now pushes to its live queries.
- **Operations**: `RTDB_BACKUP_RETENTION=0` keeps every dump instead of deleting all of them, backups and restores honor the query part of `RTDB_DATABASE_URL`, chunks of a cut-off upload are swept after 15 minutes instead of 24 hours, a timed-out wake-sweep probe frees its connection, and the `READ_ONLY` message names quiesce and its release route.
- **`rtdb import`**: `--dry-run` accepts rows whose missing fields the server fills, and `--on-conflict skip` no longer writes to existing rows.
- **In-memory engines** match the server on migration refusals, `int64` index lookups, length and `pattern` constraints, string order (TypeScript), boolean literals (Python), aggregate checks, count without an index and number equality (Rust), a `groupBy` field listed twice (refused in Rust, TypeScript, Go, Swift and Kotlin), a count in an `aggregates` map without an index (Python) and expiry of `int64` TTL values (Go), and follow the new query, TTL and `softDelete` rules above.
- **Clients**: the Python client no longer drops `RATE_LIMITED` replies, and the Python, Go and Kotlin admin clients read the current `GET /admin/metrics` again, and Go and Kotlin read `GET /admin/slow-queries` once it holds an entry. On the operator page, a blank hot-config number is no longer saved as 0, a transaction over two tables refreshes the open table, and a refused live subscription shows its error.
- **Live queries, more cases**: a filtered or row-gated `count` updates when only the filter result or the row's owner changes, a push that changes `ownerField`, `collaboratorsField` or `authorize` re-runs open queries on every replica, and a refused re-subscribe or `feedSubscribe` ends the earlier subscription of that `queryId` or `feedId`. A write looks up credentials only for the subscriptions it re-runs.
- **Anonymous accounts**: an open `/sync` socket follows its session through the merge into a real account, the merge hands over the guest's scheduled jobs and workflow runs, and overlapping first sign-ins of one new identity no longer answer `409`.
- **WebSocket closing and control frames**: `/admin/stream` answers PING and CLOSE, and `/sync` completes a close the client started.
- **Schema and migrations, more cases**: `changeType` and schema restore rebuild partial indexes that read the retyped field (for a unique index an earlier `changeType` broke: `dropIndex`, then push). `evalExpr` and `setDefault` on the `autoIncrementField` move the counter past the new values, and `renameField` and `dropField` carry or remove `fieldDescriptions`. A push adding a TTL default computes fields from the filled value, a schema with numbers such as `1e17` re-pushes as unchanged, `eq`, `neq` and `in` on `any` and `union` fields compare large integers exactly in `authorize` and computed rules, and an existing search index over more than 32 fields no longer breaks later pushes.
- **Scheduling, more cases**: a recurring job over the storage cap keeps its schedule, delete-only jobs and workflow steps run over the cap, `missedCount` counts windows missed before a failed, deferred or externally finished fire, a write that outlasts the 75 s bound is no longer retried for ever, and an over-deep signal payload already stored no longer stops the workflow scheduler.
- **Idle change feeds** on one database no longer slow the writes of others.
- **Multi-instance, more cases**: a forwarded keyed retry holding a number such as `1e16` is no longer refused with `IDEMPOTENCY_MISMATCH`, deeply nested forwarded writes are no longer dropped, a forwarded write with a NUL in a string gets the owner's `SCHEMA_VIOLATION`, and a backup on any replica defers schema changes on all of them.
- **Backups and restore**: a restore onto the database the server runs on is refused with `409`, a started restore finishes if the client disconnects, and retention counts only `rtdb-<stamp>.dump` files.
- **Storage, purge and housekeeping**: a `Range` request on a chunked file streams, a purge at its default limit and audited writes over 9362 rows no longer answer `OVERLOADED`, a GIF with a zero width or height no longer turns a transform into a 500, expired share grants are deleted once a minute, and the operator page no longer answers an over-long path with an empty 500.
- **Operator page, more cases**: late answers no longer replace newer data, an open table shows the first write after a server start, an open editor keeps its draft, and document history includes the newest changes and names any range it did not scan.
- **React hooks**: `usePaginatedQuery` no longer loses or repeats rows when an earlier page changes and reports a refused subscription in `error`, and `useQuery` and `usePresence` no longer show the previous query's or room's data for one render.
- **Optimistic updates**: an overlay that no `queryUpdate` confirmed is reverted at `mutateOk`, so a replayed idempotency key leaves no phantom row. Queries with `fields`, `lookups`, `distinct` or a ranked search are not overlaid, and a TypeScript filtered query overlays deletes only. The Go layer keeps `_id` and `_creationTime` on replace and no longer panics on a patch after a delete.
- **Go and Kotlin SDKs**: `cancelWorkflow` and `signalWorkflow` no longer report failure for calls that worked. In Go, builders sharing one base no longer overwrite each other, and `Unique`, `Where` and `Trgm` after `VectorIndex` apply to the vector index.
- **In-memory engines, more cases**: they now refuse what the server refuses for vector and hybrid search, empty `groupBy`, lookups over an optional array of ids, long idempotency keys, deep signal payloads, unfit `authorize` rules and `changeType` text, accept a mixed `int64` `in` list, render numbers in computed fields and count missed windows as the server does, refuse `setDefault` on a computed field, move the counter past a `setDefault` on the `autoIncrementField`, carry or remove `fieldDescriptions` on `renameField` and `dropField`, and TypeScript and Swift vector hits carry the system fields.
- **Server crash on a long cascade**: deleting or expiring a long self-referencing `onDelete: cascade` chain no longer overflows the stack.
- **Account merge, late writes**: guest writes and the jobs they enqueue that land while the merge runs move to the account (a write still waiting when the session moves answers `OVERLOADED`; retry it), and a keyed retry of a guest's committed write replays instead of running again.
- **TTL and short timers**: expired rows that a `restrict` child holds no longer stop the reaper expiring the rest of their table, and an interval job or workflow sleep or backoff shorter than 2 s is honoured.
- **Multi-instance failover and presence**: a lost owner host frees its database lease after about 25 seconds instead of about two hours. On a non-owner replica a busy database no longer delays the live queries of the others, and a `queryId` subscribed again can no longer end on the old query's result. Presence no longer keeps closed members when snapshots arrive out of order, the presence beat no longer blocks broadcasts, and members past the per-replica room limit are no longer hidden.
- **Projected live queries** are pushed when only a key named `_version` inside a document field changes.
- **Sign-in polling**: `GET /auth/state` no longer answers `expired` for a login that completes while it is polled, and a database error there is a `500`, which pollers retry.
- **Schema and queries**: `gt`, `gte`, `lt` and `lte` with a number or boolean on a string literal or literal union answer `400` instead of `500`, in `authorize` rules too. A unique index is no longer refused for rows that lack one of its fields. More than 50 aggregates, 100 `concat` parts or 99 snippet fields no longer answer `500`. A migrate `evalExpr` writes booleans in `concat` as `true`/`false` and keeps every digit of a number literal, `changeType` `toInt64` accepts a whole number however it is spelled (`7.0`, `1e3`), and a numeric literal type matches by value (`1e17`, `5.0` for `5`).
- **Reactive clients**: after `setToken` or a rejected credential the TypeScript client no longer hands a new subscriber rows of the previous one. A presence state with a ttl keeps its remaining lifetime across a re-join instead of becoming permanent (all six), and in Swift one that runs out while queued is sent as `null`. A call refused with the credential fails with `UNAUTHORIZED` or `FORBIDDEN` instead of `INTERNAL` (TypeScript, Python, Rust, Swift). The Go, Kotlin, Swift and TypeScript change feeds, and the Rust HTTP `stream_changes`, advance their cursor over empty frames or pages.
- **Optimistic updates, ordering**: an insert into an `order: desc` query appears first (TypeScript, Python, Rust, Go, Swift), and a second mutation in flight no longer hides the first (Python, Rust, Swift).
- **TypeScript client**: `requestTimeoutMs` of the HTTP and admin clients covers the response body, file storage works when the client url is `ws://` or `wss://`, and a `subscribeChanges` callback that throws is logged instead of ending a Node program.
- **Operator page and CLI**: the `stuck` workflow filter reads up to 500 `failed`, `pending` and `running` runs each instead of the newest 100 of any status and says when older ones may be missing, the empty origin list hint says only the public URL is allowed, the audit filters offer every op and source the server writes, and the resume command printed by a failed `rtdb import` is shell-quoted.
- **In-memory engines, further cases**: schema push refuses duplicate index names differing only in case, a field listed twice in an index, `optional` directly inside `optional`, a union without variants and an unfit partial-index `where`, and rechecks `authorize` when a table's indexes change. `changeType` follows the server's computed-field rules and accepts whole floats for `int64`, `distinct` and `groupBy` count `2` and `2.0` once, a `null` range bound is absent, the string-literal ordering refusal applies, and a long `onDelete` cascade no longer overflows the stack.
- **`POST /auth/anonymous` with a body over the 2 MiB cap answers the `413 PAYLOAD_TOO_LARGE` envelope** naming the limit, like every other route; it answered axum's plain-text 413.
- **After the server closes a `/sync` or `/admin/stream` connection it reads and discards what the client sends for up to 1 s**, until the client's close frame or the end of the stream. Frames the client had pipelined behind the one that ended the connection used to stay unread, and the connection reset that followed cost the client the error frame and the close frame. The exception is a frame the protocol layer refused before the server read it (over 64 KB, or a spent byte allowance) on an authenticated connection: that socket keeps its 250 ms hold without reading.
- **Expired rows of a `ttl` table are deleted without a client**, whatever `RTDB_DB_IDLE_RECLAIM_SECS` is. Idle reclaim treats an expired row as due work and leaves the database spawned until the reaper has deleted it; with idle reclaim shorter than the TTL sweep interval, the idle sweep retired every woken database before the reaper's first sweep. A database whose expired rows a `restrict` child holds stays spawned until the child is gone.
- **A server stop during `POST /admin/restore` drops the target the restore had made.** `pg_restore` used to run on as an orphan and finish the target with the dump's hot config, so a cutover onto it ran with the dump's settings. Only the `restore completed` log line proves a finished restore; a crash or a `kill -9` leaves the target as it was until the next restore of the same dump replaces it.
- **In a table that an `onDelete` field references, an expired row a sweep could not delete is selected again within eight sweeps.** The reaper's per-table cursor starts again from the oldest after eight full batches; a table that gained at least `RTDB_TTL_BATCH` expired rows per sweep never wrapped, so a row held by a `restrict` child was never retried once the child was gone.
- **Multi-instance: a database's first request on a replica no longer delays the writes of every other database there** while its ownership-lease connection is opened, which took up to 5 s per request when Postgres had no connection left. A lease connection that cannot be opened while no other replica holds the lease answers `503 OVERLOADED` instead of `500 INTERNAL`.
- **Reads abandoned by their client no longer take the server past `RTDB_POOL_MAX_CONNECTIONS`**, up to Postgres `max_connections`. At most 8 abandoned reads close their connection at a time and the others keep their pool slot until their statement ends, so a replica needs up to 8 connections beyond its pool limit (README, Connection budget).
- **All six clients report a presence join the server refuses for an oversize room name.** The server echoes such a `presenceErr` with the name cut to the room-name cap, so no client found the room it answered: the error was never reported and the room was re-joined on every reconnect. The clients now report it on the joined room whose name starts with the echoed one.

Commits: `514d135` `992f457` `c75ae5e` `c7c6dda` `0697292` `a731bae` `cfd96f6` `048e2a0` `a5f682f` `6c8a4aa` `db5fb6a` `fd5d634` `1c2d0b8` `bb8b509` `6a336e5` `f8bb624` `58854fd` `dff6f21` `63aee6e` `d52bd63` `707d0dc` `f82c83a` `6079e58` `87495eb` `0cf8a87` `da8ed0b` `8df9315` `0c0dea6` `c075474` `aae7d7c` `dd847d5` `de343b4` `aad945a` `c38856c` `d091daf` `f268e7c` `f41f277` `46498f6` `b909115` `737300c` `b8f8629` `9f699ac` `db71ab9` `23ab986` `1625f99` `df83f45` `d86da38` `5daa090` `16c4df5` `084ba03` `cecd47d` `6084dc7` `cac1bef` `1c422c8` `7211830` `4626e51` `06c130f` `37d3355` `0fe6f99` `9ed4933` `ed832cb` `9af697d` `a064558` `4ba717b` `4a37ad4` `5c4b6bd` `ef86cba` `586ae43` `4b2674d` `93134ba` `d1f746b` `4738ee1` `ebcd712` `6dc7972` `f616762` `12ea1b1` `fe6514d` `6652a38` `7cd965e` `f6d5422` `25a4813` `54cb518` `c340253` `ca5403e` `7cc8f79` `d0f735c` `deb21ba` `c30e817` `2f48304` `2b184f8` `0d67627` `3fcc63f` `a92bfde` `4c6d705` `c97a07b` `61f85c4` `335e1dc` `1d69f5c` `8988505` `e212ae4` `ced4a6d` `e06fb9d` `41b6927` `7f6b8f6` `bc52d13` `2d1c975` `e969d49` `d45005c` `089f064` `88bbef2` `e151fb3` `587aa38` `4d9e21d` `ee4e3a5` `63022e1` `c1a2cfb` `28396a6` `c5317f6` `b627895` `5613868` `c2eec83` `ba84648` `42c0505` `4e75901` `0f5135c` `38580ed` `b180e56` `2026f7b` `27747a9` `24c90c5` `73e20eb` `591fb5c` `fcdbabf` `9c55c83` `c235af4` `8173f42` `caf1b79` `bf030cf` `784e3fe` `d5d7304` `044dafd` `07f0bbf` `594436b` `3f93743` `08ea86c` `1f6c458` `17df4c4` `a203346` `ac95fd9` `ee8df6c` `1299815` `23c858e` `129e820` `e53c75c` `c80a96e` `faa158f` `ffdea25` `db0de39` `7e2c8db` `22bce53` `75d85ce` `38f06dd` `63f21f3` `1f0ab93` `79241d6` `44bc41e` `487b2b3` `bc56611` `c7a8442` `debd962` `5ca9866` `90b32ef` `7364946` `aa70a12` `f3cfa7c` `553dc9d` `19fa1f4` `12960dc` `4fc9fe2` `89e9b2a` `e0fc466` `0981c28` `79d7675` `d685a38` `4acd817` `555c0bc` `2a8b856` `91f1ae7` `e52324b` `bb05aac` `deee76e` `0000a31` `7f64bef` `d200b23` `8377c75` `c41082b` `ef7381e` `dc5419b` `f4d2665` `3ebbf50` `43794e5` `da94189` `ccb4d20` `cfe0c57` `27e17b7` `f062e27` `e10f9a7` `b446855` `48d73c9` `71f0ebf` `b9dd986` `95db7c2` `c0994c2` `0461fc7` `38bd445` `67c8e71` `6b14cc0` `ead8ba7` `25e0a60` `e57c64e` `11eae5c` `34c58c4` `2b72e3e` `33f84c9` `01d1945` `0d79b21` `e70ca3b` `2d3037c` `2f1e33e` `e4ce3c8` `ce8a134` `090e835` `7783d20` `613d0b7` `99d3a71` `092d8d9` `1c18367` `f28d852` `398d523` `1636fb0` `485ffa6` `3800f0a` `fb88a66` `db39281` `2da60e3` `c5739b5` `0877a8c` `1f0cd66` `8ba2f61` `12d8249` `fb60c72` `32d38d6` `5185a95` `363bee0` `69bfaf0` `bf61492` `b689d6e` `b15efc5` `c2f667f` `13aa059` `d646b99` `85ca7d6` `c52f032` `3af059b` `b5134d3` `d9ee688` `451b7c5` `1f32565` `02e1c15` `2d41655` `8aaf46d` `85a65f1` `2a83725` `694b237` `b263a9d` `59b3c16` `50b80b5` `8aeb56e` `73f6450` `de94560` `38b7770` `e8ff5ef` `411d06e` `026e251` `c5172d6` `81c60e7` `dde6ce4` `b519608` `1ef4467` `8b9055d` `afd5d9f` `1539e6b` `24eba91` `551fc15` `b32a1d9` `6344f55` `a004c3d`

## [1.2.0] - 2026-12-27

### Upgrade notes

- **Tokens left with a stale insert rule are refused writes.** Renaming a table on 1.1.4 left a token's `insertValues` rule under the old name. Such a token is now refused every write to tables that declare the ruled field until the rule is replaced with `PATCH /admin/token/{tokenId}`. Before upgrading, look for tokens whose rule names a table missing from their `tables`.
- **Revoked and narrowed tokens stop their stored work.** Workflows are re-checked before every step, and jobs scheduled by a fired job are now covered too. A run or job stored before the upgrade without a token id keeps running, so cancel it by hand if its token must no longer write.
- **Overdue scheduled work runs right after the first boot.** Databases that no client has written to since an earlier restart may hold overdue jobs and sleeping workflows. They now start on their own: a one-shot job runs once, and a recurring job runs once with the skipped runs added to `missedCount`. Cancel jobs you no longer want before upgrading. Under `RTDB_MULTI_INSTANCE`, each such database holds a lease connection from boot.
- **Mixed versions and rollback**: the unique index behind upload deduplication is dropped at boot, so a 1.1.4 server on an upgraded database answers streamed uploads with a 500. Upgrade all replicas together.
- **The `rtdb.audit_log` table is created at every boot**, also with auditing off. The server does not start if it cannot create it.
- **Reinstall `deploy/parrtdb-offsite-backup.sh`** on the host that runs it. Its first run claims `DEST_DIR` for this deployment (`DEPLOYMENT_ID`, default the host name).
- **Change feed readers must compare `nextSeq` with `head`.** A page is now also cut at about 8 MiB of document text, so it can hold fewer ops than `limit` while more remain. A reader that stops on a short page stops early. The shipped SDK iterators, the CLI and the dashboard already follow the new rule.
- **Release a quiesce before changing the schema or importing.** `push-schema`, `migrate`, `schema/restore` and `import-db` now answer `409 READ_ONLY` on a quiesced database, so deploy scripts must not simply retry. Creating or changing a schedule or workflow is refused the same way. **External workers** that ask for jobs there get `409 READ_ONLY` instead of an empty list: treat it as a reason to wait. Reporting the result of a job claimed before the quiesce still works.

### Added

- **Audit log retention**: `RTDB_AUDIT_LOG_RETENTION_DAYS` deletes older rows of `rtdb.audit_log` in an hourly sweep. The default 0 keeps them forever.

### Changed

- **Breaking, Swift admin client**: `updateToken(owner:insertValues:)` and `WebhookEditOptions.table` take a `FieldEdit` (`.unchanged`, `.clear`, `.set(value)`). A nil variable used to clear the restriction silently.
- **Swift client no longer resends a call whose send failed** unless it is a mutation with an idempotency key. It fails with `connection closed before acknowledgment`, because the server may already have run it.
- **`changes()` without `since` starts at the oldest retained op** in the TypeScript, Python, Swift and Kotlin clients. They used to send `since=0`, which answers `CURSOR_EXPIRED` once the log has been trimmed. Go adds `ChangesFrom` and `AdminChangesFrom`, Rust adds `changes_from`. In TypeScript, `feed.cursor` is `undefined` until the first page. The Kotlin JVM signatures changed, so recompile callers.
- **A heartbeat of zero disables the heartbeat** in every client. Go, Kotlin and Rust used to fail or misbehave.
- **Token create and `PATCH` refuse insert rules that can never match**: a field whose type cannot hold a string, a value the type cannot hold, and `autoIncrementField` or `updatedAtField`. Rules without an explicit `tables` list get their own message.
- **Schema restore refuses with 400** when a stored value does not fit the restored type. A migration that renames onto a name differing only in case from another table or field is also a 400, in the server and in all six in-memory engines.
- **Uploads and downloads that stall for 60 seconds are dropped.**
- **All six WebSocket clients pace live frames**: once 150 frames went out in 11 s, further calls wait in order instead of the server closing the connection. Heartbeats never wait.
- **A presence join can be released on its own**: `leave()` on the handle in TypeScript, Python and Swift, `JoinPresenceHandle` in Go. A join that got an early `presenceErr` still counts until it is released, so an app that retries by joining again must release both handles. In Rust, dropping a handle releases nothing and `leave_presence` leaves for all of them.
- **Go: joining a presence room with a nil state keeps the state already published.** Pass `wire.Null{}` to clear it.
- **A failed `import-db` or clone leaves no schema behind**: the schema and the documents commit in one transaction. An import answers `409 CONFLICT` when a write reaches the database meanwhile or a backup is running, and ends after 60 s without data.

### Security

- **Bulk delete applies the token's owner scope**: an owner-scoped token could delete rows in tables without an `ownerField`, and other owners' rows through cascades.
- **`cancelSchedule` and `cancelWorkflow` steps check the creator and the token's scope**, as the cancel routes do. They could cancel anyone's work.
- **Insert rules follow migrations**: `renameTable` left the renamed table unrestricted. Renames now carry the rule, and dropped tables remove it.
- **Insert rules hold in three more cases**: when the ruled field becomes computed or server-stamped, when a token sets an expiry that would delete ruled rows, and when an external worker claims a job it may not finish.
- **Stored work is checked against its token's current rights**: every workflow step, jobs created by a fired job, and jobs of a token that later gained an `owner`.

### Fixed

- **Scheduled jobs, workflows and TTL expiry survive a restart**: a database's background tasks started only when a client wrote to it, so a cron on a quiet database stopped at every deploy, and so did the work of a replica that died. The server now looks for such databases at boot and every `RTDB_WAKE_SWEEP_INTERVAL_SECS` (default 60, 0 turns it off).
- **Slow uploads and downloads no longer block a database**: one stalled streamed upload stopped every write, and enough unread downloads of a large file, public ones included, used up the connection pool.
- **Purge works with auditing off**: `POST /admin/db/{db}/purge` answered 500 because its audit table did not exist.
- **Migrations**: `dropIndex` before `renameTable` in one batch dropped a column that was still needed. `renameTable` left index names behind, so the old table name could not be used again. Valid batches answered 500. `changeType` to an optional field kept `NOT NULL`, and pooled connections kept the old parameter type. Databases affected by earlier releases are repaired by the next push or migrate.
- **Schema restore** logs a delete for each row of a table it drops, and rebuilds indexes and columns whose definition differs.
- **Change feed**: large write sets and large pages no longer fail or wedge the feed, a page that races a trim expires instead of skipping ops, and `nextSeq` is never below a returned op. One op over 8 MB arrives on the WebSocket feed with `doc: null`.
- **Account merge** no longer starts background tasks for databases where the anonymous user has no rows or files.
- **Account merge** no longer fails when both accounts uploaded the same file, publishes soft-deleted documents as live, or writes to a quiesced database.
- **TTL expiry** leaves children alone when a `restrict` rule keeps the parent, publishes the deletes of an interrupted sweep, and no longer loads whole documents for a cascade.
- **A job is no longer stuck as `running`** when the check before it fires hits a database error.
- **All six clients reconnect safely**: the replay after a reconnect stays under the server's limit of 200 frames in 10 s, a frame over 64 KiB is refused locally instead of causing a reconnect loop, the backoff resets only after a 5 s session, and a later `presenceErr` no longer ends the room. Swift and Python accept server frames over 1 MiB.
- **Client fixes**: TypeScript hooks and listeners no longer break each other when one throws or leaves. Go returns the server's refusal from `ListSchedules` and gains `PatchToken` for one-request token edits. Kotlin delivers flows collected before `connect()` and survives a cancelled send. Python withdraws a cancelled call that was not sent.
- **A slow sign-in handshake closes with 4400** instead of being reported as a rejected credential.
- **Offsite backup script** skips and reports a dump dated in the future, reports a failed prune, reads the whole dump before copying it, and refuses to run twice at once or into another deployment's directory.
- **Invalid cursors and snapshots** no longer return parser text.
- **Quiesced databases stay unchanged**: schema push, migrate, restore, import, and schedule and workflow changes used to go through, and the retention trim removed change log rows.
- **A quiesce no longer fails work the server had just claimed**: a one-shot job ended in error for good, a recurring job skipped a run and a workflow spent a retry. The work now runs after release. The scheduler of a quiesced database also no longer holds a database connection until release.
- **Change feed pages no longer load hundreds of large documents at once** on the server. `rtdb changes --follow` catches up without pausing between pages and waits out a rate limit, and the dashboard document history scans up to 5000 ops however the pages are cut.
- **Presence after an early error**: a `presenceErr` before the first member list can answer an update instead of the join. Clients no longer lose or strand the membership then, a refused room can be joined again, and earlier handles keep receiving members.
- **Python retries a subscription** refused with `RATE_LIMITED` or `INTERNAL`, with backoff.
- **TTL expiry in the in-memory engines** deletes nothing when a `restrict` child blocks it, as on the server. Swift also collects expired rows that were already soft-deleted.

Commits: `76639ee` `af21bc1` `152ac87` `67c1326` `93fd422` `2b8c7e9` `ad51653` `0009b70` `5b537b5` `7aa2bb3` `c43b484` `38e1808` `7c0c995` `c7a5d8e` `ba8b165` `b1234ab` `06c87b3` `cbf22e1` `8f72b74` `9433bab` `4a4770f` `2d0934a` `bc26f9c` `793b970` `7739167` `d35759d` `86dc3f0` `124132f` `640ef1c` `5b7e5bd`

## [1.1.4] - 2026-12-26

### Added

- **Insert rules on machine tokens**: `insertValues` on `POST /admin/mint-token` and `PATCH /admin/token/{tokenId}` limits which documents a token may insert into a table, by the value of one field. Anything else on that table is refused with 403 before any step runs. Tokens without rules are unchanged. All six admin clients can set, clear and read it. The rules are stored in a new `insert_values` column, added at boot. Python, Go and Kotlin admin clients of 1.1.3 or older may refuse to list or edit a token that has rules, because they reject unknown response fields, so update them first.

- **Offsite backup script**: `deploy/parrtdb-offsite-backup.sh` copies the newest server dump to a second host, compares checksums and keeps the newest 7 there. Its `check` mode exits non-zero when no recent dump has been shipped, so monitoring can alert on it. Setup is in `deploy/README.md`, "Offsite copies".

## [1.1.3] - 2026-12-24

### Fixed

- **Migrations now write to the change feed**: `POST /admin/db/{db}/migrate` logged nothing, so `GET /api/db/{db}/changes` and `feedSubscribe` consumers kept documents of a dropped table and stale copies of rewritten ones. Each rewritten document is now logged with its new body and each document of a dropped table as a delete. An owner-scoped token also gets the delete when a migration drops the table, drops the `ownerField` or gives the row to another owner.

- **Owner-scoped tokens are confined to their own files**: such a token could list, read and sign every blob in the database and delete unowned ones. It now reaches only blobs of its `owner` or its own uploads, on every storage route and for share grants, and its uploads belong to that `owner`. `GET /api/storage/{db}` also skips hidden files before paging, so pages are no longer short.

- **A request body that is not valid JSON answers `invalid JSON body`**: every JSON route except `PATCH /admin/token/{id}` echoed the parser's text. A well-formed body with a wrong field still names the field.

- **ts-client bounds `getToken`**: a token callback that never settled left the client `connecting` forever, on redials too. The 15 s handshake deadline now covers the callback, and an attempt that exceeds it is retried with backoff. A prompt that can take longer than 15 s must finish before `connect()`, or `getToken` is called again.

- **Go admin stream survives a failed redial**: a reconnect that failed with anything but 401/403 crashed the process with a nil pointer. It now keeps retrying, ends with `UNAUTHORIZED`/`FORBIDDEN` when the key is rejected, gives each dial 15 s, reads frames over 32 KiB, and closes its connection when it stops.

- **Python client joins each room and feed once per session**: one added while the post-auth replay was running could be joined twice, and `leave_presence` in that window dropped the connection with a `KeyError`. A room, feed or query dropped during the replay is no longer left subscribed on the server, and a presence update made before the join is sent now travels in the join.

- **Swift client refuses an unencodable presence state**: a value JSON cannot carry, such as `.double(.nan)`, made every session's replay fail, so the client reconnected forever. The room's handles now get `.rejected` with `BAD_REQUEST`.

- **Rust client: default in-memory ids are unique**: two inserts in the same millisecond got the same `_id`, and the second replaced the first. An injected `random` still decides the id alone.

- **Rust client refuses every oversize frame locally**: a subscribe, presence, change-feed or auth frame over the server's 64 KiB limit ended the session and was replayed into each new one. The call now reports `BAD_REQUEST`, and an oversize token counts as a rejected credential.

- **An owner-scoped change feed no longer skips rows around a migration**: a poll that overlapped a migration renaming the `ownerField` judged the new rows by the old field, dropped them and moved the cursor past them. Both feeds now read the stored schema after the page.

## [1.1.2] - 2026-12-23

### Fixed

- **Swift client: an unencodable mutation, schedule or workflow call now throws `BAD_REQUEST`** (F10): a value JSON cannot carry, such as `.double(.nan)`, was queued, and every flush treated the encoding failure as a dead socket, reconnecting at a constant rate forever.

- **Swift client: an empty idempotency key is now no key** (F14): in the in-memory engine a second call under `""` replayed the first result or threw `IDEMPOTENCY_MISMATCH`, where the server applies both. With `offlineQueue` on, a mutation passed `""` now gets a minted key, so its replay is deduplicated.

- **Swift client: `updateToken` can edit only the owner** (IMP-097): `tables` is now optional and omitted when nil, which the server reads as unchanged; `[]` still means unrestricted.

- **Swift client: `close()` during the post-auth flush no longer crashes the process** (F1): a queued mutation, schedule or workflow call whose send was in flight was removed twice (`Fatal error: Can't remove first element from an empty collection`). The call now leaves the queue before the send, and `close()` rejects it.
- **ts-client `updateToken` can send an owner-only edit** (IMP-097): `tables` was required, so changing an owner meant restating the allowlist. It is now optional (omitted = unchanged, `null`/`[]` = unrestricted): `updateToken(id, undefined, "alice")`.

- **ts-client treats an empty idempotency key as no key** (OQKEY): `""` went on the wire as the key, which the server ignores, so with `offlineQueue` on a replayed call could apply twice. The queue now mints a key for it.

- **ts-client in-memory engine fills retry defaults before fingerprinting** (F19): a keyed `startWorkflow` that omitted `initialRetryMs`/`maxRetryMs` and one that spelled the defaults out answered `IDEMPOTENCY_MISMATCH`; the server replays them.

- **ts-client rejects queued calls when the server rejects the credential** (F12): calls made before the rejection, offline-queued ones included, stayed queued and were sent under the next credential, which in cookie mode could be another user.

- **ts-client treats a rejected credential as terminal when the frame arrives** (F16): `UNAUTHORIZED`/`FORBIDDEN` depended on the `4401` close code surviving, so an unclean socket death after `authErr` redialed with the same credential.

- **ts-client `setToken()` works from the `unauthenticated` callback** (F20): the rejected connection's cleanup closed the newly dialed socket, or overwrote its state with `idle`.

- **ts-client keeps a socket opened from a state callback** (F8): `connect()` inside the `unreachable` or `reconnecting` callback was followed by the stale reconnect timer, which tore the healthy socket down and rejected its in-flight calls.

- **ts-client reports `reconnecting` during backoff** (F17): the connection state stayed `connected` after a drop, and `connect()` did nothing until the backoff timer fired. It now dials at once.

- **ts-client bounds the auth handshake** (F6): a socket that opened and then sent nothing stayed `connecting` forever, and `connect()` could not retry it. Each dial now has 15 s to reach `authOk` before it is dropped and redialed with backoff.

- **ts-client asks `getToken` again on every dial** (F7): the first result, `null` included, was cached for the life of the client, so `connect()` after a `null` result or a token rotation never re-read it. Only `setToken()` pins a credential now. A `getToken` that rejects or throws on a redial reuses the last token.
- **A malformed step result no longer strands a Python `mutate`** (PY-F4): the pending entry was removed before the results were validated, so a validation error left the await with nothing to settle it. The call now raises `INTERNAL`.

- **The Python client's `update_token` can edit the owner scope alone** (IMP-097 follow-up): `tables` is now optional. Omitted leaves the allowlist unchanged, and `None` or `[]` removes the restriction. Positional calls are unaffected.

- **Editing a result from the Python in-memory engine no longer changes later replays** (PY-F18): a keyed replay returned the cached list itself. The cache is now copied in and out.

- **The Python in-memory engine treats an empty idempotency key as no key** (PY-F14), like the server: a second mutation under `""` replayed the first, or raised `IDEMPOTENCY_MISMATCH`.

- **`close()` during the Python client's handshake closes the socket** (PY-F13): cancellation before `authOk` skipped every close path and leaked the connection.

- **Unsubscribing a Python subscription handle twice no longer ends another handle's subscription** (PY-F11): each call released the shared refcount. Release is now once per handle, and a handle whose subscription already died cannot release a newer one for the same query.

- **Python client iterators now end on `close()`** (PY-F9): `async for` over a subscription, presence room or change feed stayed parked forever, including on a handle created after the close.

- **The Python client sends a call once when it is made during the post-auth flush** (PY-F5): a frame was marked sent only after its send returned, so the flush and the caller could both send it. It is now claimed first, which also means a call blocked in send when the connection drops is rejected instead of left waiting (PY-U1).

- **A result the Python subscription's model rejects no longer drops the connection** (PY-F4): the validation error escaped into the session, stranding in-flight calls and redialing forever. It now goes to that subscription alone, which recovers on its next valid result, and every session error rejects in-flight calls.

- **A raising `get_token` no longer kills the Python client** (PY-F3): one exception ended the driver task silently, leaving status `reconnecting` and queued calls waiting forever. It is now logged and retried with the same backoff as a failed dial.

- **Python client calls made after `close()` now fail** (PY-F2): `mutate`, the schedule ops and the workflow ops queued a call nothing would ever flush or reject, so the await never returned. They now raise `INTERNAL` "client closed".

- **Python client calls made after `close()` now fail** (PY-F2): `mutate`, the schedule ops and the workflow ops queued a call nothing would ever flush or reject, so the await never returned. They now raise `INTERNAL` "client closed".
- **Rust admin client: `update_token_owner` edits the owner scope without restating tables** (IMP-097 follow-up).

- **Rust in-memory engine: the key length limit and the static step caps are checked before the idempotency lookup** (F13): an over-long key was accepted and an over-cap reuse answered `IDEMPOTENCY_MISMATCH`, where the server answers `BAD_REQUEST`.

- **Rust in-memory engine: an empty idempotency key is no key** (F12), as on the server.

- **Rust client: dropping the last two handles concurrently no longer leaks the driver** (F11).

- **Rust client: a later subscriber to an already-resolved query sees its value** (F8): `into_stream()` yielded nothing until the next change, and `changed()` now resolves once for the held value.

- **Rust client: a presence snapshot or error that arrives with no live handle is kept** (F7): a later handle for the room stayed `Pending`.

- **Rust client: `close()` ends subscriptions, presence rooms and change feeds** (F4): `changed()`, streams and `feed.next()` waited forever while a handle was held. Handles requested after `close()` are already ended.

- **Rust client: `close()` no longer waits for a pending `get_token`** (F5): queued calls are rejected at once.

- **Rust client: `close()` reverts optimistic overlays of calls the driver had not yet read** (F9).

- **Rust client: a stalled send no longer disables the heartbeat and `close()`** (F3): every send is bounded by twice the heartbeat interval and abandoned on `close()`.

- **Rust client: a rejected credential is not redialed just because a call or subscription was already pending** (F10): only `connect()`, or a command issued after the rejection, redials.

- **Rust client: calls buffered during a handshake no longer skip the reconnect backoff** (F6): 20 such calls produced 20 immediate redials.

- **Rust client: `close()` during a handshake the server rejects now ends in `Closed`** (F2): the driver consumed the shutdown command and waited forever, so `changed()` hung. A state racing `close()` can no longer be published after `Closed`.

- **Rust client: a call over the 64 KiB frame cap is rejected instead of resent forever** (F1): the server drops the socket on such a frame, so the client re-queued it on every session and blocked every later call. `mutate`, schedule and workflow calls now answer `BAD_REQUEST` before queueing, and the reconnect backoff resets only after the queued replay completes.
- **go-client follow-ups** (F4, F6, F7): a re-join that fails keeps the room's folded member list; a presence resync or feed unsubscribe no longer writes from the read pump, where a stalled write would have suspended the heartbeat check; a replay skips a query whose last handle already closed.

- **go-client websocket calls and subscriptions** (F4, F5, F6, F8, F9, F10, F11): a cancelled or expired call context no longer closes the shared socket or waits behind another caller's write; presence rooms are re-joined after a reconnect; a failed `Subscribe` or `JoinPresence` leaves nothing registered; `Client.Close` closes every subscription channel and later `Subscribe` calls fail; a `Subscribe` racing the last `Close` no longer gets a closed handle; an abandoned call drops its pending-reply entry. **Behavior change:** identical queries still share one server subscription, but each `Subscribe` now returns its own handle and channel, seeded with the current snapshot (previously the same `*Subscription`).

- **go-client websocket lifecycle** (F1, F2, F3, F7, F12, F13): server frames up to 64 MiB are accepted (the 32 KiB library default killed the connection on any larger result, looping forever); every connection loss backs off, and the delay resets only after a session lasts 5s; token, dial and auth are bounded at 15s per attempt and `Close` cancels them; a peer that sends nothing for two heartbeats is redialed; `Close` wakes a `Connect` or redial sleeping in backoff; a second `Connect` on a running client is an error.

- **go-client can send an owner-only token edit** (IMP-097): `AdminClient.UpdateTokenOwner` patches `owner` without `tables`, leaving the allowlist unchanged. `UpdateToken`/`UpdateTokenWithOptions` still send `tables` as a full replace.

- **go-client in-memory idempotent replay no longer shares memory with callers** (F15): step results are deep-copied when cached and on every replay.

- **go-client in-memory idempotency fingerprint matches the server for `-0` and wide integers** (F14): integer literals that are `-0` or outside i64/u64 canonicalize as floats, so `-0` equals `0` and `100000000000000000000` equals `1e20`, as on the server.

- **The two idempotency corpus cases now fail when the behavior is wrong** (F15-CORPUS): an error case may carry `then`, run after the error code is asserted, and `"expect": "$prior"` compares a replay with the `priorTxn` result, ids included. All seven runners implement both.

- **An owner-scoped change feed now delivers the removal of the token's own rows** (RT-421): deletes were all omitted, so a scoped consumer kept phantom rows for good while `nextSeq` advanced past them. The log records each row's previous `ownerField` (new server-side column `changes.pre_owner`, added in place to existing databases, never serialized); deletes and reassignments away from the scope arrive as `delete` with no doc. TTL expiry on a table with `onDelete` children now reaches the change feed at all: that reaper branch published taps but wrote no log rows, and each expired row and its cascade now commit in one transaction. Deletes logged before this release stay omitted from scoped feeds.

- **`upsert` no longer counts rows the caller cannot see** (RT-480): on a non-unique or partial unique index the lookup ignored `ownerField`, `authorize` and the token owner scope, so 0, 1 and 2 foreign matches answered insert, `404` and `matched multiple`. Hidden rows are now absent from the lookup and the step inserts; a partial unique index still answers `409` when that insert collides. This changes the previous `404` for an upsert onto a hidden row on such an index; a full unique index keeps it.

- **`PATCH /admin/token` accepts an owner-only edit** (IMP-097): a body without `tables` was a `400` carrying serde's text. `tables` is now absent = unchanged, `null`/`[]` = unrestricted, applied in the same `UPDATE` as `owner`; a body with neither field answers `missing field: tables or owner`, and shape errors name the accepted fields.

- **An owner-scope PATCH now says so on every replica** (RT-460): the fan-out re-check ended the subscription with "token is not scoped for this table", the table-allowlist wording. It now answers "token owner scope changed; re-subscribe", as the replica that handled the PATCH does.

- **`idempotency_fingerprint` sorts object keys itself**: it relied on serde_json's sorted maps, so a consumer enabling `preserve_order` got a key-order-dependent fingerprint. The default-feature text is unchanged.

- **Owner-scoped tokens can no longer list every owner's schedules and workflow runs** (RT-440): `POST /api/schedules`, `POST /api/workflows/list` and their `/sync` twins returned all rows to a token with an `owner` and no table allowlist. They now answer `FORBIDDEN`, as schedule management and workflow cancel already did.

- **In-memory engines (all six clients)** answer `IDEMPOTENCY_MISMATCH` when an idempotency key is reused with a different transaction, as the server does; they replayed the first transaction's result. An equal transaction still replays, including one that differs only in `1` versus `1.0` or in object key order. The fingerprint text moved from the server into `par_rt_db_core::engine::idempotency_fingerprint`, unchanged, so the server and the Rust client share it. Semantics cases gain `op.idempotencyKey` and `op.priorTxn`, and `error-idempotency-key-different-payload` and `idempotency-key-equal-payload-replays` pin the rule in all seven runners.
- **ts-client docs** state that the server fingerprints a keyed transaction and rejects a different one with `IDEMPOTENCY_MISMATCH` (HTTP 409). The `mutate` comments and `docs/transaction-field-guards.md` said the opposite, and the HTTP client's comment sat on `mutateBatch`, which has no such options.

- **Kotlin in-memory idempotency treats `-0` and integers past 64 bits as the server does** (F14): they were left in integer form, so a retry the server replays answered `IDEMPOTENCY_MISMATCH` in memory. (`517e9b1`)

- **Kotlin `close()` during `connect()` no longer leaves a live socket** (F16): `connect()` stored the new session on a closed client and returned normally, and later requests hung. It now closes the session and throws `IllegalStateException`. (`978ddb1`)

- **Kotlin closes the session a redial opens while the client is closing** (U1). (`fc60899`)

- **Kotlin `authTimeoutMs` bounds the whole handshake** (F17): only the wait for the auth reply was covered, so a hung `tokens()` or dial stopped reconnection for good. The JDK transport also aborts a socket that opens just as its dial is cancelled. (`36a0424`)

- **Kotlin handshake timeouts surface as `WsClosedException`** (F22): the first `connect()` threw `TimeoutCancellationException`, which `launch` treats as normal cancellation and drops. `onError` now receives the same type on a redial timeout. (`8f9ac04`)

- **Kotlin keeps reconnecting when `tokens()` or the transport throws `CancellationException`** (F18): any non-timeout cancellation ended the manager although it was not cancelled, leaving live flows waiting forever. (`ffa443d`)

- **Kotlin `subscribe` and `watchChanges` survive a send on a dying socket** (F19): the transports throw a plain `IOException` there, which ended the flow instead of waiting for the replay. (`db85145`)

- **Kotlin `presence` collected while reconnecting waits for the replay** (F20): the failed join send ended the flow. (`26ab2e2`)

- **Kotlin detects a silent peer** (F21): the heartbeat ignored missing pongs and only noticed an already-closed socket. A connection with no inbound frame for three heartbeat intervals is now redialed. (`ed3b31a`)

- **Kotlin `updateToken` can edit the owner scope alone** (IMP-097): `tables` is now optional, and omitting it leaves the allowlist unchanged. (`77b510a`)

## [1.1.1] - 2026-12-23

### Fixed

- **rust-client** publishes every status transition even when no `status_receiver()` is held: `set_state` and `set_user` used `watch::Sender::send`, which stores nothing without a receiver, so `status()` kept reading a stale snapshot. `connect()` on an open session no longer publishes `Connecting`; the driver publishes that state when it dials
- **go-client**: `Connect` retries failed attempts (token provider, dial, or a transient `authErr` code) with the reconnect backoff until one succeeds or the context ends, instead of returning the first failure; only `UNAUTHORIZED` and `FORBIDDEN` return at once, so bound the context with a deadline. A call waiting for a reply when the connection drops or the client closes now fails with `wsclient.ErrConnectionLost` instead of waiting for its own context
- **kotlin-client** reconnects after an auth handshake that times out: `TimeoutCancellationException` is a `CancellationException`, and the redial loop's first catch rethrew it, so a redial whose auth frame was never answered ended the manager silently. The timeout is now reported through `onError` and retried with backoff, while cancelling the client's own scope still stops the loop
- **swift-client** resets its reconnect backoff after every successful session: the attempt counter was declared once and only ever incremented, so each later disconnect backed off from where the previous outage had left off, drifting toward the 15 s ceiling over the life of the client
- **python-client** ends a handshake the server never answers at the auth deadline and revives after a rejected credential: `_await_auth` checked its deadline only between frames, so an open socket that sent nothing held the handshake indefinitely; it is now a transient failure. After a terminal credential rejection `connect()` starts a fresh driver once `get_token` yields a valid token (before, only `close()` cleared the stopped driver), and first rejects whatever was still queued so nothing runs under a credential it was not made with
- **rust-client** no longer sends loopback requests (or their bearer token) through an `http_proxy`: `RtDbHttpClient`/`RtDbAdminClient` build their reqwest client with `.no_proxy()` for loopback hosts (`localhost`, `127.0.0.0/8`, `::1`, including IPv4-mapped forms), and `RtDbHttpClient` gains a `from_parts` client-injection constructor. Remote hosts keep reqwest's proxy behavior (`rust-client/src/http_common.rs`, `http/client.rs`, `admin/mod.rs`, `0a1942e`; filed by kanban-tui adversarial review).
- **rust-client** WebSocket reconnect/subscription fixes: dropping one of two handles for the same query no longer sends a wire unsubscribe that kills the surviving subscription; the backoff attempt counter resets after a successful session and handle drops during backoff are applied rather than lost; and a transient `authErr` during the handshake (any code other than `Unauthorized`/`Forbidden`) retries instead of permanently stopping reconnects (`rust-client/src/ws/driver.rs`, `ws/server_msg.rs`, `8bbfdc4`; filed by kanban-tui adversarial review).
- **All SDKs agree on when a handshake `authErr` ends reconnects**: only `UNAUTHORIZED` and `FORBIDDEN` (the server's `4401` close set) condemn the credential. The TypeScript, Python and Swift clients treated every `authErr` as terminal, so a transient rejection (rate limit, unknown database, unsupported protocol version) stopped reconnects for good; they now back off and redial, and in the TypeScript client such an attempt counts toward `"unreachable"`. The Go and Kotlin clients had the opposite divergence and redialed after a genuine credential rejection: on a redial, those two codes (or a bare `4401` close) now stop reconnecting, fail every live subscription and feed with that error, and make later calls fail with it, so a rejected client must be rebuilt. The Python client also backs off after its other failed handshakes (a non-`4401` close before `authOk`, and the auth deadline), which redialed immediately (`ts-client/src/client.ts`, `python-client/src/par_rt_db/ws_client.py`, `swift-client/Sources/ParRtDbClient/WsClient.swift`, `go-client/wsclient/client.go`, `kotlin-client/src/main/kotlin/dev/parrtdb/ws/RtDbWsClient.kt`).
- **rust-client** queues calls made without a session instead of dropping them: a `mutate`, schedule or workflow call issued during reconnect backoff, or while `get_token` returns `None`, woke the driver and was then discarded, so the caller got `client is closed` for a live client. Such calls now stay pending and are sent after the next successful handshake. The three per-kind queues are one, so replay keeps call order across mutate, schedule and workflow calls, and a failed replay send puts the call back at the front. Also caller-visible: calls still waiting when the server rejects the credential mid-handshake fail with `authentication failed`; a call refused after a `4401` has its optimistic overlay reverted; `close()` during a handshake no longer lets queued calls be sent. The queue has no size limit or expiry. The rule is documented in `rust-client/src/ws/mod.rs` ("Calls made without a session") and `rust-client/README.md`.

Adversarial round-6 fix train (11 findings on build `206a17bd` / v1.1.0, all in the PA-008 owner-scoped-token boundary; report: par-artifacts `01a29fa5`):

- **Read paths now apply the owner scope** (RT-291/RT-292/RT-293/RT-294): the durable change feed over HTTP (`http_api/changes.rs`) and WebSocket (`ws_feed.rs`) and the `vectorSearch`/`hybridSearch` terminals (`query/search.rs`) filtered rows only by the machine-token table allowlist, not the owner scope, so an owner-scoped token read every owner's rows (and ownerless-table rows) through those surfaces. All four now apply the same owner-scope row predicate and ownerless-table refusal as `/api/query`: the feed shares one `op_visible_to_owner_scope` helper (ownerless-table ops and foreign-owner post-images are omitted, as are deletes whose row a scoped token could never see), and the search terminals append the `ownerField = scope` predicate the query window and tsquery tail already carried.
- **Control-flow surfaces refuse owner-scoped tokens unconditionally** (RT-310/RT-311/RT-312): `refuse_owner_scope_control_flow` was gated behind a non-empty tables allowlist, so an owner-scoped token (which has no allowlist) slipped past it on external-schedule claim/finalize (`http_api/schedule.rs`), schedule manage/cancel/pause/resume (`authorize_job_scope`), and workflow signal/cancel (`http_api/workflow.rs`, `workflows.rs::signal_guarded` — the shared HTTP+WS chokepoint), letting it drive foreign jobs whose txns commit as the bypass principal. The refusal now fires regardless of the allowlist on every claim/finalize/manage/signal/cancel entry point.
- **An owner-scope PATCH now ends the token's live subscriptions** (RT-330/RT-420): `revoke_token_subs` routed through the table-allowlist predicate with an empty allowlist, which `table_in_scope` treats as unrestricted, so it matched and ended nothing — a scoped token kept streaming foreign owners' rows after its scope changed. It now ends every subscription of the token via `all_token_keys`, and the fan-out liveness recheck (`subs/liveness.rs::token_scope`) re-reads each token's live owner scope (`auth::tokens::live_owner_many`) and drops subscriptions whose subscribe-time scope no longer matches, so the documented cross-replica "next fan-out" revocation holds on every replica (`subs/mod.rs`, `subs/liveness.rs`, `auth/tokens.rs`).
- **Error-code and strictness parity** (RT-360, IMP-080): a standalone `POST /api/schedule` naming an undeclared table answered `400 BAD_REQUEST` while the in-txn schedule step and the workflow surfaces answered `404 NOT_FOUND`; `scheduler::enqueue` now answers the same 404 (`scheduler.rs`). `POST /admin/merge-users` gains `deny_unknown_fields`, matching every sibling admin mutation (`admin/merge.rs`).

Pinned by `server/tests/adv_r6_{readscope,controlflow,revocation,lows}.rs`; the round-5 `adv_r5_schema::rt267_*` assertion was updated to the unified 404.

## [1.1.0] - 2026-12-22

### Added

- **Owner-scoped machine tokens** (PA-008, the capability behind a real per-owner boundary for multi-tenant consumers): `POST /admin/mint-token` accepts an optional `owner` (non-empty, ≤128 chars, no control characters) minting a token that sees and touches only rows whose `ownerField` value equals the scope, on every table it covers — reads filter silently, direct-address writes (`patch`/`replace`/`delete`/`upsert` update) on another owner's row answer the same `NotFound` a missing row answers (IMP-008 existence hiding), `patchByQuery`/`deleteByQuery` match only visible rows, inserts stamp an absent ownerField with the scope and refuse a payload naming another owner, and owner-partial patches cannot transfer ownership (`ownerField` stripped server-side). Fail-closed boundaries: a scoped token is refused outright on tables without an `ownerField`, and schedule/workflow steps **and** the standalone enqueue surfaces (`POST /api/schedule`, `POST /api/workflows`, WS frames, external-job transitions) are refused — their jobs fire as bypass, which would hand the token a way out of its boundary. Legacy tokens (`owner` omitted at mint) keep byte-identical full-access semantics; `PATCH /admin/token/{id}` gains a tri-state `owner` (absent = unchanged, `null` = clear, string = set — a scope change revokes the token's subscriptions so clients re-subscribe under the new scope); `GET /admin/tokens` rows carry `owner` when set (omitted = legacy kind, the same convention `hostCapability` uses, so strict published decoders survive the additive field). `Principal::Machine`/`PrincipalCtx` carry the scope with a live per-op re-read through `principal_ctx_live`; the additive `owner` column rides the `rtdb_auth` bootstrap v12 migration (`db/bootstrap.rs`). Pinned by `server/tests/owner_scoped_tokens_test.rs` (`162ce861`, SDK mirrors `438a87db`, PATCH tri-state fix `a6afcd10`) (10 tests: mint/kind recording, per-table read filtering, foreign-row NotFound, ownership-transfer block, insert stamp/refuse, by-query scoping, ownerless-table refusal, legacy passthrough, schedule/workflow refusal, PATCH set/clear/absent); admin `owner` mirrors landed in all six SDKs.

## [1.0.5] - 2026-12-22

### Added

- `GET|PATCH /admin/db/{db}/verified-email-access` opts a single database in to admitting every principal with a verified email beside the exact allowlist: default off on every database (existing databases unchanged), read live per op so disabling it denies previously admitted users on their next op while exact allowlist entries keep admitting; guests (anonymous principals) still require the separate anonymous toggle, and per-owner row isolation is unchanged (`auth/mod.rs`, `admin/dbs.rs`, `db/bootstrap.rs`; Plot Pals ask).
- Security-relevant admin control-plane mutations write audit rows when `RTDB_AUDIT_LOG_ENABLED=true`: `PATCH /admin/config`, the verified-email and anonymous toggles, allowlist add/remove, and token revocation each record actor, action and before/after under `source=admin`, `table=_admin` (`audit.rs`, `admin/*`, `8bb9396`).

### Fixed

Adversarial round-5 fix train (33 findings on build `04c845d0`; report: par-artifacts `01a29cf5`):

- delete-db answers and deletes with no share-grants table ever minted; a quiesced database answers `409` instead of hanging while holding the bootstrap lock; deleting a database removes its webhooks and deliveries; duplicate create-db names are rejected before the quiesce wait (`db/lifecycle.rs`, `42408ae`).
- `patch`/`replace`/`upsert`-update/`patchByQuery`/`adjustCounter` keep the stored `ownerField` — a collaborator can no longer steal ownership over HTTP or WS; `merge-users` validates the target user before restamping (`txn/stamp.rs`, `txn/steps.rs`, `merge.rs`, `305170a`).
- Webhook delivery is fair under backlog: candidates order round-robin over webhooks, permits stay reserved for healthy receivers, url/secrets/pause re-read per row, clean full batches redispatch immediately, delivered rows stamp their delivery time, edits normalize `events`, the SSRF denylist covers special-use ranges, malformed delivery knobs warn with the knob name, and under `RTDB_MULTI_INSTANCE` only the lease holder delivers (`webhook.rs`, `f7707e0`).
- An idempotency key is marked only after the rate check admits it, so a rate-limited mutate no longer exempts its key on resubmit; bulk delete refuses `insertOnly` tables with `SCHEMA_VIOLATION`; the admin access-toggle PATCH routes reject unknown JSON fields; bodies over 2 MiB answer `413 PAYLOAD_TOO_LARGE` naming the limit (`rate_limit.rs`, `http_api/`, `committer/arms/bulk.rs`, `a77c9fd`).
- Interrupted backups leave no truncated dump listed as current (atomic `.partial` + rename); GIF data without an image frame answers `NotImage`; image transforms honor EXIF orientation; withheld or failed live-query pushes mark the subscription dirty and retry with backoff; export/import keeps soft-deleted rows deleted (`backup.rs`, `image_transform.rs`, `subs/mod.rs`, `snapshot.rs`, `7d31ec0`).
- Schema/restore that drops a table prunes and revokes scoped-token allowlists in the same transaction; adding a required field over rows lacking it answers `SCHEMA_VIOLATION` unless the same push declares ttl on the field (its backfill is synchronous); schedule and workflow creates validate their step tables against the schema; `renameTable` moves webhook table filters; dropped tables disable their webhooks; restore-schema rejects unknown body fields (`ddl.rs`, `scheduler.rs`, `workflows.rs`, `committer/arms/migrate.rs`, `admin/schema_ops.rs`, `c74d346`).
- Round-5 follow-ups: `schedule`/`startWorkflow` steps inside a mutate transaction now reject undeclared tables like standalone creates (`txn/auth.rs`, `c8542c4b`); a schema/restore applying the same required-field rule as push answers `SCHEMA_VIOLATION` over rows that lack the field (same ttl exemption, and a rejected restore captures no history row) (`ddl.rs`, `committer/arms/schema.rs`, `ad99741c`); on `authorize`-rule tables without `ownerField`, updates no longer stamp the caller's id into `$user`-compared fields — a caller admitted by another predicate branch can no longer claim the row by writing it (`txn/stamp.rs`, `txn/steps.rs`, `7880aaa4`); webhook health is stored per webhook (`rtdb.webhooks.last_attempt_ok`, bootstrap v3) so reserved delivery permits survive restarts, with untried webhooks keeping a floor of the reserve (`webhook.rs`, `db/bootstrap.rs`, `27d30b73`); the dashboard audit page styles admin audit ops (`72e8631d`); `$email`-compared `authorize` fields stamp the caller's authenticated email on insert and survive foreign updates, matching the `$user` rule (`a5074ec3`).

## [1.0.4] - 2026-12-19

### Fixed

- `POST /admin/db/{db}/schema/restore` enforces the absolute `maxTablesPerDb` cap: a restore target over the live cap is `507 QUOTA_EXCEEDED` (counted on `rtdb_quota_rejections_total{kind=tables}`) even when it is no larger than the live schema, and a rejected restore captures no history row — push/migrate/import already enforced the cap; restore was the one unwired schema-admission path (`committer/arms/schema.rs`, `eb21830`).

## [1.0.3] - 2026-12-19

### Changed

- A `subscribe` whose initial result would take a connection's live query results past the 16 MB outbound cap is answered with `subscribeErr` (`PAYLOAD_TOO_LARGE`) and the connection stays open with its existing subscriptions. Before, the subscribe was accepted and the first write that fanned out to every subscription closed a reader that was keeping up with `protocolErr` and `4400`. A single result over the cap, which used to close the connection, is refused the same way (`ws.rs`, `subs/`, `committer/arms/subscribe.rs`, `bf44b39`).

### Added

- `GET /healthz` carries `hot_overridden`, the names of the `RTDB_*` hot-config knobs a persisted `rtdb_config` row (or a live `PATCH /admin/config`) pins away from their env values. Names only, never values, and the field is omitted when nothing is overridden (`health.rs`, `config/hot.rs`, `8effb02`).
- A wrong Postgres password fails boot with a plain-language message naming `RTDB_DATABASE_URL` (SQLSTATEs `28P01`/`28000`) instead of sqlx's protocol text; any other connect failure keeps the underlying text (`db/connect.rs`, `main.rs`, `8effb02`).

### Fixed

- Query `lookups` authorize every joined table against the machine token's `tables` allowlist (403 `FORBIDDEN`), over HTTP one-shots and WS subscriptions alike; a lookup whose table later leaves the allowlist fails at recompile (`query/lookup.rs`, `query/terminals.rs`, RT-075, regression of RT-043, `61b7b84`).
- Live WS change feeds re-read the token allowlist per batch: a narrowed token's de-scoped tables stop streaming, a feed whose requested tables leave the allowlist ends with `feedErr FORBIDDEN`, and a widened allowlist resumes delivery (`ws_feed.rs`, RT-076, regression of RT-043, `ee8a7ab`).
- `/admin/stream` announces `{"kind":"lagged","missed":n}` to a lagging reader and keeps streaming; a closed broadcast answers `1001 Going Away` instead of an abnormal drop (`admin/observability.rs`, RT-077, regression of RT-044, `ee8a7ab`).
- Under `RTDB_TRUSTED_PROXY=true` every client-ip-keyed limiter also charges a peer-address bucket at ten times the route's per-IP limit, so rotating `X-Forwarded-For` no longer escapes the admin-login, storage-serve, share-read, anonymous-mint, enroll or revoke/verify limits (`rate_limit.rs` and call sites, RT-090, RT-122, RT-124, RT-172, regression of RT-049, `0e41015`).
- `RTDB_RATE_LIMIT_EXEMPT_DBS` entries are lowercased and validated at boot; an impossible entry fails boot naming the variable (`config/limits.rs`, IMP-035, `0e41015`).
- NUL inside transaction document bodies answers the same `SCHEMA_VIOLATION` code and message as the WS write seam; non-document NULs keep `BAD_REQUEST` (`http_api/mod.rs`, RT-166, `0e41015`).
- Webhook delivery caps each webhook at ten rows per tick and releases the permit after one attempt, so hanging receivers cannot starve other webhooks; rows of one webhook keep their order behind a retrying head; `events` lists containing `*` match every kind and normalize on write (`webhook.rs`, RT-130, RT-133, RT-135, regression of RT-067, `84547f5`).
- Delivered webhook outbox rows prune after `RTDB_WEBHOOK_DELIVERY_RETENTION_DAYS` (default 7, 0 keeps forever) and failed rows after 30 days; after `rotateSecret`, deliveries for `RTDB_WEBHOOK_SECRET_OVERLAP_MINUTES` (default 1440) carry `v1=<new>,v1=<old>` signatures (`webhook.rs`, IMP-038, IMP-039, `84547f5`).
- Pushed schemas reject unknown keys on every container (`SchemaDef`, `TableDef`, `IndexDef`, `TtlDef`, `VectorIndexSpec`) instead of silently dropping them (`core/src/schema.rs`, RT-106, regression of RT-066, `de7a59a`).
- Computed `int64` fields accept `cast(..., toInt64(...))`, and stamp and backfill normalize integral results to canonical decimal strings on every write path (`schema/computed.rs`, `schema/validate.rs`, `txn/stamp.rs`, `migrate/backfill.rs`, RT-164, `de7a59a`).
- `renameTable` rewrites machine-token `tables` allowlists in the same transaction and `dropTable` prunes entries, revoking tokens whose allowlist empties (`migrate/apply.rs`, RT-107, `de7a59a`).
- `changeType` accepts optional sources (an optional target is required, explicit nulls stay null), and cast errors name the wire spellings (`migrate/plan.rs`, `migrate/apply.rs`, RT-108, `de7a59a`).
- `/api/mutate-batch` and `/api/query-batch` charge one rate-limit unit per entry and are denied whole with 429 when the batch exceeds a window's remaining budget; a slot that fails to deserialize answers per-slot `BAD_REQUEST` instead of failing the batch (`http_api/data.rs`, `rate_limit.rs`, RT-120, RT-140, `de7a59a`).
- Re-subscribing a queryId a connection already holds no longer counts against `maxSubsPerDb`; the subscription cap holds across replicas under `RTDB_MULTI_INSTANCE` via heartbeat-published counts, as does the storage cap via a live usage measure (`committer/arms/subscribe.rs`, `quota.rs`, RT-121, RT-125, RT-126, `de7a59a`).
- Share-grant signed URLs carry a grant reference that is checked against the live grant on every serve, so revoking a grant revokes its URLs; `ttlSeconds <= 0` answers 400, and a public share read whose database is gone answers the uniform 401 (`http_api/share.rs`, `http_api/storage.rs`, RT-131, RT-132, RT-134, `de7a59a`).
- `RTDB_STORAGE_REQUIRE_SIGNED_URLS` rejects boolean-lookalike entries at boot; the image pixel budget is sized from the decoded color type, so 16-bit sources get the full pixel cap (`config/storage.rs`, `image_transform.rs`, RT-109, RT-141, `de7a59a`).
- `POST /auth/anonymous` requires a `db` whose anonymous-access toggle is on (`auth/provider/session.rs`, RT-173, `de7a59a`).
- An `onDelete:restrict` conflict redacts a hidden child's id unless the caller can see it, and `onDelete:cascade`/`setNull` skip children the deleting principal cannot see; system paths keep the documented crossing (`txn/cascade.rs`, RT-150, RT-151, regression of RT-059, `de7a59a`).
- Scheduled transactions record their enqueuer token and refuse to fire when it is revoked, expired, or narrowed out of the job's tables; the admin schedules list exposes `enqueuerToken` and filters by `?token=` (`scheduler.rs`, `committer/arms/scheduled.rs`, IMP-050, `de7a59a`).
- A duplicate `POST /admin/create-db` answers 409 `CONFLICT` (`db/lifecycle.rs`, IMP-041, `de7a59a`).
- A 2xx IdP body that fails to decode answers 400 as an IdP rejection instead of the retryable 503 (this also covers the JWKS fetch); generic OIDC `email_verified` matches the documented exact string; presence room names reject control characters; an attributable WS mutate frame whose step fails to deserialize answers `mutateErr` instead of closing the socket (`auth/provider/mod.rs`, `auth/oidc.rs`, `ws.rs`, RT-091, RT-174, RT-182, IMP-049, `de7a59a`).
- `DROP DATABASE` prunes the dropped database's share-grant rows (`db/lifecycle.rs`, `de7a59a`).

- The remaining boot knobs validate strictly: `RTDB_PORT=0`, a non-origin `RTDB_PUBLIC_URL`, a malformed `RTDB_COOKIE_SECURE`/`RTDB_OAUTH_LOGIN_CSRF` boolean and a negative `RTDB_TTL_BATCH` all fail boot naming the knob (`config/mod.rs`, RT-109, `b5f4e34`).
- A stored subscription whose `lookups` join a table later removed from the token's allowlist goes out-of-scope through the same RT-043 paths instead of leaking the joined table's values (`subs/liveness.rs`, `b5f4e34`).
- All six client SDKs' in-memory engines mirror the server's int64 semantics: integral computed results on `int64` fields stamp as decimal strings, `Cast::ToInt64` pushes as the Int64 kind, and grouped aggregate keys over int64 columns emit decimal strings; the TypeScript SDK's anonymous sign-in posts `{"db": ...}` like the server now requires, and the Python admin client accepts the optional `enqueuerToken` on schedules (`ts-client`, `rust-client`, `python-client`, `go-client`, `kotlin-client`, `swift-client`, RT-164, RT-105, RT-173, IMP-050, `5f951b1`).

- `maxTablesPerDb` rejects only a push or migrate that would grow the database past the cap: table-count-neutral schema work (an identical re-push, a rename, an index add) on an already-over-cap database is admitted, mirroring the delete-only rule for the storage cap (`schema/validate.rs`, `admin/dbs.rs`, `committer/arms/migrate.rs`, RT-123).
- A paginated query whose cursor carries a number-spelled value for an int64 keyset column answers `BAD_REQUEST` requiring the canonical decimal string, as the corpus pins (`query/terminals.rs`, RT-165).
- Unauthenticated `/api/*` calls answer `401` before any body parsing (auth-first middleware on the API router; `/share/{token}` keeps the grant token as its credential) (`http_api/mod.rs`, IMP-027).
- Webhook rows of one webhook deliver in commit order across a failed attempt: the retry-tick selection ordered a retried head after its followers; groups now order by delivery id (`webhook.rs`, RT-133, `de7a59a`, `31d0466`).

## [1.0.2] - 2026-12-18

### Fixed

- A WebSocket connection whose queue is empty but whose next frame alone exceeds the 16 MB outbound ceiling is sent `protocolErr` (`PAYLOAD_TOO_LARGE`) and closed with `4400` at once, instead of staying open until the client sent another frame (`ws.rs`, RT-074).
- Documentation now matches the server where round 3 found it wrong: the workflow cancel response shapes (RT-062), the external-job patch example (RT-063), the signed-url route's admin-key access (IMP-017), the `RTDB_SUBS_VERIFY_SKIP_EVERY` knob and the `rtdb_subs_*` metrics (IMP-021), and the int64 aggregate result forms (RT-065).
- The Kotlin SDK's in-memory engine requires the canonical decimal spelling of int64 values for document writes, `eq` binds, cursors, the `toInt64` migration cast and the constraint compare, like the server. `parseFieldType` already rejected unknown keys on scalar tags; tests pin it. (`kotlin-client`, RT-052, RT-066).
- The Go SDK's in-memory engine requires the canonical decimal spelling of int64 values for document writes, filter and `eq` binds, the `toInt64` cast and the constraint compare, like the server. `changeType` parses its `to` type before the table, field and cast checks, as the TypeScript engine does. (`go-client`, RT-052, RT-066).
- The Swift SDK's in-memory engine requires the canonical decimal spelling of int64 values for document writes, `eq` binds, cursors and the `toInt64` migration cast, like the server. Its corpus runner counts a schema that fails typed decoding in a `pushError` case as the failed push. (`swift-client`, RT-052, RT-066).
- The Python SDK's in-memory engine requires the canonical decimal spelling of int64 values for document writes, `eq` binds, cursors, the constraint compare and the `toInt64` migration cast, like the server. Its corpus runner maps a pydantic validation error to `BAD_REQUEST`, as it already did for query parsing. (`python-client`, RT-052, RT-066).
- The Rust SDK's in-memory engine requires the canonical decimal spelling of int64 values for document writes, `eq` binds, cursors and the `toInt64` migration cast, like the server. Its corpus runner treats a schema that fails typed decoding in a `pushError` case as the failed push, so the new scalar-type key cases run instead of panicking. (`rust-client`, RT-052, RT-066).
- The TypeScript SDK's in-memory engine requires the canonical decimal spelling of int64 values and rejects unknown keys on scalar field types at schema push and on a `changeType` target, like the server. Eight new wire-corpus cases pin both rules for every implementation. (`ts-client`, RT-052, RT-066).
- Without `RTDB_MULTI_INSTANCE` the server takes one session-level advisory lock at boot, keyed on the database name and `RTDB_PUBLIC_URL`; a second process on the same deployment exits non-zero naming the flag instead of running a second committer, and a process that loses the lock to another one shuts down instead of serving. This costs one Postgres connection per process (`single_instance.rs`, RT-073).
- The ownership-lease takeover warning is logged once per failover, not once per stale in-flight forward (`committer/registry.rs`, IMP-022).
- The server logs a warning at boot while `RTDB_TRUSTED_PROXY=true` and `RTDB_TRUSTED_PROXY_CIDRS` is empty, because forwarding headers are then trusted from every peer (`main.rs`, RT-049).
- API-prefixed paths answer the JSON 404 in every spelling, including wrong case, percent-encoding, `//` and dot segments (`/API/query`, `/api%2fquery`, `/%61pi/query`), instead of the SPA shell (`lib.rs`, RT-053).
- Non-GET methods on static and SPA paths answer a JSON `METHOD_NOT_ALLOWED` envelope, the immutable cache header is set only on successful responses, and `/version.json` is always revalidated (`lib.rs`, RT-054).
- `RTDB_ANONYMOUS_SESSION_TTL_DAYS` outside 1..3650 fails boot with a clear error instead of booting with dead-on-arrival anonymous sessions (`config/mod.rs`, RT-056).
- The shipped compose rotates container logs (`json-file`, 50 MB × 5 files) for the `server` and `postgres` services (`docker-compose.yml`, RT-072).
- A restore keeps the target deployment's hot config: the restored database's `rtdb_config` row is replaced with the live database's row, or removed when there is none, so a dump can no longer change origins, quotas or rate limits (`backup.rs`, IMP-020).
- The JSON Schema export's int64 pattern is the canonical spelling, `^(0|-?[1-9][0-9]*)$`, matching what the server accepts (`schema/json_schema.rs`, RT-052).
- The canonical int64 rule also governs `eq` and filter binds on int64 fields (`+5` and `05` answer 400 `BAD_REQUEST` instead of matching) and the `changeType` `toInt64` coercion of a string, on the server as in every client engine (`dsl.rs`, `query/filter.rs`, `migrate/backfill.rs`, RT-052).
- Narrowing a machine token's `tables` with `PATCH /admin/token/{id}` ends that token's live WebSocket subscriptions on the de-scoped tables with `subscribeErr` `FORBIDDEN`, and every push re-checks the live allowlist before it goes out, so rows of a table that just left the allowlist are never delivered (`subs/liveness.rs`, `subs/mod.rs`, `admin/tokens.rs`, RT-043).
- The WebSocket twins of schedule list, pause, resume and cancel and of workflow list and cancel enforce the token's table scope, like their HTTP routes (`ws.rs`, RT-061).
- A same-owner storage dedup hit reports the stored blob's content type instead of echoing the new request's, and it is no longer charged against `RTDB_MAX_STORAGE_BYTES_PER_DB`: an over-quota re-upload of bytes the same owner already stored returns the existing blob (`storage.rs`, `http_api/storage.rs`, RT-055, RT-057).
- A truncated or corrupt PNG or WebP requested with an image transform is served raw, as GIF and JPEG already were, instead of answering 500 INTERNAL (`image_transform.rs`, RT-071).
- `idempotencyKey` is limited to 256 bytes on every mutate path, HTTP and WebSocket; a longer key answers 400 `BAD_REQUEST` instead of a 500 from a Postgres index-size error (`txn/admission.rs`, `http_api/data.rs`, RT-058).
- `upsert` and `upsertMany` on a unique key held by another user's hidden row answer the same id-free `404 NOT_FOUND` a missing row gets (`txn/steps.rs`, RT-059).
- `IDEMPOTENCY_MISMATCH` names the escaped key, truncated to 64 characters, and no longer echoes the scoped key tuple or the token id; numerically equal JSON numbers such as `1` and `1.0` count as the same payload (`committer/arms/mutate.rs`, `txn/mod.rs`, IMP-016).
- `migrate` `setDefault` validates its value against the field's type and constraints at plan time, so a wrongly-typed default such as `"abc"` for an `int64` field is rejected before any row is touched (`migrate/plan.rs`, RT-060). Typed `evalExpr` arithmetic rejects a literal zero divisor and non-numeric operands at plan time, and a runtime SQL error (division by zero, value out of range) answers 400 instead of 500 (`migrate/plan.rs`, `migrate/apply.rs`, `value_expr.rs`, RT-064).
- A schema push rejects unknown keys on scalar field types: `{"type":"int64","optional":true}` used to be accepted and stored as a required field (`core/src/schema.rs`, RT-066).
- An `int64` value must be the canonical decimal spelling of its number: `+5`, `005`, `-0` and similar forms are rejected with `SCHEMA_VIOLATION` instead of being stored and returned verbatim (`schema/value.rs`, RT-052).
- A table-scoped machine token can no longer list, pause, resume or cancel scheduled jobs, or list or cancel workflow runs, whose steps touch tables outside its allowlist: every verb checks the stored transaction against the live allowlist and answers 403 `FORBIDDEN` on a miss, and the list routes return only in-scope entries (`http_api/schedule.rs`, `http_api/workflow.rs`, RT-061).
- `POST /admin/mint-token` and `PATCH /admin/token/{id}` share one validator for token restrictions: `tables` entries must be declared in the database schema (400 naming the table), the name is 1..128 characters without control characters, `expiresAt` must be in the future, and `null` means no restriction on both routes (`auth/tokens.rs`, `admin/tokens.rs`, IMP-015).
- A WebSocket connection dropped for exceeding the outbound backlog caps now first receives a `protocolErr` (`PAYLOAD_TOO_LARGE`) and close code 4400 instead of an abnormal 1006. A token revoked while a subscription is live gets `authErr` (`UNAUTHORIZED`) and close 4401, and invalid UTF-8 in a text frame gets `protocolErr` (`BAD_REQUEST`) and close 4400 instead of a dropped TCP connection (`ws.rs`, RT-044, RT-045, RT-046).
- `presenceErr.room` is truncated to the room-name cap instead of echoing an oversize name back (`presence/mod.rs`, IMP-019).
- `GET /auth/{provider}/begin` answers 503 `OVERLOADED`, not 500, when the pending-login-state cap is reached, and a second bucket keyed on the direct peer address (ten times `RTDB_RATE_LIMIT_OAUTH_BEGIN_PER_IP_RPM`) bounds a caller that rotates `X-Forwarded-For` (`auth/provider/begin.rs`, RT-049).
- An identity provider outage during a login callback (transport error, timeout, 5xx) answers 503 `OVERLOADED`; an IdP rejection stays 400. A provider denial redirect (`error` without `code`) settles the login state and answers a generic 400 instead of a raw serde error (`auth/provider/mod.rs`, `auth/provider/callback.rs`, RT-048, RT-050).
- IdP response bodies are capped (64 KB, 256 KB for a JWKS document) and profile logins and names are stripped of control characters and truncated to 256 characters before storage (`auth/mod.rs`, RT-051).
- `GET /auth/me` no longer reports the GitLab or OIDC display name as `githubLogin` on an account that has GitHub linked: a non-GitHub login leaves the GitHub handle in place (`auth/mod.rs`, RT-047).
- Emails are validated instead of stored verbatim: an identity provider email that is blank, padded, or contains control or invisible characters is rejected rather than linked, and operator emails on `/admin/allowlist` and `/admin/admins` are trimmed and validated the same way (`auth/mod.rs`, `admin/login.rs`, IMP-014).
- Webhook delivery no longer stalls behind one slow receiver: deliveries to different webhooks drain concurrently while one webhook's rows keep their order (`webhook.rs`). Every POST carries an `X-Rtdb-Delivery-Id` header that stays the same across retries, so an at-least-once receiver can dedupe. Disabling a webhook pauses its queued deliveries until it is re-enabled, and delivery re-applies the URL policy: with `RTDB_WEBHOOK_ALLOW_HTTP=false` an existing `http://` or private-IP webhook fails with "delivery blocked" instead of being called (RT-067, RT-068, RT-069, RT-070).
- Webhook create and edit reject unknown body fields, a `table` that is not in the database schema, and URLs containing control characters; the stored URL is normalized (`admin/webhooks.rs`, IMP-018).

### Changed

- The idempotency fingerprint is computed over a canonical form (sorted keys, integral floats as integers). A keyed retry that straddles this deploy inside the dedup TTL answers `IDEMPOTENCY_MISMATCH` instead of replaying; a mismatch never applies the write twice (`txn/mod.rs`, IMP-016).


## [1.0.1] - 2026-12-16

### Added

- All six SDKs now expose machine-token schema reads, document share grants and generation-fenced write admission. Kotlin also supports optimistic subscriptions, HTTP change-feed iteration and the admin WebSocket stream.

### Fixed

- Both npm entry points now resolve to packaged files in development builds. Dashboard development still follows the local SDK sources.

## [1.0.0] - 2026-12-16

First stable release. Install the TypeScript SDK with `npm install @parcom/par-rt-db`,
the Python SDK with `pip install par-rt-db`, or the Rust SDK with `cargo add par-rt-db-client`.
SwiftPM resolves `1.0.0` from the repository root. Review the breaking changes
in the release candidate section below before upgrading from 0.1.0.

## [1.0.0-rc.1] - 2026-12-16

The npm package is now `@parcom/par-rt-db`. Update imports from `@par-rt-db/client`, including the `/react` subpath.

Everything below has landed since `0.1.0`. Entries are grouped Keep a Changelog
style; **Breaking** collects the changes that require a consumer edit or that
alter observable behavior on upgrade.

### Breaking

- **Writes denied by per-row `ownerField`/`authorize` answer `404 NOT_FOUND`,
  not `403 FORBIDDEN` (IMP-008).** The old split — a missing doc `404`, an
  existing-but-denied doc `403` — was a presence oracle: any caller could
  probe which document ids exist by diffing the two answers, undermining the
  read path's silent filter and the `expectVersion`/`expectAbsent`
  visibility gates. A denied write now returns the identical envelope a
  missing row returns (`404 NOT_FOUND`, `document '<id>' not found`), on
  every write path and transport; the transaction still aborts atomically.
  `403 FORBIDDEN` remains the TABLE-level denial (token not scoped,
  `insertOnly`, schedule/workflow scope). A client that branched on `403`
  for this case must branch on `404`; the behavior change is pinned by the
  updated `per_row_auth_test` suite.
- **Multi-instance lease-contested writes answer `503 OVERLOADED`, not
  `409 CONFLICT` (`963128b`, adversarial round 1 RT-041).** A write that
  raced the single-writer ownership handoff (a forward timed out and the
  takeover lost the race, or a submit landed on a demoted replica) used to
  reply `409 CONFLICT` "database ... is owned by another instance" — a code
  that invites no retry and reads like a unique-index conflict. It now
  answers `503 OVERLOADED` with a message saying the write's outcome is
  unknown and that resubmitting with the same `idempotencyKey` is safe
  (forwarded mutates already carry a server-minted key, ARC-003). A client
  that branches on `CONFLICT` for this case must branch on `OVERLOADED`;
  the WS `mutateErr` envelope carries the same code.
- **HTTP status and error-code changes from adversarial round 1 (RT-016,
  RT-019, RT-020, RT-035, IMP-007, IMP-012, IMP-013).** A consumer that
  branches on a status or a code sees these differences after upgrade: an
  upload over `RTDB_MAX_FILE_SIZE` is `413 PAYLOAD_TOO_LARGE` (was `400
  BAD_REQUEST`); a request during a Postgres outage is `503 OVERLOADED`
  (was `500 INTERNAL`); a NUL character in any string is `400 BAD_REQUEST`
  (was `500 INTERNAL`); an unknown path under `/api`, `/admin`, `/auth`,
  `/share` or `/storage/` is `404 NOT_FOUND` (was a 200 dashboard shell
  when `RTDB_STATIC_DIR` is set); a wrong method is `405
  METHOD_NOT_ALLOWED` with a JSON body (was an empty 405); a present but
  malformed `X-Rtdb-Protocol` header and a non-integer `ttlSeconds` are
  `400 BAD_REQUEST` (were silently read as version 1 and as the default
  TTL); axum's
  plain-text extractor rejections are JSON `400 BAD_REQUEST`. Two wire
  error codes were added (`METHOD_NOT_ALLOWED`, `PAYLOAD_TOO_LARGE`), so
  a client that switches exhaustively on the code type needs both cases.
  Each change is detailed under Changed.
- **WebSocket frame and close changes from adversarial round 1 (RT-024,
  RT-030, RT-042, IMP-005, IMP-010).** A consumer that branches on frames
  or close codes sees these differences after upgrade: a protocol violation
  on an authenticated connection is reported as a new `protocolErr` frame
  instead of `authErr` (the `4400` close is unchanged; `authErr` is now
  only a credential failure); a frame over 64 KB is refused with an error
  frame and `4400` instead of a bare disconnect; replies already owed to
  the connection arrive before that error frame; a frame-rate burst timed
  across a 10 s boundary is closed at the 201st frame instead of admitting
  up to 399; a subscribe refused by `RTDB_MAX_SUBS_PER_DB` sends no
  `queryUpdate` before its `subscribeErr`. A client that switches
  exhaustively on server frame types needs the `protocolErr` case; one that
  does not know it ignores it and sees the close. Each change is detailed
  under Changed.
- **Go DSL: `InsertIf` now returns `(Mutation, error)` (QA-008, `6a81591`).**
  A doc the JSON encoder cannot represent used to panic mid-builder; the
  error now returns instead, and the panic is confined to the new
  `MustInsertIf`. Update chained `.InsertIf(...)` call sites to handle the
  error or switch to `MustInsertIf`.
- **The trigram GIN for `search`'s `mode: "trgm"` is now opt-in per index
  (`trgm: true`, `fcc8ae7` — FEATURE_MATRIX #30).** Every search index used to
  pay for a second GIN (roughly doubling index storage) even when trgm mode
  was never used. An additive `trgm: bool` on `IndexDef` (omitted when false,
  following the `unique`/`search` flag convention) now gates trigram index
  creation; it is create-time-only and deliberately NOT compared in
  `detect_destructive_changes` (same treatment as `softDelete`). **Migration:**
  an index you call trgm-mode search against must declare `trgm: true` — add
  the flag and re-push the schema; otherwise the server rejects the query with
  `BAD_REQUEST` ("does not declare trgm: true"). A search index that predates
  the flag is grandfathered to `trgm: true` at push time when the incoming push
  still omits it, so existing schemas keep working unchanged.
- **Schedule/workflow manage operations are now creator-scoped (`cca12c3`,
  SEC-002).** Cancel/pause/resume on a scheduled job and cancel/signal on a
  workflow run were authorized only at the database level — any authorized
  user could operate on any other user's job. Machine tokens are unchanged; a
  User principal must now match the row's stored enqueuer (`NULL` enqueuer —
  system/machine — is `FORBIDDEN` for users), and `/admin/*` is untouched. The
  external claim and finalize surfaces reject User principals outright (the
  external worker is a machine token by design). Wire shapes are unchanged;
  users get new `FORBIDDEN` responses.
- **`POST /admin/import-db` requires an empty target database (`5b4af54`,
  ARC-002).** An import writes document tables directly, bypassing the per-db
  committer, so importing into a populated database raced the single-writer
  invariant. A target holding any row of the currently-pushed schema is
  rejected up front with `409 CONFLICT`. Legitimate callers (clone-db, backup
  restore, CLI round-trips) already target fresh databases.
- **`AggregateSpec.groupBy` always serializes on the wire (`39ea360`,
  ARC-007).** Extracting the shared `Query` into `par-rt-db-core` fixed the
  historical Rust-client divergence: `group_by` is now always present in the
  serialized aggregate (previously omitted when absent on one side), matching
  the Go client's shape. Clients strict-decoding aggregates must accept the
  always-present field; the wire-corpus pins it.

- **`sum`/`min`/`max` over an `int64` index field now return the exact decimal
  string instead of a JSON number** (FEATURE_MATRIX #13). The old projection
  put Postgres's exact `numeric`/`bigint` result through a JSON number — exact
  on the server only while the value fit `u64`, and silently rounded to f64 by
  every JS consumer past 2^53, which is precisely the loss the `int64` field
  type (and its decimal-string wire convention) exists to prevent. The
  aggregate expression now casts to `::text`, so the digits Postgres computed
  are the digits on the wire: `"27670116110564327421"`, not
  `2.7670116110564327e19`. `avg` over any numeric field is unchanged (JSON
  number — now documented as the f64 form, since a fractional mean has no
  int64 representation), `count` is unchanged, and a `number` field's
  aggregates are byte-identical to before. **Migration:** a consumer reading
  an int64-field aggregate must treat it as the decimal string the int64 field
  values already are — the same `toInt64()`/`fromInt64()` helpers (ts) or
  language int parse every other int64 read uses; a consumer that fed the old
  number into float arithmetic was already getting silently wrong totals.
  All five client in-memory engines mirror the exact-string forms
  (swift's engine also had int64 `avg` reducing decimal strings to 0 via a nil
  `doubleValue` — now parsed), and three wire-corpus semantics cases pin the
  output (`aggregate-int64-sum-scalar`, `aggregate-int64-multi-op-exact`,
  `aggregate-int64-avg-number`).
- **Google, GitLab, and generic-OIDC identity now keys on a stable
  provider-side subject instead of the email** (FEATURE_MATRIX #14). These
  three resolved logins through `INSERT … ON CONFLICT (email) DO UPDATE`, so a
  provider-side email change forked a second account on the next login while
  GitHub/Apple/Microsoft (which key on `github_id`/`apple_sub`/`microsoft_sub`)
  did not. `rtdb_auth.users` gains three nullable columns —
  `google_sub`, `gitlab_id`, `oidc_sub`, each with a partial unique index — and
  all six providers now share one three-step resolution in `auth::resolve_user`
  (subject match, else link a same-verified-email row whose subject is NULL,
  else insert). The `PROVIDER_COL_EMAIL` sentinel and its upsert path are gone.
  **Migration:** none — the columns are additive with no backfill, and an
  existing user's first login after upgrade takes the email-link step, adopting
  their row rather than forking it. **Behavior to note:** the login now *fails*
  when the provider returns no subject, rather than silently falling back to
  the email. Google's userinfo always carries `sub` and GitLab's
  `/api/v4/user` always carries `id`; a **non-compliant OIDC IdP that omits
  `sub` from its userinfo response** (OIDC Core requires it) will now get
  `403 "userinfo missing sub"` where login previously succeeded. Also, because
  an email change now follows the account instead of creating a new one, an
  email-based `rtdb_auth.allowlist` entry must be granted to the new address.
- **Signed storage URLs minted before this release stop verifying.** The HMAC
  now covers the transform parameters as well as `{id}.{exp}`, so one signature
  authorizes one render rather than every render of a blob (`signed_url.rs`,
  `image_transform.rs`, `http_api.rs`). The mint endpoint accepts transform
  params and echoes them into the URL it signs. **Migration:** re-mint any
  signed URL you have handed out or persisted; there is no compatibility window.
- **Database operations on a registered database whose Postgres schema is
  missing now answer `NOT_FOUND` instead of `INTERNAL`.** A wire-visible error
  code change. `db::load_schema` maps `3F000`/`42P01` on the `meta` read to "no
  schema", so every schema-loading committer arm, the scheduler, and the reaper
  report the database as absent rather than returning a generic 500. Clients
  keying retry logic on `NOT_FOUND` will now see it fire.
- **rust crate: `WorkflowStepSpec.txn` is now `Option<Transaction>`** so a step
  can carry an `awaitSignal` wait instead of a transaction. Migrate `txn: t` to
  `txn: Some(t)`, or use `WorkflowStepSpec::await_signal(name, timeout_ms)`.
  TypeScript, Python, and Swift consumers are unaffected beyond the new optional
  field.
- **Per-IP rate-limit buckets are namespaced by route.** Public storage reads,
  admin login, and anonymous token mint no longer share one per-IP minute
  bucket, so a client that was implicitly borrowing another route's budget will
  now be limited on its own. The `rtdb_auth.rate_counters` table schema is
  unchanged (the route folds into `key_text`), so multi-instance deploys need no
  migration.
- **A malformed hot-config env knob now fails boot (adversarial round 1
  RT-021).** The ten hot settings' env knobs (`RTDB_ALLOWED_ORIGINS`,
  `RTDB_SESSION_TTL_DAYS`, `RTDB_MAX_FILE_SIZE`, `RTDB_IDEMPOTENCY_TTL_MS`,
  `RTDB_MAX_TABLES_PER_DB`, `RTDB_MAX_STORAGE_BYTES_PER_DB`,
  `RTDB_MAX_SUBS_PER_DB`, `RTDB_CHANGE_LOG_MAX_ROWS`,
  `RTDB_RATE_LIMIT_PER_TOKEN_RPM`, `RTDB_RATE_LIMIT_PER_DB_RPM`) parsed with
  `unwrap_or(default)`, so a typo silently became the default — for the two
  rate limits `0`, i.e. unlimited, while `RTDB_IDEMPOTENCY_TTL_MS=-1` disabled
  mutation dedup outright. They now go through `env_parsed` like every other
  numeric knob and are held to the field rules `PATCH /admin/config` applies,
  which the handler and the env seed now share; boot exits naming the
  variable. PATCH responses are unchanged. **Migration:** a deployment that
  boots today on a value PATCH rejects must fix it before upgrading —
  `RTDB_SESSION_TTL_DAYS` below 1, `RTDB_IDEMPOTENCY_TTL_MS` at or below 0,
  `RTDB_MAX_FILE_SIZE` at 0 or above the 2 GiB hard ceiling (previously
  clamped silently), or a malformed `RTDB_ALLOWED_ORIGINS` entry. The error
  names the variable and the remedy.
- **`RTDB_STATIC_DIR=` (empty) now selects API-only in the shipped Compose
  file (adversarial round 1 RT-037).** The line read
  `${RTDB_STATIC_DIR:-/app/dashboard-dist}`, and `:-` substitutes on an empty
  value as well as an unset one — so the documented "override to `""` for an
  API-only deploy" was unreachable, and `.env.example`'s own blank
  `RTDB_STATIC_DIR=` served the console anyway. It is now
  `${RTDB_STATIC_DIR-/app/dashboard-dist}`: an empty value reaches the server
  and yields API-only, an absent line still yields the bundled console, and
  `env-drift-check` fails if the `:-` form comes back. The boot log also
  states which mode the server came up in, including a WARN when a configured
  directory does not exist (previously a silent 404). **Migration:** a
  deployment that copied `.env.example` verbatim and relies on the console
  must delete the blank `RTDB_STATIC_DIR=` line or set it to
  `/app/dashboard-dist`, or the console disappears on the next upgrade.
- **The legacy raw-SQL `evalExpr` is refused unless the server's database
  role is confined (adversarial round 1 IMP-001).** A migrate directive
  whose `expr` or `where` is a raw-SQL string now fails `400 BAD_REQUEST`
  whenever the role behind `RTDB_DATABASE_URL` is a superuser or holds a
  server-file/program role — including the shipped Compose, which connects
  as the cluster's bootstrap superuser. It used to run the caller's SQL as
  that role. The typed `ValueExpr` form is unaffected and no client wire
  type changes. **Migration:** move backfills to the typed form
  (`evalExprTyped` / `eval_expr_typed`), or run the server under a
  non-superuser role — a migration, not a setting; see Database role
  privilege in `deploy/README.md`. Also on that path, a raw-SQL statement
  Postgres rejects is `400` naming the SQLSTATE (was `500 INTERNAL`).

### Added

- **Operator console: social share card + new-version check with reload
  chip.** The dashboard SPA ships the launch-kit social surface (`1981c2e`:
  og-image, OG/Twitter/JSON-LD meta, robots) and a version check against
  `/version.json`: builds stamp `__APP_VERSION__` (short sha + UTC time) and
  emit `version.json` at the site root; a stale tab checks once at startup
  (a mismatch navigates once per remote version, loop-guarded via
  sessionStorage) and then every 5 minutes plus on tab re-focus, offering a
  dismissible "New version available · Reload" chip instead of silently
  running old JS. Dev builds and vitest skip the check. Server responses
  are unchanged; the SPA fallback already serves `version.json` as a static
  file with `Cache-Control: immutable`, which the poll's `no-store` fetch
  ignores.
- **Idempotency-key payload mismatch detection — new `IDEMPOTENCY_MISMATCH`
  wire code (IMP-004).** An idempotency key reused with a DIFFERENT payload
  used to silently replay the first mutation's result: the dedup table
  stored key → result with no request fingerprint. Each dedup row now also
  stores the canonical serialization hash of its transaction; a key reused
  with a differing fingerprint answers `409 IDEMPOTENCY_MISMATCH` naming
  the key — the fix is a new key, not a retry. Same-key/same-payload
  replays unchanged; rows written before the fingerprint column carry NULL
  and keep the pre-upgrade replay semantics. The key namespace is now the
  principal's stable identity (`[hostCapability, tokenId or userId,
  rawKey]`) instead of the token's tables allowlist, so an in-place token
  scope update (`PATCH /admin/token/{id}`) never shifts a key's identity —
  a keyed retry after the patch replays instead of re-executing. One new
  wire error code: a client switching exhaustively on the code type needs
  the new case; carried by `error-codes.json` and mirrored in all six
  clients' error-code types.
- **`PATCH /admin/token/{tokenId}` replaces a machine token's table scope in
  place (production ask, the-cube 2026-12-15).** A machine token minted with
  a `tables` allowlist could not gain a later-created table without minting
  a replacement and rotating the secret in every consumer — production hit
  exactly that (a game token scoped before a table existed answered `403
  FORBIDDEN "token is not scoped for this table"`). The PATCH takes
  `{ "tables": [...] }` as a full replace (`[]` = the documented
  no-restriction form), returns the updated record, rejects unknown fields
  (RT-017 strictness), and is admin-key only. The change is LIVE: WS
  principals re-read the allowlist per operation (`principal_ctx_live`
  mirrors the per-op freshness `authorize` already gives revocation), HTTP
  resolves fresh per request — open connections pick up the new scope
  without a reconnect. `expiresAt`/`readOnly`/capability edits are out of
  scope by design. Mirrored in all five admin clients.
- **`GET /admin/config` carries `hotSources`, per-field provenance for the ten
  hot knobs (IMP-003).** After any `PATCH /admin/config`, the persisted
  `rtdb_config` row is overlaid onto env on every boot — documented, but an
  operator editing an env knob and restarting saw no change with no signal.
  The boot WARN (landed with the ops shard) names the overridden knobs; the
  GET response now exposes the same information machine-readably:
  `hotSources.<field>` is `"env"` when the running value is what env alone
  would seed, `"persisted"` when the row diverges from the env seed (env
  edits to that knob are not in effect). A row value identical to the env
  seed is indistinguishable from no overlay and reports `"env"`. Additive
  sibling of the existing `hot` object, mirrored in all five admin clients
  (optional, so a newer client parses an older server).
- **Boot names every hot-config env knob a persisted row overrides
  (adversarial round 1 IMP-003).** Once any `PATCH /admin/config` has been
  applied, the `rtdb_config` row is overlaid on env at every boot —
  documented, but it left no trace in the log, so an operator who edited
  `RTDB_RATE_LIMIT_PER_DB_RPM` and recreated the container saw the old value
  with nothing to explain it. Boot now logs one INFO line when the row is
  applied and a WARN per knob that is set in env and differs from the row:
  `hot knob ignored on boot … knob=RTDB_RATE_LIMIT_PER_DB_RPM env_value=555
  persisted_value=0`. A knob that is unset in env is not reported. Per-field
  provenance in `GET /admin/config` (the finding's second half) is not in
  this change: the Python client strict-decodes that response
  (`extra="forbid"`), so an additive field there needs a six-client mirror.
- **Two new local checkall gates and pinned swift scanners (`4eb8afc`,
  ENH-056/ENH-057).** `changelog-check` fails when a user-visible commit
  since the recorded baseline lacks a `[Unreleased]` SHA citation or a
  `Changelog:` trailer, and `doc-path-check` fails when a living doc cites a
  source path that no longer resolves; both ship selftests. SwiftFormat
  0.64.8 and SwiftLint 0.65.1 are installed on CI from checksum-verified
  release zips instead of floating brew, with `make swift-tool-versions-check`
  keeping the local toolchain honest. The coverage gate's match step greps a
  temp file rather than a pipe: `grep -q` under `set -o pipefail` SIGPIPEs the
  writer on a matched stream larger than the pipe buffer, which misflagged
  covered commits nondeterministically.
- **Per-listener health on `/healthz` and Prometheus (ENH-058, `fc10430`).**
  Under
  `RTDB_MULTI_INSTANCE=true` the shared LISTEN driver (`notify::run_pg_listener`)
  now records each cross-replica listener's connected state, last change and
  reconnect count. `/metrics` gains `rtdb_listener_connected{listener}` (0 or 1)
  and `rtdb_listener_reconnects_total{listener}`, and `/healthz` gains an
  optional `listeners` map (`connected`, `since_ms`, `reconnects` per listener)
  that is omitted entirely in single-instance mode, so that body is unchanged.
  A listener disconnected longer than the new `RTDB_LISTENER_DOWN_DEGRADED_MS`
  (default 30000) adds `listener_disconnected` to `degraded_reasons`; the HTTP
  status stays 200. `rtdb_notify_write_set_reconnects_total` keeps rendering as a
  deprecated alias for one release. Additive wire change, no client change.
- **Unauthenticated-route allowlist test (ENH-059, `970be46`).**
  `server/tests/unauthenticated_routes_test.rs`
  probes every documented route-method pair with no credentials and pins the
  routes that answer with anything but 401/403 to an explicit `PUBLIC_ROUTES`
  allowlist, each entry carrying a reason; a new accidentally public route, or
  a regressed handler, fails the gate. `CLAUDE.md` points at the list instead
  of naming a single unauthenticated route.
- **`schemaRead` machine-token grant (`3bf06d7`).** An additive, opt-in grant
  on `POST /admin/mint-token` (`schemaRead: true`) that lets a machine token
  for one database read that database's schema through the four admin introspection GET routes
  (`/admin/dbs/{db}/schema`, `…/schema/json-schema`, `…/schema/history`,
  `…/schema/history/{version}`) without holding the admin key. The grant is
  GET-only (the routes sit on a dedicated router, so any other method falls
  through to 405), is re-checked against the live token row on every request,
  never crosses databases, and is denied outright for a host-capability
  restricted token. The data-plane schema GET is unchanged. Mirrored in all six
  clients' admin token options.
- **`POST /auth/session/verify` (`3bf06d7`).** An unauthenticated, read-only
  route that takes `{sessionId, revokeSecret}` and answers
  `{"status": "bound"}` when the pair matches a live bearer-mode session (row
  present, secret verified in constant time, not expired, not revoked) and
  `{"status": "unknown"}` for every other outcome, so a probe learns nothing
  about which sessions exist. It consumes and extends nothing. Rate limited per
  IP on its own route key (30 per minute), so verify traffic cannot exhaust the
  revoke route's budget. It lets a backend that holds a handed capability bind
  it to the session it validated instead of trusting the client.
- **`AuthedUser.sessionId` (`3bf06d7`).** A new additive, optional wire field on
  the validated user principal: the bearer-mode session's public identifier,
  populated only when the session row carries a stamped revoke capability.
  Cookie-mode and machine-token principals omit the key. It is the binding
  target `POST /auth/session/verify` checks. Mirrored in all six clients and
  pinned by the wire-corpus.
- **Committer watchdog (`8967400`, degradation hardening).** A background task
  samples the committer queue gauges every 10s and flips a degraded flag after
  six consecutive samples with queue-wait p99 at or above 5s. `GET /healthz`
  then reports `degraded_reason: "committer_queue_sustained_wait"` plus the
  sampled `committer_queue_wait_p99_us` and `committer_queue_depth`, and
  `/metrics` exposes `rtdb_committer_degraded` and
  `rtdb_committer_degraded_transitions_total`. Detection only: nothing sheds or
  restarts, and the HTTP status stays bound to Postgres reachability so
  probers and the container healthcheck keep treating the route as alive. See
  the "Degradation watchdogs" section of `docs/ARCHITECTURE.md` and the
  Monitoring section of `deploy/README.md`.
- **Pool-stall watchdog and Postgres checkpoint tuning (`91db350`, degradation
  hardening).** A monitor probes the connection pool once a second (a bounded
  acquire plus `SELECT 1`) and WARN-logs every slow or failed probe. Three
  consecutive probes past 2s flip `/healthz` to `degraded_reason:
  "pool_stalled"`, which is listed first in the new `degraded_reasons` array
  whenever both watchdogs have tripped. `/healthz` also gains
  `pool_probe_wait_us`, and `/metrics` gains `rtdb_pool_probe_wait_us`,
  `rtdb_pool_probe_slow_total`, `rtdb_pool_probe_failures_total`,
  `rtdb_pool_stalled` and `rtdb_pool_stalled_transitions_total`. A probe holds
  at most one pool slot for at most five seconds. The prod compose file also
  tunes Postgres checkpoints (`max_wal_size=4GB`, `checkpoint_timeout=15min`,
  `checkpoint_completion_target=0.9`) against the host I/O stalls that
  motivated the watchdog. Detection only, as above.
- **ParMeshV1: a `queued → expired` message transition (card `01a214e5`).** A
  `parMeshV1` credential may now patch a `messages` row from `queued` to
  `expired` with `state = "expired"` as the only field, so a row whose
  recipient session no longer exists can end in an honest terminal state
  instead of `acked` plus a note. Only the row's host may do it, a
  `delivered` or `acked` row cannot be expired, and nothing leaves
  `expired`. Inert until a client sends it: par-mesh's readers have to
  accept the state before its sweep writes it. No schema change, since
  `state` is a plain string in the bundled schema.
- **`OVERLOADED` wire error code (503) for pool-acquire timeouts.** A
  connection-pool acquire timeout used to fall into the `From<sqlx::Error>`
  catch-all and surface as a generic `INTERNAL` 500, indistinguishable
  from a server bug. It is a capacity event (pool saturation, typically a
  backing Postgres stall), so it now fast-fails as `OVERLOADED`/503 with a
  static, non-leaking message and a `tracing::warn` log carrying the
  cause; clients can branch on the code and retry with backoff (the
  envelope carries no `retryAfter` — there is no per-client budget to
  compute one from). Mirrored across all six clients' error-code types
  via `wire-corpus/error-codes.json` (the Go, TS, and Rust tables
  regenerate from the fixture; the Swift, Python, and Kotlin enum cases
  are hand-mirrored).
- **Database-scoped storage listing (`GET /api/storage/{db}`)**. Storage
  listing used to be admin-only, so a consumer needed the instance admin key
  just to sweep its own orphans. The db-scoped route carries the same bearer
  gate as the sibling storage routes and returns `{files: [...]}` newest-first,
  paged with optional `limit` (default 1000, ceiling 1000) and `offset` query
  params; per-file visibility follows the serve/metadata
  owner semantics — rows the caller could not fetch via `/metadata` are
  excluded from the listing rather than erroring it — and `ownerId` never
  appears on the wire (SEC-118). Mirrored across all six clients: ts
  `listFiles`, rust `list_files`, python `list_files` (sync + async), go
  `ListFiles`, swift `listFiles`, kotlin `listFiles`.
- **Wire-corpus coverage batch (QA-008 sweep follow-up).** The workflow
  client frames (`startWorkflow` with a spec, `cancelWorkflow`, `listWorkflows`
  with and without the optional status filter) now have corpus cases — the
  server replies were pinned but the client→server requests were not — and all
  seven runners pass them. `wire-corpus/http-shapes.json` additionally pins
  the batch-transport bodies (`queryBatchRequest`/`queryBatchResponse`,
  `mutateBatchRequest`/`mutateBatchResponse`): verified server-side by
  `protocol::tests::http_shapes_fixture_parity` constructing the real structs,
  and mirrored by per-client slot decode tests (rust
  `tests/http_shapes_batches.rs`, python `test_http_shapes.py`, ts
  `tests/batch-op.test.ts`, kotlin `HttpShapesTest.kt`). The corpus README
  records the storage/admin intentional-exclusion decision, and the go
  wsclient gained the missing `UpdatePresence` (the `presenceState` sender
  every other client already exposed), tested over the fakePeer transport.
- **Opt-in runtime EXPLAIN on the admin explain route (`analyze: true`,
  ENH-019 follow-up).** `POST /admin/db/{db}/explain` now accepts
  `analyze: true`, which runs the compiled statement under
  `EXPLAIN (ANALYZE, FORMAT JSON)` through the server's own pool and returns
  the plan as `plan` — actual timings, the answer to planner-choice-vs-I/O
  the compile-only default cannot give (motivated by the recurring slow
  kanban `t_items` collects on card 01a1de50). Postgres cannot PREPARE an
  EXPLAIN and sqlx always prepares, so the typed binds inline as literals
  rendered from the server's own typed bind decode; the plan column decodes
  both the Postgres 16+ `json` shape and the older `text` shape. The
  compile-only default is byte-identical to the prior behavior (no `plan`
  field). Mirrored in all four admin clients (python `analyze=` kwarg, ts
  `opts.analyze`, go `analyze *bool`, rust `analyze: Option<bool>`).
- **Cross-replica hot-config coherence (`rtdb_config` NOTIFY + config
  listener, ARC-201).** Under `RTDB_MULTI_INSTANCE` a `PATCH /admin/config`
  on one replica now converges every other replica without a restart: the
  patch persists, publishes its instance id on the `rtdb_config` NOTIFY
  channel, and each peer's config listener reloads the authoritative row
  into its local `ArcSwap` — on every notification and on every listener
  (re)connect (which also replays notifications lost to a disconnect gap).
  The patch path itself single-flights in-process and re-reads the
  authoritative row under the lock, so concurrent PATCHes can no longer
  last-store-win (ARC-203) and a sequenced patch chain can never revert an
  earlier patch from a stale replica. Two replicas patching in the same
  instant is a documented residual. Two-replica convergence and
  same-replica concurrency pinned by `config_convergence_test`.
- **Background bulk delete (`POST /api/bulk/delete` + `GET /api/bulk/{id}`,
  ARC-005, `489955f` + mirrors `0e96f3e`..`bcb22ed`).** Deletes a filter's
  whole matching set without monopolizing the single serialized writer: the
  matching ids freeze once per op inside a read-only turn (cap 100k, over-cap
  `400` "narrow the filter"), then a per-op driver deletes them in 500-row
  chunks across committer turns — each chunk commits with its own
  subscription re-runs, so subscribers see progressive updates and
  interactive writes interleave between chunks (measured with 100
  subscribers: the 5k-row `deleteByQuery` transaction holds the turn a
  median 882.6ms; the bulk path trades ~33% total wall for interactive-write
  p99 of 131ms during the op). Status polling returns
  `{id, state, matched, deleted, error?}`; the op registry is per-instance
  (a restart loses running ops — rows remain, and re-submitting is safe
  because deletes are idempotent). Mirrored in all six clients
  (`bulkDelete`/`bulkStatus`) and pinned by the http-shapes drift cases in
  `wire-corpus/http-shapes.json`.
- **TS client transport hardening options (`60e9948`).** `RtDbHttpClient` and
  `RtDbAdminClient` accept `requestTimeoutMs` (per-request deadline: a single
  timer races the fetch, aborts it, and rejects with the new client-local
  `RtDbDeadlineError` — `DEADLINE_EXCEEDED` never crosses the wire, so it is
  deliberately absent from the error corpus) and `connectionClose` (opt-in
  `Connection: close` per request, for pools with dead sockets). Defaults
  leave behavior unchanged.
- **Tag-driven release pipeline adopted in-tree (enh-031, squash `e6c74db` +
  corpus sync `44f27d7`).** `release.yml` publishes npm/crates.io/PyPI on
  green `main` pushes (serial runs, already-published versions skipped),
  creates the matching `vX.Y.Z` tag + GitHub release, and `make
  publish-check`/`version-lockstep-check.sh` gate every registry artifact
  (now eight manifests incl. kotlin-client). Activation still requires the
  registry credentials and the owner's v1 declaration.
- **The shipped Docker image now builds the server `--features otel`, and the
  compose file forwards the standard `OTEL_EXPORTER_OTLP_HEADERS` var
  (feature-built image, bearer-header export, collector network path).** The
  ENH-018 exporter existed but the deployed image never compiled it and had
  no header surface for a bearer-gated collector. The image change compiles
  the ENH-018 exporter into the release binary (`RTDB_OTEL_ENABLED` still
  gates it at runtime); the compose forwarding lets a deploy set
  `authorization=Bearer <token>` for a collector that bearer-gates OTLP/gRPC.
  Reaching a collector on another compose project's network stays deploy-site
  wiring via a gitignored host-local `docker-compose.override.yml` — see
  `deploy/README.md` Tracing for the enablement checklist. Server-side only:
  no wire, DSL, or client change.
- **Nested optional-object widening on push-schema.** Adding an optional
  field inside `array<object>` element shapes (or a directly-nested `object`
  field) is now accepted as an additive widening on push — no destructive
  migrate required; existing rows stay valid (a missing optional validates).
  Mirrored in all five in-memory engines; the rejection matrix (remove,
  retype, required-add, union-narrowing, element-type swap) is pinned by
  explicit tests in the server and every engine.

- **Webhook delivery redelivery.** `POST /admin/db/{db}/webhooks/{id}/deliveries/{delivery_id}/redeliver`
  re-enqueues a failed (attempts-exhausted) delivery — one conditional UPDATE,
  so pending/retrying/delivered rows are a typed `CONFLICT` and concurrent
  redelivers can never double-fire — plus a bulk `POST …/deliveries/redeliver-failed`.
  Mirrored in all five admin clients and the dashboard deliveries panel.

- **`rtdb changes` CLI subcommand** (FEATURE_MATRIX #40). Tails the durable
  per-db change feed as NDJSON: one compact JSON line per op on stdout, the
  `nextSeq` cursor on stderr, `--since`/`--limit`/`--follow` (bounded 2s poll,
  resumes strictly after the last printed seq), and `CURSOR_EXPIRED`/`logId`
  change as terminal errors.

- **Swift-client offline mutation queue** (FEATURE_MATRIX #4). The ts-client's
  opt-in `offlineQueue` mirrored on `RtDbClientConfig` (default off, TTL
  300,000 ms): call-order replay with original or minted idempotency keys,
  sent-but-unacked mutations re-queued on a reconnectable drop, lazy TTL
  pruning, `getOfflineQueueStatus()`, and a drain confined to the session task.

- **Dashboard operator tooling**: named saved queries and a recent-query
  history (last 20 distinct, localStorage) on the query console; CSV/JSON
  export of result grids (console + data browser); a per-document history
  viewer over the durable change feed with field-level diff and
  `expectVersion` + `replace` restore (operator supplies a machine token
  in-memory; the change feed is machine-principal-only).

- `expectBefore` transaction guards use an exclusive authoritative epoch-ms deadline, checked after queue wait and after asynchronous work at the final commit decision. Expired transactions roll back documents, dedup results and outbox effects. All five SDKs, in-memory engines and shared parity fixtures support the additive step. See [transaction deadlines](docs/transaction-deadlines.md).

- **Multi-instance lease observability on `/metrics` (ENH-049).** Six
  Prometheus-only series make write ownership visible per replica:
  `rtdb_multi_instance`, `rtdb_leases_owned` (gauge), and counters
  `rtdb_lease_acquired_total` / `rtdb_lease_contended_total` /
  `rtdb_lease_lost_total` / `rtdb_forward_timeouts_total`. The admin JSON
  snapshot (`/admin/metrics`) is deliberately unchanged — the series render
  from the live `Metrics`, so no client mirror is required — and
  `rtdb_build_info` carries an `instance_id` label on an admin-authenticated
  scrape. Lease events log with `db` + `instance_id`; the demotion point on a
  lost lease logs at `warn`. Suggested alerts and the series table are in
  docs/ARCHITECTURE.md's "Multi-instance observability".
- **Go client — the sixth protocol mirror (`5d0d57f`).** `go-client/` ships the
  Go implementation of the par-rt-db wire contract (Go 1.23+, stdlib-only
  outside `coder/websocket`): `wire` (strict-decode vocabulary), `dsl`
  (TableQuery/filter/value-expr/Mutation/schema builders, cursor codec),
  `errors` (codes + `HTTPStatus`), `httpclient` (typed `Query[T]`, mutate with
  retry, storage, schedules), `wsclient` (reactive `/sync` subscriptions,
  presence, reconnect/backoff/dedupe), `admin` (the `/admin/*` control plane),
  `optimistic`, and an in-memory engine. Executed by the shared semantics
  corpus with zero skips.
- **Kotlin client — the seventh protocol mirror.** `kotlin-client/` ships the
  Kotlin/JVM implementation of the par-rt-db wire contract (Kotlin 2.4, JVM 17+
  bytecode, Android minSdk 26): `wire` (strict-decode vocabulary, unknown
  fields rejected like the server's `deny_unknown_fields`), `dsl` (table
  queries, filter/value-expr constructors, `MutationBuilder`, schema DSL,
  cursor codec), `errors` (codes mirroring `server/src/error.rs`), `http`
  (one-shot queries/mutate/schedules/storage/workflows), `transport`
  (pluggable — `JdkTransport` default, `OkHttpTransport` for Android), `ws`
  (reactive `/sync` over Kotlin `Flow`: live queries, presence, mutate-over-WS,
  the pushed change feed), `admin` (the `/admin/*` control plane, incl. the
  streaming export/import pair), and an in-memory engine. Android support
  rides the OkHttp transport because `java.net.http` does not exist on Android
  at any API level (OkHttp is `compileOnly`; the cursor codec's `java.util.Base64`
  sets the minSdk-26 floor). Executed by the shared wire corpus — semantics,
  golden vector, and wire sections, zero skips — as the seventh runner; the
  Gradle `test` task fails the build on any skipped case. See
  [`kotlin-client/README.md`](kotlin-client/README.md) and
  [`wire-corpus/README.md`](wire-corpus/README.md) for current coverage.
- **`POST /api/mutate-batch` (`457ea3f`)** — fans out N independent
  transactions in one round trip through the same committer path as
  `/api/mutate` (subscriptions, op-feed taps, per-entry idempotency replay all
  fire). Deliberately not atomic — that is what the txn DSL is for; this is
  transport efficiency, sibling of `/api/query-batch`. Slots are positionally
  aligned and may carry their own idempotency keys.
- **Per-database read-only freeze + the `READ_ONLY` error code (`c1b3f95`).**
  `GET|PATCH /admin/db/{db}/readonly` freezes one database's client-plane
  writes without touching the others (restore verification, schema surgery,
  incident containment). The persisted flag is checked fresh per write in the
  committer's Mutate arm after the idempotency-replay lookup — one gate covers
  WS, HTTP one-shot, mutate-batch, admin direct mutate, and forwarded writes,
  for every principal (admin included).
- **Durable per-db change feed and the `CURSOR_EXPIRED` code (`cdf210c`,
  FEATURE_MATRIX #40).** `GET /api/db/{db}/changes?since=&table=&limit=`
  (machine tokens) returns every committed document op strictly after the
  seq cursor, oldest first, with post-images and `doc: null` on deletes. Rows
  are stamped inside the write's own Postgres transaction under a gap-free
  `change_head` counter, so an impossible cursor is `410 CURSOR_EXPIRED`
  (resync from 0) — never silent data loss. Mirrored in all five clients.
- **`rtdb import` and `--start-line` (`aa3ce25`, `afb7a56`).** The CLI
  bulk-loads a JSONL file into one table with a normal machine token: one
  object per line, wrapped into bounded insert/upsert transactions, per-batch
  progress on stderr, non-zero exit on the first failed batch naming its line
  range. `--start-line` resumes a failed batch from a 1-based line number
  instead of re-reading the file from line 1.
- **`adjustCounter` — atomic bounded counter adjustments (`e7a291a`,
  FEATURE_MATRIX #41).** A new step (`Step::AdjustCounter`) atomically adds a
  safe-integer delta to a declared numeric field inside the enclosing
  transaction, with optional inclusive `min`/`max` bounds and `expected` row
  fields. Takes `SELECT … FOR UPDATE` on the counter row — the one row-locking
  exception to the READ COMMITTED read path. Mirrored in all five clients;
  step count is now 15. See `docs/atomic-counter.md`.
- **`presenceDelta` frames and protocol v3 (`b441e77`).** `PROTOCOL_VERSION`
  moves 2 → 3 with a dedicated `PRESENCE_DELTA_MIN_VERSION = 3`: a v3+
  connection's presence updates arrive as deltas (joins/leaves/touches)
  instead of full `PresenceSnapshot` frames; older connections keep receiving
  full snapshots, so the delta can never reach an SDK that cannot apply it.
  Mirrored in all five clients.
- **`RTDB_LOG_FORMAT=json` (`d8f2d97`)** — boot-only env var switching every
  stdout log line to a single JSON object (tracing-subscriber's json
  formatter, OTel path included) so container log pipelines ingest stdout
  without regex parsing. The default text formatter is byte-identical to
  before; an unrecognized value fails boot.
- **`RTDB_SHUTDOWN_DRAIN_MS` (`2a50433`)** — bounds axum's graceful shutdown
  drain (default 30000 ms; `0` waits forever). Before this knob the only thing
  ending the drain was Docker's SIGTERM→SIGKILL window: a connection whose
  streaming body never finishes (e.g. a storage download to a stalled reader)
  held it open indefinitely. When the bound elapses, remaining connections are
  closed and shutdown proceeds to the already-bounded background-task cleanup.
- **`x-rtdb-server-time-ms` (`9f16554`)** — `POST /api/query` responses carry
  the server's monotonic-ish epoch-ms in a response header, so clock-skew
  diagnostics (keyset cursors, `olderThan` filters) can be reasoned about
  against the server's clock rather than the client's.
- **`rtdb watch` (`b868283`)** — tails a live query from the terminal: prints
  the initial result as NDJSON, then every `queryUpdate` as it lands. A thin
  wrapper over the rust-client reactive subscribe; Ctrl-C exits cleanly.
- **`rtdb ops watch` (`44b3353`)** — tails the admin op feed (`/admin/stream`)
  from the terminal as NDJSON via the rust-client's new `stream_admin`
  (feature-gated `ws+admin`): gauge snapshots consumed and dropped, `--pretty`
  to expand, `--db` filter, reconnecting on jittered backoff and stopping on
  credential failures with the server's error envelope.
- **`GET /admin/presence` (`665c0fd`)** — lists each replica's in-memory
  presence rooms (name, member count, serialized-state bytes, oldest member's
  join age) so an operator can see what exists server-side; the same rows
  surface as `presenceDetail` on `/admin/metrics`.
- **`AuthedUser.name` (`4473461`)** — a nullable `users.name` column populated
  from each provider's profile payload (GitHub name-or-login, Google/GitLab/
  OIDC/Microsoft claims, Apple when relayed), persisted with `COALESCE` so an
  absent name never wipes a stored one, and returned on `/auth/me`,
  `/auth/validate`, and the WS auth ack.
- **Pagination over ranked terminals (`ae2a563`)** — `paginate` composes with
  `search`, `vectorSearch`, and `hybridSearch` as a peer clause, carrying a
  keyset predicate on the ranking key (`ts_rank`/`similarity`, metric
  distance, or RRF fused score) instead of index-field values, so paging
  delivers the same top-`limit` results the unpaginated call returns, in
  instalments. `search` has no `limit` of its own; paged search walks the
  whole match set.

- **Recurring schedules surface missed windows instead of silently skipping
  them (FEATURE_MATRIX #10).** A cron/interval job whose recompute detects
  that one or more windows elapsed before its fire (e.g. the process was
  down across a fire time) now records `missedCount`/`lastMissedAt` on
  `ScheduleInfo` (additive, omitted on the wire when zero/absent) and
  increments a global `rtdb_scheduled_missed_total` Prometheus counter. The
  skip policy itself is unchanged — no backfill, no `onMissed` option — this
  is purely observability: an operator can now see "this job lost N
  windows" instead of inferring it from an absence. Interval's count is
  exact; cron's is a bounded `croner` occurrence count (capped to keep the
  scan out of the committer's serialized turn). Mirrored in all five
  clients' `ScheduleInfo` and in-memory `tick()` (cron stays 0 in every
  harness, matching the existing `CRON_STEP_MS`-approximation caveat) with
  an interval-only wire-corpus case.

- **`aggregate` subscriptions join `count`/`collect`/`unique` in the
  eq-prefix/range window skip (FEATURE_MATRIX #21).** `ReadSet::Indexed` now
  also derives from `aggregate` (any op — `sum`/`avg`/`min`/`max`/`count` —
  and any `groupBy` shape): a written doc provably outside the query's
  eq-prefix/range window cannot enter any group and cannot move the
  aggregate, so `fan_out` skips the re-run exactly as it already does for
  `count`/`collect`/`unique`. `content_bearing: true` (like `collect`/
  `unique`), since a member's field-value change inside the window can move
  the result. An `aggregate` with no eq/range bound, or an unresolvable
  index, still falls back to `Table` re-run-on-every-write, same as
  `count`/`collect`. Server-only, no protocol change; `DocOp` unchanged so
  op-feed/audit/webhook stay byte-identical.

- **Op-feed events carry a monotonic `seq` and a `feedEpoch` for reconnect
  dedup** (FEATURE_MATRIX §1). Every `OpEvent` — on `/admin/stream` frames,
  `GET /admin/ops/recent` rows, and webhook payloads, which embed the
  serialized event — now carries a 1-based per-feed monotonic `seq` and the
  feed's boot-time UUID `feedEpoch`. The ring replays up to its cap on every
  (re)connect; a consumer that tracks the max `seq` seen per `feedEpoch`
  observes each event exactly once across replay + live windows: an epoch
  change means the counter reset (server restart), a `seq` gap means evicted
  or dropped events. Under `RTDB_MULTI_INSTANCE`, peer-replica events
  injected by the NOTIFY listener are re-stamped into the local feed's
  sequence (their origin `ts` is preserved). Mirrored in all five clients'
  `OpEvent` types and pinned by the wire-corpus `admin_op_events` section
  (which also fixed the Swift `OpEvent` re-encode dropping `owner: null`).
- **ENH-032 extends ENH-027 property testing to mutations and migrations.**
  `server/tests/proptest_parity.rs` is the implementation authority: every
  property runs 64 cases by default (the weekly CI job sets
  `PROPTEST_CASES=1000`), and shrunk transaction/migration parity failures
  export runnable semantics-corpus envelopes with server-captured expectations
  under the repository-root `target/proptest-counterexamples/`; replay uses the
  `semantics_corpus_counterexample` loader test. Query-parity,
  cap-overflow, and destructive-schema properties retain failures as
  `proptest-regressions/` seeds only. The existing ENH-027 query parity entry
  is superseded by this broader coverage.

- **Swift client (`ParRtDbClient` / `ParRtDbUI`) — the fourth SDK and the fifth
  implementation of the wire contract.** Wire types, the query/mutation/schema
  DSL, HTTP and reactive WebSocket transports, SwiftUI `LiveQuery`, presence,
  optimistic updates, the admin client and migrate DSL, and a port of the
  in-memory engine. It runs both corpus runners, so every semantics case and the
  golden vector now execute against five engines.
- **Multi-instance Stage 4c — non-owner writes forward to the lease owner.** A
  write submitted to a replica that does not hold a database's ownership lease
  is executed by the owner inside its committer turn and its outcome returned to
  the origin's client, instead of failing with `CONFLICT`. The principal that
  authorized the write travels with the request, so per-row authorization
  evaluates against the caller's identity. If no owner answers within
  `RTDB_FORWARD_TIMEOUT_MS`, the origin attempts the lease takeover — that path
  is the failover. See [Multi-instance](README.md#multi-instance).
- **Cross-replica subscription invalidation.** Every durable write publishes its
  write set on `rtdb_write_sets`, and each replica re-runs the subscriptions
  that write touched. Before this, a client subscribed through replica B saw
  nothing when the owner on replica A committed — every owner-side write (a
  direct HTTP mutate, a scheduled job, TTL expiry, a migration, a restore) was
  invisible to B's clients. Multi-instance live queries were quietly wrong.
- **Declarative computed fields** — a table may declare `computed`, a map of
  field name to a `ValueExpr` the server stamps on every write. Mirrored in all
  four client SDKs with corpus coverage.
- **Auto-increment counter fields** — a table may declare `autoIncrementField`,
  backed by a per-table Postgres sequence. Mirrored in all four SDKs.
- **`awaitSignal` workflow steps — external approval gates.** A step is either a
  txn or an `awaitSignal {name, timeoutMs?}` wait. The run parks in a new
  non-terminal `waiting` status (`waitingFor` / `waitedSince` on
  `WorkflowInfo`) until a matching signal arrives. Delivery rides three
  surfaces — `POST /api/workflows/{id}/signal`, the WS `signalWorkflow` frame,
  and `POST /admin/db/{db}/workflows/{id}/signal` — sharing typed errors (404
  unknown id, 409 not-waiting or name mismatch) and one 64 KiB serialized
  payload cap. Delivery is latest-wins, the consumed payload is recorded on the
  step outcome, an omitted `timeoutMs` parks forever (cancel is the escape), and
  a timeout counts as a failed attempt routed into the step's `retry` policy,
  re-parking for the full `timeoutMs` rather than backing off. `awaitSignal`
  steps write no documents: delivery is one conditional side-table `UPDATE`, so
  no new committer arm or tap site. The `rtdb workflows signal` subcommand and
  the dashboard's send-signal form use the same surfaces.
- **Query field projection — `fields` on any query.** An optional
  `fields: string[]` projects each result doc to the listed user fields. Every
  `_`-prefixed key is always kept — the system fields plus synthetic ones like
  `_searchSnippet` — and `fields: []` is a meaningful ids-only view. Names are
  validated at compile time against the table, and projection applies at the
  single `execute_query` seam, so every doc-bearing terminal composes with it on
  every surface. Sorting, cursors, and snippet rendering happen before
  projection. A projected subscription's change detection strips the volatile
  `_version`, so a write touching only non-projected fields re-runs the
  subscription but pushes nothing. Convex returns full documents
  ([get-convex/convex-backend#97](https://github.com/get-convex/convex-backend/issues/97)).
- **Interval recurrence for scheduled transactions** (`when: {type:"interval",
  everyMs}`) — the third recurrence shape alongside one-shot and cron, for poll
  loops and cache refreshes where a cron expression is heavyweight. The first
  `due_at` is `now + everyMs`; each fire re-arms from the actual fire time, and
  `resume` shifts the next fire to `now + everyMs`. Missed windows are skipped,
  never backfilled, matching cron. `everyMs` must be positive and at most one
  year. `scheduled_txns` gains a nullable `every_ms` column via an additive
  `ALTER … ADD COLUMN IF NOT EXISTS`.
- **Server-stamped `updatedAtField`** — a table may declare a `number`/`int64`
  field the server stamps with the current epoch-ms on every version-bumping
  write (insert, patch, replace, both upsert branches, `patchByQuery`, cascade
  `setNull`), overwriting any client-supplied value. The value follows the
  field's wire convention, sits in the typed column when the field is indexed,
  and wins over a `defaults` entry on the same field. Snapshot import replays
  stored docs verbatim and never re-stamps.
- **Execution-time-relative `olderThan` filter op for by-query txn steps.**
  `patchByQuery` / `deleteByQuery` filters accept
  `{"op":"olderThan","field":…,"ms":…}`; rows whose epoch-ms field is strictly
  older than `now − ms` match, with the cutoff taken from the clock **at each
  execution**. A scheduled transaction carrying it sweeps with a fresh window on
  every fire, moving the done-archiver and claim-lease-expiry class of job
  server-side. Deliberately by-query-only: read filters, `authorize` predicates,
  partial-index `where` predicates, and computed `case` whens all reject it,
  because nothing re-evaluates a wall-clock window on a timer.
- **`DELETE /admin/sessions?expired=true`** sweeps every expired row from both
  the `sessions` and `admin_sessions` tables. Untouched expired sessions were
  otherwise never reaped, since lazy deletion only fires when a session is used
  again. Mirrored in the clients.
- **ts-client `unreachable` auth state** — a bounded pre-auth reconnect signal.
  A cookie-mode app served from a non-allowlisted origin gets its WS upgrade
  403'd, which the browser surfaces only as close 1006, so the client looped in
  `authenticating` forever with no way to distinguish "signed out" from "sign-in
  unreachable". After `authUnreachableAfterAttempts` consecutive closes during
  the handshake (default 5, 0 disables), `AuthState` flips to `"unreachable"`.
  The retry loop continues — the state is a signal, not a stop — and a completed
  handshake, a 4401, or a fresh `connect()` / `setToken()` clears it.
- **`dockerfile-stub-check`** — a `checkall` stage that diffs the workspace's
  declared `[[test]]` targets against the stubs the Dockerfile names. Adding a
  test target without its stub used to break `make deploy` while `make checkall`
  stayed green.
- **`par-rt-db-core`** — a new workspace crate holding the wire vocabulary
  (`FilterExpr`, `ValueExpr`, `Cast`, `CaseWhen`, their builders, and the field
  walks) that the server and the Rust client previously kept as two
  hand-maintained copies. Both crates re-export at their historical paths, so no
  call site changed. A drift between them is now a compile error rather than a
  corpus failure.
- **Per-stage request-path timing gauges (`f130391`, P1 stall investigation).**
  `/metrics` exposes per-stage timings for the request pipeline so a stall can
  be located to a stage from the scrape alone.
- **Committer queue-wait and depth gauges on the Prometheus scrape
  (`33687c5`).** The committer's queue wait and queue depth are now gauges on
  `/metrics`, making write-path saturation visible without log sampling.
- **ParMeshV1 delivered→queued redelivery revert (`eea4aab`).** A delivered
  claim can revert to `queued`, so a lost worker redelivers the message
  instead of wedging it in `delivered` forever.

### Changed

- **Operator console `version.json` carries the commit prefix in deployed
  images (`582c7932`).** The image build's dashboard stage never received
  the `RTDB_BUILD_COMMIT` arg the runtime stage bakes into `/healthz`, so
  the version check's build stamp fell to the timestamp-only tier. The
  stage now declares the arg and the vite config prefers it
  (hex-validated: the `unknown` default and absent git still fall back to
  the timestamp, never a junk version).

- **WebSocket transport robustness from adversarial round 1 (RT-022, RT-024,
  RT-030, RT-042, IMP-005, IMP-010; `4e8e216`, `99918ea`, `9387578`,
  `74191e7`, `328da0b`, `993ef45`, `dbdbdf5`).** Subscription fan-out
  coalesces pushes and queues pre-serialized wire text, and each re-run
  releases its results as it finishes instead of holding the whole pass
  (RT-022); a subscribe refused by `maxSubsPerDb` runs no query and ships no
  initial `queryUpdate` (RT-024); an oversized frame gets the documented
  `4400` close instead of a silent disconnect, at both the auth handshake
  and mid-session (RT-030); the per-connection frame-rate limit is the
  sliding window README documents (RT-042); queued replies are delivered
  before the terminal error closes a connection (IMP-005); and post-auth
  protocol violations answer `protocolErr` naming the offending field
  (IMP-010). Details in the Breaking entry and the sections below.
- **PATCH /admin/config type errors name the field and range; the session
  cookie's Max-Age follows the session TTL (IMP-011; the gate stamps the
  implementing commit in the short SHA below).** Two ergonomics fixes
  from adversarial round 1. A wrong-typed PATCH body used to answer serde's
  Rust-type text (`perTokenRpm: invalid value: integer `-1`, expected u32 at
  line 1 column 17`, or `invalid length 0, expected struct HotConfigPatch
  with 10 elements` for `[]`); it now answers `perTokenRpm must be an
  integer in [0, 4294967295]`, `PATCH /admin/config expects a JSON object
  with camelCase hot-config field names, got an array`, and an unknown-field
  message listing every valid field — the camelCase field name is always
  first in the message, so agents can parse it without knowing Rust types.
  Value-range rules are unchanged (the `check_*` fns still decide 1..3650
  and friends). The `rtdb_session` cookie's `Max-Age` was a fixed 30 days
  even when `sessionTtlDays` said otherwise (the SEC-120 row already
  followed the knob, so browser and server disagreed); it now mirrors the
  TTL of the row it was minted with — hot `sessionTtlDays` for admin and
  OAuth logins, `RTDB_ANONYMOUS_SESSION_TTL_DAYS` for anonymous sessions.
- **Graceful shutdown closes every open WebSocket with `1001 Going Away`
  (`a8cc785`, adversarial round 1 RT-038).** Axum's drain cannot complete
  while an open WebSocket handler holds its connection, so `/sync` sockets
  and `/admin/stream` op-feed consumers were dropped by the drain-bound
  abort with an abnormal `1006`. A new shutdown token canceled at signal
  time makes each loop — the `/sync` select loop, the pre-auth handshake
  wait, and the admin op-feed loop — answer `Close 1001 "server shutting
  down"` before tearing down its subscriptions and presence. A socket
  wedged mid-send still hits `RTDB_SHUTDOWN_DRAIN_MS`. Clients that treat
  `1006` as "reconnect after backoff" see no change; clients that
  distinguished abnormal drops can now see the deliberate close.
- **Lease-contested writes answer OVERLOADED with committed-unknown
  semantics (`963128b`, adversarial round 1 RT-041).** See the Breaking
  entry above for the consumer-facing delta. Internally, the ARC-016
  shadow-classifier and the registry's shadow spawn-plan now classify the
  backstop by the `single-writer lease` marker phrase instead of the error
  code, and the test harness's landing retry accepts `OVERLOADED`.
- **`RTDB_IMAGE_MAX_PIXELS` caps pixels (adversarial round 1 RT-027).** The
  transform path bounded a source only by its decode budget of four bytes
  per pixel, so a 100 MP grayscale PNG (one byte per pixel) and a 32.5 MP
  RGB PNG both decoded under the default 25 MP cap: up to four times the
  configured pixel count, from a ~95 KB upload, on an unauthenticated
  route. The image header is now read first and a source over the pixel
  count is refused with `400 BAD_REQUEST` ("image exceeds max pixels for
  transform") before any pixel is decoded, whatever its color type. The
  byte budget stays as a second guard. A source at or under the cap
  transforms as before.
- **An over-cap database accepts delete-only mutations (adversarial round 1
  RT-026).** `maxStorageBytesPerDb` was checked on every mutation before it
  ran, whatever its steps, so a database already over the cap (the cap was
  lowered under it, or an upload race pushed it past) answered `507
  QUOTA_EXCEEDED` to the very delete that would free space — on the per-row
  path, while `/api/bulk/delete` and storage deletes went through. A
  transaction whose every step is a `delete`, a `deleteByQuery` or a
  read-only precondition (`expectVersion`, `expectFields`, `expectBefore`,
  `expectAbsent`, `expectNoMatch`) is now admitted over cap. Any
  transaction that writes a document — including one that pairs a delete
  with an insert — is checked exactly as before. Scheduled jobs and
  workflow steps are unchanged: their cap check still runs on every
  transaction.
- **`import-db` and `clone-db` are held to the per-database table and storage
  caps (adversarial round 1 RT-023).** Both replay a snapshot through
  `ddl::push_schema` and a direct document write, and neither checks a cap,
  so an admin could import or clone a database past `maxTablesPerDb` and
  `maxStorageBytesPerDb` that `push-schema` and a mutate refuse (6 tables and
  4 MB of documents under caps of 3 and 1 MiB, in the finding's
  reproduction), leaving the database over cap, where every later write
  answered 507. The table cap is now checked on the snapshot's schema before
  any DDL, so a rejected import creates no table. The storage cap is
  measured on the open import transaction — the same disk-size basis every
  other cap check uses — at each stamp boundary (1,000 rows / 8 MiB) and
  once more before commit, so an import headed over the cap stops after one
  batch and commits nothing. A rejected import or clone answers `507
  QUOTA_EXCEEDED` and is counted on `rtdb_quota_rejections_total`. As
  before, a schema pushed by a rejected import stays, and `clone-db` still
  creates its destination before the replay, so a rejected clone leaves an
  empty destination to delete. In the Rust library,
  `snapshot::import_lines` and `snapshot::import_database` take a
  `snapshot::ImportQuotas` argument.
- **Session verify and revoke tell machine-token callers throttled and
  unavailable apart from not-bound (`970be46`).** `POST /auth/session/verify` and
  `POST /auth/session/revoke` now answer a caller that presents a valid
  machine token (`Authorization: Bearer`) `429 RATE_LIMITED` with
  `Retry-After` when its budget is spent and `503 OVERLOADED` when the
  database is unavailable. A caller holding only the `{sessionId,
  revokeSecret}` pair keeps the single `unknown` answer for every
  non-success outcome, so no session existence leaks. The 30-per-minute
  budget is keyed per machine token for token callers and per client IP for
  everyone else, on a route budget separate from the token's data-plane
  ceiling.
- **`croner` 4 → 5.0.1 (`d207a6b`).** The scheduler's cron parser moved a
  major version with the parser configuration unchanged (five fields, sloppy
  ranges). Checked against both versions with the scheduler's exact parser
  settings: weekday and month names in either case (`MON-FRI`, `mon`, `JAN`,
  `JAN-MAR`), `7` as Sunday, `L`, `5#L`, single-number steps (`5/5`) and a bare
  `/10` all parse identically, so stored schedules keep working. The only form
  either version rejects that a reader might expect (`FRI-MON`, a wrapped
  weekday range) was already rejected under croner 4. Not breaking.
- **The write path is compile-fenced to the committer (ARC-302).**
  `txn::execute_txn_with_side` is now `pub(crate)` and the public
  `txn::execute_txn` wrapper is gone from production builds. Integration tests
  reach the same no-side-write form through `txn::test_support::execute_txn`,
  which exists only under `cfg(test)` or the `test-support` feature. A caller
  outside the crate that tries to run a write now fails to compile. Modules
  inside `rtdb-server` can still reach it, so the rule there remains: only a
  committer arm calls it. Running a single integration test now needs
  `--all-features`. No wire or behavior change.
- **Pinned-image deploy pipeline (2026-11-18, hardening card 01a1dad76dd9,
  deploy-pipeline approved by the owner).** CI now builds the server image on
  the runner (linux/amd64) and pushes it to the private GHCR package
  `ghcr.io/paulrobello/par-rt-db` pinned as `sha-<full-commit>`; `latest`
  tracks the newest green build and `rollback` the previous one (re-pointed
  before each push). The CD `deploy` job, and `make deploy` as its
  break-glass twin, now pull that pinned image instead of compiling on the
  production host — the on-host buildx build was the box's biggest periodic
  I/O burst, and host I/O degradation caused the 2026-11-16 episodes. The
  host-side forced-command script is now tracked as
  `deploy/parrtdb-deploy.sh`; a failed registry pull falls back to the
  on-host build, and rollback is an image-tag flip documented in
  `deploy/README.md` (Rollback). Compose gains the `SERVER_IMAGE_TAG`
  knob (documented in `.env.example`; not an `RTDB_*` runtime var, so
  env-drift-check is unaffected).

- **2026-11-04 audit remediation — quality and architecture rework (QA/ARC
  series).** The write-path god function was decomposed: admission guards now
  live in `txn/admission.rs` as a `TxnAdmission` enum plus the combined
  `set_config` preamble (`e507fc2`), cascade threading is grouped in
  `CascadeCtx` (`5cabec7`), and the mirrored interpreters were decomposed
  server-first and mirrored (value-expr EvalCtx dispatch in server + rust
  client, search plan/scorer split in ts + go, `b1b47b7`, `c58e83f`), with a
  down-only Swift swiftlint-suppression ratchet (baseline 48, `44aff1a`). God
  files split along existing seams: server `subs/`, `migrate/`, `presence/`,
  `metrics/`, client-side rust `ws/`+`http/`, ts store/admin/client,
  python admin, swift InMemoryEngine, dashboard DataBrowserPage (`05af941`,
  `166ae2e`, `7e0d38d`, `ddedaa5`, `7cfddb5`, `1d0c9ff`, `cfd8f14`,
  `443521b`, `4ff95f9`, `fa95f24`). Kotlin's in-memory engine replaces
  post-kind-check `!!` with a `requireInner` helper (`8eee6db`); the ts
  in-memory store's public signatures lost their `any` leak (`6a05ad0`); the
  Go error-code tables are generated from `wire-corpus/error-codes.json`
  (`2c972a3`). OpenAPI drift is checked against the live router (`249574a`);
  index-value typing alignment and the 63-byte name cap are enforced by
  test/const-assert (`59db15b`); the shared-Postgres test harness has a 60 s
  pool ceiling, one retry on PoolTimedOut, and a connect semaphore
  (`179aedd`); the gate fails fast on a stale `ts-client/dist` with the exact
  fix command (`e2722be`); AppState's construction contract is tested at its
  runtime seams (`78d96bd`).
- **Audit-log and webhook-delivery rows commit with the write they describe
  (ENH-047).** On the mutate, scheduled, and workflow paths the
  `rtdb.audit_log` and `rtdb.webhook_deliveries` INSERTs now run inside the
  write's Postgres transaction (`execute_txn_with_side` next to the
  change-feed stamp) instead of best-effort post-commit taps — the outbox
  guarantee: a crash between commit and enqueue can no longer lose audit
  records or webhook deliveries, and a rolled-back write no longer publishes
  taps for a write that did not happen. The semantics change is intended: an
  audit/webhook insert failure now fails the whole write, but both tables are
  server-owned globals ensured at boot, so a failure means Postgres is
  unhealthy. The TTL-reaper, migrate, and merge arms keep the best-effort
  post-commit tap (their per-row/batch transactions make in-transaction
  failure semantics ambiguous at arm level), and `enqueue_for_ops_on` now
  loads all of a database's enabled webhooks with one query instead of one
  `SELECT` per op. Op-feed publication, subscription fan-out, and
  cross-replica NOTIFYs stay post-commit — they must observe only committed
  writes.
- **All six OAuth providers resolve their user through one `resolve_user`.**
  GitHub, Apple, and Microsoft previously carried three near-identical
  `upsert_user` blocks and Google, GitLab, and OIDC three inline
  `ON CONFLICT (email)` inserts; `auth/mod.rs` now owns a single
  `ProviderIdentity` + `resolve_user` pair. Each provider's existing semantics
  were preserved deliberately rather than unified: Microsoft still refuses to
  link by email unless `xms_edov` reports the domain verified (the nOAuth
  defense), and GitHub/Microsoft still answer `PRECONDITION_FAILED` where Apple
  answers `CONFLICT` on a unique-violation race. The one user-visible text
  change is Microsoft's conflict message, now the shared "email already linked
  to another sign-in method"; its wire code is unchanged.
  **Not fixed by this change:** Google, GitLab, and OIDC persist no stable
  per-provider subject id, so a provider-side email change still forks a new
  user row. Closing that needs new `google_sub`/`gitlab_id`/`oidc_sub` columns
  and a migration.
- **Schema push runs through the committer** and invalidates subscriptions on
  backfilled tables at push time. `handle_push_schema` is the eighth
  tap-publishing committer arm (`source = "push"`, no DocOps).
- **`committer.rs` is now the `committer/` module** — `mod.rs`, `lease.rs`,
  `forwarding.rs`, `supervisor.rs`, `taps.rs`, and one `arms/*.rs` per request
  arm. A pure move with no behavior change, but it makes two invariants
  structural instead of conventional: `publish_taps` is visible only to the
  committer and its arms, and `execute_txn` is called only from inside `arms/`.
- **Server integration tests are one binary.** `server/tests/main.rs` is the
  single target and each former `tests/*.rs` is a module of it. Run one test with
  `cargo test --test main <file_stem>::<test_name>`; a new test file needs a
  `mod` line in `main.rs`. The 55 separate binaries each opened their own
  Postgres pool against the shared dev database, which was the documented source
  of the intermittent `oauth_test` `PoolTimedOut` flake.
- **Forwarded requests and replies are spooled.** Both forward channels carry
  only a 36-byte row id into `rtdb_auth.forward_queue`; the JSON body lives in
  that table. A `pg_notify` payload is capped at 8000 bytes, so forwarding
  previously failed for any real mutation or schema push — the origin's notify
  errored, the write fell into the takeover path, and a live owner turned it
  into `CONFLICT`. Spooling also survives a listener reconnect that would have
  dropped an in-flight NOTIFY. Payloads over 16 MiB are refused at the origin.
- **`/admin/clone-db` documentation corrected** — it clones the full snapshot
  (schema and documents, preserving ids, `createdAt`, and `version`), matching
  `export-db` / `import-db` exactly. Storage blobs and scheduled transactions
  are outside the snapshot format and are not copied. Behavior is unchanged;
  only the `0.1.0` changelog entry was wrong.
- **Auth `provider.rs` God file split into the `auth/provider/` module tree
  (ARC-003, `beea806`).** Trait, dispatcher, and route arms now live in
  separate modules; a pure move with no behavior change.


- **Multi-instance presence no longer throttles broadcasts to the gossip beat
  (adversarial round 1 RT-004).** The presence flush task awaited the 50 ms
  flush tick and THEN the 5 s cross-replica beat tick sequentially in one
  loop, so with `RTDB_MULTI_INSTANCE=true` the flush cadence only ran once
  per beat: joins, presenceState changes and leaves stalled or coalesced for
  seconds on the same replica and cross-replica (single-instance was
  unaffected). The flush ticker and the beat ticker now drive independently
  through `select!`; the beat still resyncs peers every
  `RTDB_PRESENCE_BEAT_INTERVAL_MS`. The cooperative `broadcast interval 0`
  mode now runs `expire_peers` too (it never did).

- **Int64 constraint bounds outside the i64 range are rejected at push
  (`7918641`, adversarial round 1 RT-031).** A u64-range literal passed the
  `is_f64()` gate and the runtime bound closure saturated via
  `unwrap_or(i64::MAX)`, silently clamping every row; a negative
  out-of-range bound arrived as f64 and got the misleading "must be an
  integer" message. Push now rejects any int64 bound outside i64 and names
  the range.
- **Migrate evalExpr writes are validated (adversarial round 1 RT-011,
  `fca909f`).** 'set' must name a declared field at plan time, and the apply
  layer re-reads touched docs running the write path's type + constraint
  checks — the SQL-evaluated result can no longer land outside the declared
  schema. Wire-visible: a populate-then-add flow must add the field first.
- **Delete + recreate of the same db name no longer breaks schema history
  (adversarial round 1 RT-015, `d4907ef`).** The ddl ensure-registry
  memoized the per-pool side-table init; drop-db now evicts the entries for
  the dropped name so the recreated db re-runs ensure_table instead of
  reading a missing table (opaque 500 on push) until restart.
- **Non-injective physical index names are rejected at push (adversarial
  round 1 RT-010).** The generated name `i_{table}_{index}` (and the trigram
  `tg_…`) uses `_` as both separator and a legal name character, so
  `a_b.c` and `a.b_c` both map to schema-scoped `i_a_b_c` and the second
  CREATE INDEX failed at apply time with an opaque 500. Push validation now
  rejects the collision naming the physical name.
- **trgm search matches the query text literally (adversarial round 1
  RT-013).** The `mode: "trgm"` substring search interpolated its `%…%`
  ILIKE pattern raw, so a query of `%` matched every row and `_` acted as a
  single-character wildcard — diverging from the documented SUBSTRING
  semantics and from every in-memory engine. The server now escapes `\`,
  `%` and `_` (Postgres's default LIKE escape character); the wire corpus
  pins `%` → only `100% sure`, `_`/`a_c` → no hits.
- **distinct over an int64 index returns decimal strings (adversarial
  round 1 RT-014).** The terminal projected the raw typed column through
  jsonb, decoding as a JSON number that loses precision past 2^53 in every
  JS/double client; it now projects `to_jsonb(col::text)` — the same
  decimal-string convention aggregate sum/min/max use — and orders by the
  string form. Aggregate `avg`/`sum` whose double-precision result
  overflows now return BAD_REQUEST ("value out of range") instead of a
  500 INTERNAL; all six client engines mirror both behaviors.
- **`POST /admin/mint-token` rejects unknown restriction fields (adversarial
  round 1 RT-017).** A misspelled `readOnly` (`readonly`, `read_only`) or
  `tables` (`table`) was silently ignored and a **full read-write** token
  minted. The request now fails `deny_unknown_fields` validation with a 400
  naming the unknown field; correctly-spelled mints are unchanged. Noted in
  FEATURE_MATRIX row "One-shot HTTP for machines" (admin-surface strictness).
- **A table-scoped machine token can no longer drive out-of-scope scheduled
  or workflow execution (adversarial round 1 RT-018).** A token minted with
  `tables: [notes]` could claim an external job whose txn writes `tasks`
  (its body was returned to the worker), finalize such a job with a valid
  lease, and signal a workflow whose steps write outside the allowlist.
  Claims now scope-filter candidates before leasing (an out-of-scope job
  stays pending for a worker scoped for it), finalize authorizes the job's
  txn tables (`FORBIDDEN`), and signal authorizes the run's spec tables —
  the same gate a scoped creator already faced at start.
- **`PATCH /admin/config` bounds `sessionTtlDays` (adversarial round 1
  RT-025).** Any value ≥ 1 was accepted; `i64::MAX` overflowed the
  epoch-ms expiry arithmetic and every admin/OAuth session was born
  expired. The patch (and the `RTDB_SESSION_TTL_DAYS` env seed) now cap
  the TTL at 3650 days; above that the patch answers 400.
- **Share-grant signed URLs die with the grant (adversarial round 1
  RT-028).** `GET /share/{token}/signed-url` kept minting after the granted
  row was deleted (the doc share already answered the generic rejection),
  and a minted URL's expiry (up to 7 days) outlived the grant. The mint now
  re-verifies the granted doc (gone row → generic 401) and clamps the
  URL's expiry to the grant's own.
- **`POST /admin/logout` also invalidates the bearer-presented session
  (adversarial round 1 RT-032).** The route only consulted the session
  cookie, so a logout that presented the session as the `Authorization`
  bearer returned 204 while the session stayed valid. The bearer session
  row is now deleted too; a bearer holding the admin key itself remains a
  harmless no-op.
- **The admin CSRF nonce is now a signed double-submit value (adversarial
  round 1 RT-034).** The old scheme only compared the `rtdb-admin-csrf`
  cookie to the `X-Rtdb-Csrf` header, so a cookie-tossing attacker who could
  set BOTH passed trivially. The nonce is now `{nonce}.{HMAC(key,
  session_token, nonce)}` — forgeable only with the victim's session token.
  Pre-upgrade bare nonces fail closed and self-heal on the next dashboard
  poll; the login/OAuth-session/anonymous mint paths sign too. Bearer
  requests are unaffected (they never relied on the ambient cookie).
- **OAuth begin with an unconfigured provider answers `NOT_CONFIGURED`
  (503) before any origin validation (adversarial round 1 RT-036).** The
  route previously answered 400 "missing origin" when the provider wasn't
  even configured, and its 503 carried code INTERNAL. The `origin` param is
  now optional, the provider check runs first, and the new wire code
  `NOT_CONFIGURED` (HTTP 503) names the server-state condition; mirrored in
  all six clients' error-code tables.
- **NUL (U+0000) is rejected with a 4xx envelope on every surface (adversarial
  round 1 RT-012).** Postgres text/jsonb cannot store U+0000; a NUL in a doc
  string or object key, an index eq or filter value, or search text used to
  surface as an opaque 500 INTERNAL. Doc writes now fail SCHEMA_VIOLATION
  naming the field path; eq/filter values and search text fail BAD_REQUEST;
  a vector component beyond the physical float4 range fails at validation
  too. All six client in-memory engines mirror the rules; the wire corpus
  pins the error codes across all seven runners.
- **Dependency and CI-audit pins (`c52c1b7`, `940f4cf`, `9977278`,
  `a5e6bfe`).** ecdsa bumped to 0.17.1 clearing RUSTSEC-2026-0675 and the
  serde trio moved off yanked 1.0.229; the go toolchain is pinned to
  go1.27.5 clearing the net/http2 stdlib advisories, govulncheck runs with
  `GOTOOLCHAIN=auto`, and the kotlin jacoco plugin resolves 0.8.12 from
  Maven Central.
- **A revoked WS credential no longer keeps a live presence session
  (adversarial round 1 RT-008).** `presenceState` published with no per-op
  authorization re-check (join had one), and the presence fan-out delivered
  to every session with no credential-liveness check — so a token revoked
  after the handshake kept receiving other members' states and publishing
  its own indefinitely. `presenceState`/`leavePresence` now re-run
  `authorize_op`, and a new liveness sweep (`ws_liveness.rs`, documented in
  ARCHITECTURE) evicts a connection whose credentials stopped validating
  within 5 s, closing it with the auth close code (4401) and removing its
  subscriptions and presence sessions for every watcher.
- **Concurrent uploads can no longer overshoot the storage quota (adversarial
  round 1 RT-005).** Every streaming upload sampled the same cached `used`
  baseline and checked only its own running bytes, so 20 parallel 400 KB
  uploads stored ~8 MB against a 1 MiB cap (7.6x over). Each upload now
  publishes its running total into a shared per-db in-flight counter and the
  per-chunk check reads `baseline + shared total`: over-cap uploads abort
  mid-stream and commit nothing, and the reservation is released on both the
  commit and the abort path. Three follow-throughs closed the residual gaps
  (`04a7022`, `aeba995`, `ef0933c`): the post-upload cache refresh is
  awaited under the new per-db upload lock whose post-acquisition baseline
  (plus the lock itself) replaced the racy counter, and the quota basis
  counts blob bytes LOGICALLY (`SUM(size)` — the listing's basis) instead of
  on-disk, which TOAST compression undercounted ~3x.
- **Forwarding-header trust can be scoped to proxy CIDRs (adversarial round 1
  RT-006, SEC-201 follow-through).** With the shipped `RTDB_TRUSTED_PROXY=true`
  default on a directly reachable port, spoofed `CF-Connecting-IP` /
  rightmost-XFF headers minted a fresh per-IP rate-limit bucket per request,
  bypassing the admin-login brute-force limit, the anonymous mint limit and
  the public storage limit. A new boot var `RTDB_TRUSTED_PROXY_CIDRS` (empty
  default = unchanged behavior) restricts the header trust to connections
  whose TCP peer sits inside the configured ranges, and header values must
  now parse as IPs — a garbage value can never become the rate-limit key.
- **Blob dedup is scoped per owner (adversarial round 1 RT-007).** The
  content-hash dedup returned another principal's blob row: token B's upload
  of identical bytes got token A's id (with A's stored content type echoed
  over B's), B could not delete the id it was handed, and A's delete made
  B's blob vanish. The per-db dedup unique index is now
  `(sha256, coalesce(owner_id,''))` — created for new databases, migrated by
  `ensure_table` for existing ones — so identical bytes from a different
  principal store a fresh row with its own id, content type and delete
  authority. Same-owner re-uploads still dedup (ENH-008 preserved).

- **Paginate over an optional indexed field pages every row in both
  directions (adversarial round 1 RT-003).** The ASC keyset resume predicate
  compared `col > $v`, which never matches a stored NULL, so the whole NULL
  sort group (explicit null and absent optional fields alike) silently
  vanished from page 2; minting the cursor read the last doc with
  `.ok_or(internal)`, so every DESC page over such an index failed with a
  500 whose body carried an internal message. Cursor minting now emits JSON
  null for absent fields (the same encoding resume decodes) and the ASC
  resume predicate opens into the NULL group with an explicit
  `OR col IS NULL` arm; DESC needs none (its NULL group sorts first). Pinned
  by `wire-corpus/semantics/paginate-null-group-{asc,desc}.json`.

- **WS slow readers are dropped by enqueue-time outbound caps, not OOM-killed
  (`c3d7b64`, adversarial round 1 RT-001).** A `/sync` client that stopped
  reading while full-table subscriptions re-ran grew an unbounded outbound
  queue (multi-GB of snapshots) and the kernel killed the whole server,
  taking every tenant's connections down. The outbound queue is now a bounded
  channel whose send enforces 1024 frames / 16 MB of queued payload at
  enqueue time — subscription fan-out, presence flushes, change feeds and
  replies all count — and a connection that trips either cap is disconnected
  while every other client keeps working. README documents the slow-client
  policy; `docs/ARCHITECTURE.md` carries the reasoning.
- **Int64 filters compare exactly on the jsonb path (adversarial round 1
  RT-002).** Unindexed int64 comparisons compiled to `::float8`, so past
  2^53 `eq 9007199254740993` matched — and `deleteByQuery` destroyed — the
  row holding `9007199254740992`, while the exact int64 decimal-string form
  (the documented wire convention) was rejected on that path and required on
  the indexed path. Both paths now compile int64 comparisons to exact
  `int8`/i64 binds and accept the same value kinds (int64 string or integral
  number); a fractional/exponent number is a kind mismatch on both. Pinned
  by `wire-corpus/semantics/int64-filter-exactness.json`.
- **A malformed `X-Rtdb-Protocol` header is a 400 (adversarial round 1
  IMP-007).** A present header that did not parse as a `u32` (`abc`, `-1`,
  `3, 2`, `3.0`) was silently treated as version 1, so a skewed client
  declaring `4.0` got v1 semantics instead of the diagnosable
  `UNSUPPORTED_PROTOCOL`. On `/api/*` and `/admin/*` the header must now be
  a positive integer; anything else is `BAD_REQUEST` (400). An absent
  header still means version 1, and every SDK sends a positive integer, so
  no shipped client is affected.
- **Admin mutate names `limit` when a by-query step busts the budget
  (adversarial round 1 IMP-006).** For the `RTDB_MAX_AFFECTED_DOCS` budget a
  `patchByQuery`/`deleteByQuery` step with no `limit` counts as 1000, so it
  was rejected ("could affect up to 1000 document(s), exceeding the limit
  of 100") on a three-row table with nothing saying why. The message now
  states that an unbounded step counts as 1000 and that a `limit` of at
  most the cap is what makes it pass; the README row documents the same.
- **A Postgres outage answers 503 `OVERLOADED`, not 500 `INTERNAL`
  (adversarial round 1 RT-020).** While the backing Postgres is unreachable
  (stopped container, dropped connection, shutting down), `/api/mutate` and
  `/api/query` answered 500 `INTERNAL` — the code documented for unexpected
  server errors — so a client that treats 500 as non-retryable dropped
  writes and error-rate alerts fired on an infrastructure blip. Only a
  pool-acquire timeout was classified as `OVERLOADED`. Connection-class
  sqlx errors (`Io`, `PoolClosed`, `Tls`, `WorkerCrashed`, `Protocol`) and
  database errors with SQLSTATE class `08` or `57P01`–`57P03` now map to
  `OVERLOADED`/503 on HTTP and WS alike, logged at `warn` like the pool
  timeout. A statement that fails on a healthy connection (statement
  timeout, division by zero, too many connections) stays `INTERNAL`. A 503
  on a write does not say whether it committed — the connection can drop
  after the commit was sent — so pass an `idempotencyKey` to make the
  retry safe.
- **A NUL character in any client string is a 400, not a 500 (adversarial
  round 1 RT-016; also covers RT-012's document/filter shapes).** Postgres
  cannot store U+0000 in `text` or `jsonb`, and the driver's rejection went
  through the `Internal` catch-all: nine routes, `/api/mutate` included,
  answered 500 `INTERNAL` with an ERROR log line for a `\u0000` in a body
  string or a `%00` in a query or path parameter. A JSON body is now
  rejected by the `ApiJson` extractor before the handler runs, naming the
  field (`"txn.steps[0].doc.title": string contains a NUL character…`; an
  object key is reported without being echoed). Everything that is not a
  JSON body — query and path parameters, WebSocket frames — is classified
  at the database by SQLSTATE (`22021`, `22P05`) and answers the same
  `BAD_REQUEST`. SQLSTATE `54000` (a NUL in the SQL text itself) stays a
  500 on purpose: that would mean a value was interpolated instead of
  bound.
- **Unknown API paths are a JSON `404`, never the dashboard's HTML
  (adversarial round 1 RT-019).** With `RTDB_STATIC_DIR` set, the SPA
  catch-all answered every unmatched path with a 200 `index.html`,
  `/api/nonexistent` and `/admin/nonexistent` included, so an SDK that
  typo'd a route or added a trailing slash parsed HTML as a success. The
  fallback now answers the standard `NOT_FOUND` envelope for anything
  under `/api`, `/admin`, `/auth`, `/share` or `/storage/`; other paths
  still deep-link to the SPA (`/storage` alone is a dashboard page). In
  API-only mode every unknown path gets the same envelope instead of
  axum's empty-bodied 404.
- **Every HTTP rejection is the `{code, message}` envelope; new
  `METHOD_NOT_ALLOWED` (405) wire code (adversarial round 1 RT-035).**
  axum's own rejections bypass the envelope: a missing query parameter on
  `/auth/*/begin`, `/auth/*/callback`, `/auth/state` and `/auth/login` was
  a plain-text 400, a wrong content type on `/auth/apple/callback` a
  plain-text 415, `{}` to `/admin/db/{db}/explain` a plain-text 422 while
  its sibling admin routes answered a JSON 400, a plain `GET /sync` a
  plain-text 400, and a wrong method an empty-bodied 405. Every raw
  `Query`, `Form`, `Json` and `Path` extractor is replaced by envelope
  wrappers (`ApiQuery`, `ApiForm`, `ApiPath` beside the existing
  `ApiJson`), the `/sync` handshake rejection and the admin schema-read
  middleware's path rejection answer the envelope, and a router-wide
  method-not-allowed fallback returns `405 METHOD_NOT_ALLOWED`.

  **New wire code:** `METHOD_NOT_ALLOWED` (HTTP 405) is added to
  `wire-corpus/error-codes.json` and mirrored into all six clients'
  error-code types (TS, Rust and Go tables regenerated from the fixture;
  the Python, Swift and Kotlin enum cases hand-mirrored). It is
  HTTP-only; the WS transport has no methods. A client that switches
  exhaustively on the error-code type needs the new case.

  **Verified by a sweep, not by hand:** `error_envelope_test` scans every
  registered route and sends five methods with and without credentials,
  plus a non-UTF-8 path segment on every parameterised route; any 4xx/5xx
  that is not JSON `{code, message}` fails. That sweep is what found the
  non-numeric `{version}` path and the middleware's path rejection, which
  a hand list would have missed.
- **An upload over `RTDB_MAX_FILE_SIZE` is `413 PAYLOAD_TOO_LARGE`, not
  400 `BAD_REQUEST`; new wire code (adversarial round 1 IMP-012).** The
  size limit itself used to answer 400 `BAD_REQUEST`, the same code as a
  malformed request, so a client could not tell "too big, split or
  resize" from "bad request" without parsing the message. Both upload
  routes (`POST /api/storage/{db}` and the admin twin) now answer 413
  with code `PAYLOAD_TOO_LARGE`, and the message names the limit in
  bytes (`upload exceeds max file size of 1048576 bytes`). The boundary
  is unchanged: a body of exactly the limit is accepted, and the limit is
  still enforced while streaming.

  **New wire code:** `PAYLOAD_TOO_LARGE` (HTTP 413) is added to
  `wire-corpus/error-codes.json` and mirrored into all six clients'
  error-code types (TS, Rust and Go tables regenerated; Python, Swift
  and Kotlin hand-mirrored). It is HTTP-only. No SDK branched on the old
  400 for this case.
- **A typo'd `ttlSeconds` on a signed-URL mint is a 400, not a silent
  1-hour default (adversarial round 1 IMP-013).** `GET /api/storage/{db}/{id}/signed-url?ttlSeconds=abc`
  and `ttlSeconds=1.5` were ignored and the mint fell back to the 3600 s
  default, so a typo produced an hour-long public URL instead of an
  error — while the storage listing next to it answered 400 for the same
  garbage, and a JSON-body `ttlSeconds: 1.5` on share-grants was a 400.
  Both mint routes (the authed one and `/share/{token}/signed-url`) now
  parse the parameter through one `signed_url::ttl_from_param`: absent or
  empty is the default, an integer is clamped as before, anything else is
  `BAD_REQUEST`. The image-transform quality also had two messages for
  one constraint (`q must be 1..=100` when unparsable, `q must be between
  1 and 100` when out of range); both now read `q must be between 1 and
  100`.

  Not changed: a JSON body with a wrong field type (`ttlSeconds: 1.5` on
  share-grants) still answers 400 `BAD_REQUEST` with the deserializer's
  reason, which names the field and the expected type. That is how every
  JSON body error on every route is reported since RT-035; replacing it
  with a fixed message only here would make this one field less
  diagnosable than the rest.
- **`RTDB_POOL_MAX_CONNECTIONS=0` fails boot with a named error instead of
  panicking (adversarial round 1 RT-039).** The knob had no lower bound, so a
  zero passed `Config::from_env` and the pool build died inside sqlx's queue
  constructor (`capacity must be non-zero`) — an opaque crash loop under
  `restart: unless-stopped`. Boot now exits with `failed to load
  configuration: RTDB_POOL_MAX_CONNECTIONS must be >= 1 (got 0); raise it or
  unset it to use the default (75)`.
- **An unusable `RTDB_BACKUP_CRON` fails boot while backups are enabled
  (adversarial round 1 RT-040).** `RTDB_BACKUP_ENABLED=true` with a malformed
  cron booted healthy: the backup task logged `backup cron invalid; sleeping`
  once a minute and never wrote a dump, so the missing backups surfaced only
  when a restore was needed. The cron now goes through the scheduler's own
  calculator at config load and boot exits naming the variable — which also
  rejects a well-formed expression with no future fire time (`0 0 31 2 *`).
  With backups disabled the cron is still unchecked.

- **`parMeshV1` refusals name the capability and the permitted surface
  (`8d9fbad`, card `01a25b7e`).** Every host-capability refusal was the bare
  `operation is not permitted by host capability`, which reads like a transient
  fault: a CLI that had picked up a par-mesh host token from another tool's
  dotenv retried or blamed the server instead of fixing its credential. The
  message now continues `parMeshV1 (host "<host>"): …` with what that token may
  do — read and write the `agents` and `messages` tables, insert and patch only,
  the insert and patch rules it must keep, the par-mesh field types, or the four
  WebSocket frames a host token may send. `FORBIDDEN` and the leading clause are
  unchanged, so a client matching on either keeps working. No wire vocabulary
  change; the WS frame guard in `ws.rs` now builds its refusal through
  `host_policy::denied`.
- **hybridSearch no longer drops zero-vector docs on pgvector 1.0.0
  (`fdcedcf`).** The fusion CTE is now materialized: when inlined, the planner
  satisfied the distance ordering from the HNSW index scan, and that index does
  not contain zero-norm vectors for cosine (documented pgvector behavior,
  exposed by 1.0.0's default iterative scans) — a doc whose embedding is all
  zeros silently vanished from the union. Hybrid union semantics are
  table-truth now; `vectorSearch` keeps its ANN top-K behavior on every
  pgvector version.
- **CI provably reproduces the pgvector build (`7020cc3`).** The dev/test
  Postgres image is pinned by digest after the upstream `pgvector/pgvector:pg17`
  tag refresh (2026-12-08) changed vector-search semantics under identical
  server code and red CI; the pinned digest is the verified 0.8.5 build until
  the 1.0.0 migration is evaluated.
- **Every cross-replica LISTEN loop now recovers from a silent reconnect
  (ARC-301, `1f291dc`).** sqlx 0.9's `PgListener::recv` reconnects on its own without
  reporting the loss, so the schema, op-feed, presence and forward listeners
  never noticed a dropped connection: a schema push published during the gap
  left a replica serving a stale schema until the next push. All six listeners
  now run on one driver (`notify::run_pg_listener`) that polls `try_recv` with
  eager reconnect off and runs a per-listener `on_connect(reconnected)` step.
  The schema listener drops its whole cache on reconnect, and `SchemaCache`
  gains a 300 s time-to-live as a backstop. The schema listener also decoded
  its payload as a `(String, String)` tuple while `publish_schema_changed`
  sends a JSON object, so every cross-replica schema invalidation was logged
  and dropped; it now decodes the object. New Prometheus counter
  `rtdb_listener_reconnects_total{listener}` (introduced under the name
  `rtdb_notify_listener_reconnects_total` and renamed by ENH-058 before any
  release). Multi-instance only; no wire change.
- **A request that meets a committer shut down by a lease loss is resubmitted
  instead of failing `INTERNAL` (card `01a247c1`, `c870e77`).** A caller whose send met a
  closed committer channel got `INTERNAL: committer task is no longer running`
  even though the request never entered the queue. `Committers::submit` now
  evicts the stale entry and resubmits once, and only a second closed receiver
  surfaces the error (`RtDbError::committer_gone()`). The lease-loss drain
  closes the receiver before collecting, so a request accepted after the old
  empty-check is answered CONFLICT rather than dropped with the task. A reply
  dropped by a task that panicked stays `INTERNAL` (`committer_dropped_reply()`),
  an unknown outcome that is never retried. Multi-instance only; no wire change.
- **Write-set invalidations are re-fanned instead of dropped (`b9d6529`,
  QA-102).** A failed spool insert on the publisher, a missing spool row on
  the receiver, and a failed schema fetch each silently dropped a
  cross-replica invalidation, leaving peer subscriptions stale until the
  next write touched their tables. The publisher now publishes a compact
  db-wide payload when the spool broadcast fails; an unavailable spool row
  or an `all=true` payload re-fans every subscription of that database, and
  a failed schema fetch retries once before re-fanning the db.
- **Committer quiesce failures are logged (`f77b636`, QA-103).** A failed
  barrier, lock acquisition, or recovery-lease release cleared the quiesce
  flag with `let _ =`, leaving a database quiesced with no trace of why.
  Both paths now log at error level with the database and generation;
  caller-visible behavior is unchanged.
- **Kotlin and swift clients log best-effort WebSocket sends (`b3464c9`,
  QA-105).** Both swallowed every fire-and-forget send failure (heartbeat,
  acks, unsubscribe, presence relay, replay), leaving a dying session
  without a trace. One `sendBestEffort` helper per client now logs at debug
  level, mirroring the go client's `sendFrameBestEffort`.
- **The last dashboard `useExhaustiveDependencies` ignore is gone
  (`eb07671`, QA-111).** DocumentHistoryPanel's mount-only effect suppressed
  the hook lint over an unmemoized `load()`; the load is now memoized on its
  real inputs, so the effect also reloads when they change.
- **Multi-instance LISTEN reconnect recovery now runs (cards `01a247295`,
  `01a246eda`).** Under sqlx 0.9 `PgListener::recv` reconnects on its own
  after a lost connection without reporting it, so two recovery paths written
  against an error-returning `recv` never ran: the write-set listener's
  ARC-205 sweep (a shadow replica kept stale live-query results until the
  next write touched those tables) and the config listener's
  reload-on-reconnect (a replica kept stale hot config until the next patch).
  Both listeners now poll `try_recv` with eager reconnect off and run their
  recovery on the reported loss. The config listener also retries a failed
  reload instead of dropping that notification. `RTDB_MULTI_INSTANCE` only.
- **The remaining five request-path schedule cold guards no longer run
  scheduler DDL per op (card `01a1f99b`).** The `38a98a6` memoization missed
  the WS `ListSchedules`/cancel/pause/resume arms and the three
  `/admin/db/{db}/schedules` endpoints; a client polling schedules every 30s
  re-ran the full 10-statement DDL set each poll — 18.7k "already exists,
  skipping" notices in 15h on production, and on 2026-11-20 10:02–10:10 UTC
  the queued ensure ALTERs stacked five deep behind a slow-postgres window and
  blocked `db_director.scheduled_txns` reads for ~8 minutes (the 2026-11-12
  livelock mechanism, replayed). All five sites now use the memoized
  `ensure_table_cached`.
- **`POST /api/schedule/claim` now delivers the `tz` field (`8a55d03`).**
  The wire struct and five of six client mirrors documented `tz` on
  `ClaimedSchedule`, but the claim response never populated it — the drift
  the new http-shapes verification exists to catch.
- **Request-path cold guards no longer run scheduler DDL per request
  (`38a98a6`).** Every claim/finalize/manage/list/enqueue call executed
  `ensure_table`'s eleven ACCESS EXCLUSIVE DDL statements; external claim
  pollers held a production instance at ~2.2 full ensures/second for 10
  hours, starving per-database scheduler queries for up to 604s. The cold
  guards now memoize per process (first call runs the DDL, then a set
  lookup); boot/spawn paths keep the uncached ensure so a dropped table
  self-heals on the next scheduler respawn.
- **Schema pushes and the backup window can no longer starve the query pool
  (2026-11-04 prod incident).** A push whose tables map already matches the
  committed schema is now a true no-op (no DDL, no transaction, no history
  row), concurrent pushes to one database coalesce into a single DDL pass
  behind the committer, a server-wide DDL admission gate caps concurrent
  schema-DDL passes at 2 with a 30 s bounded wait (`409 CONFLICT`, retryable)
  and a 30 s `lock_timeout` inside gated DDL transactions, and the backup
  drains the DDL slots before dumping (changed pushes defer with a retryable
  409 while a backup runs; unchanged re-pushes still succeed). During a
  simulated backup+ALTER collision ordinary mutations keep being served
  (`schema_collision_test`). The 2026-11-04 03:00Z incident (2,153
  pool-timeouts, ~9 minutes of fleet-wide 500s across kanban/mesh) traced to
  exactly this collision.
- **Storage quota and admin stats now report one accounting basis (server —
  FEATURE_MATRIX #26).** Enforcement measured user data + blobs while also
  charging engine bookkeeping: the change log (`changes`/`change_head`) and
  `workflows` were charged against the byte cap, but
  `GET /admin/dbs/{db}/stats` reported document-table bytes only as
  `storageUsedBytes` — a change-log-heavy db could hit `QUOTA_EXCEEDED`
  (HTTP 507) while the dashboard advertised headroom (the-cube b8d4af5: 507 at
  2 GiB with admin stats reporting 1 GiB). `UsageCache::measure` now excludes
  the full engine bookkeeping set (`meta`/`mutations`/`mutation_cache_v2`/
  `scheduled_txns`/`schema_history`/`workflows`/`changes`/`change_head`), and
  `db_stats` reports that same measure as `storageUsedBytes` (`totalSizeBytes`
  stays the document-table subtotal shown per table). Caps are unchanged,
  growing writes are still rejected at the same cap, and the change log stays
  bounded by its own row-count retention.
- **A forwarded mutate carrying no idempotency key is given a server-minted
  one.** A reply racing the forward timeout is dropped, and the origin then
  takes over and resubmits the same write — which, for an unkeyed mutate,
  executed it a second time after the owner had already committed it. The key is
  stamped on both the forwarded payload and the request the takeover may
  resubmit, so the resubmission comes back as a replay of the first outcome.
- **`merge_users` no longer walks stale registry rows.** It iterated every
  `rtdb_auth.databases` row; rows whose backing schema is gone (leaked from an
  aborted run) each cost a committer spawn plus ensure-table DDL against a
  missing schema, so one merge took tens of minutes and looked like a hang. The
  iteration is now filtered by a single bulk `information_schema.schemata`
  probe.
- **Missing admin CSRF cookies self-heal.** A browser holding a valid session
  cookie but no `rtdb-admin-csrf` cookie (a login predating the CSRF deploy) is
  issued one on its next request instead of being logged out.
- **Backup restore is idempotent on retry** — the target is pre-dropped, so a
  retried restore no longer fails against the leftovers of the first attempt.
- **Upsert-insert stamps the TTL `defaultDurationMs`.** The server's upsert
  insert branch applied field defaults but skipped the TTL stamp, so a document
  born via upsert on a TTL table silently carried no expiry — and diverged from
  all four client engines, whose shared insert paths stamp it. Upsert-update and
  replace are unchanged.
- **ts-client server-stamped fields are optional in insert/replace types.** The
  server accepts an insert that omits a table's `updatedAtField` or
  `autoIncrementField` (the stamp runs before required-field validation), but
  the ts-client's `WithoutSystemFields` type kept them required, forcing callers
  to pass a dead value the server immediately overwrote. Read types keep them
  required, since every stored doc carries them.
- **ts-client and python-client raise `RtDbError` on a 2xx response with no JSON
  object body**, instead of failing later with a confusing parse error.
- **Concurrent database creation no longer races `pg_extension_name_index`** —
  extension installs are serialized.
- **In-memory `push_schema` parity across the client engines** — index-flip
  detection, schema validation, and TTL/indexable-field validation now match the
  server.
- **Closed critical coverage gaps in go-client and dashboard** (fast-leg
  batch, `c5be668`), pinned the `insertOnly` row-replay boundary and
  documented it upstream to par-mesh (SEC-005, `cc9ab0c`), and pinned the
  rate-limit clock and the lease-lock poll, fixing two Release-flake sources
  (`0f6a19c`).
- **A subscribe refused by `RTDB_MAX_SUBS_PER_DB` ships no result
  (adversarial round 1 RT-024).** The committer's Subscribe arm ran the
  initial query and queued its `queryUpdate` before checking the per-db
  subscription cap, so an over-cap client received a full result and then
  `subscribeErr` `QUOTA_EXCEEDED` for the same `queryId` — data that was
  never kept live — and every refused subscribe still cost one query. The
  cap check now runs first: an over-cap subscribe is answered with
  `subscribeErr` alone and runs no query.
- **The WebSocket frame-rate limit is a true rolling window (adversarial
  round 1 RT-042).** README promises `200 frames per rolling 10 s window`,
  but the per-connection limiter counted frames in a fixed 10 s window that
  reset on its boundary, so 199 frames just before it and 200 just after it
  — 399 in 600 ms — were all admitted: twice the documented rate, on every
  boundary. The limiter now keeps the arrival time of the last 200 frames
  and refuses any frame that lands within 10 s of 200 earlier ones. A steady
  client is unaffected; only a burst timed across a boundary is.
- **Subscription pushes no longer stack up for a lagging connection, and the
  outbound queue stores wire text (adversarial round 1 RT-022 — suspected
  cause corrected).** Each subscription now has one
  slot in its connection's outbound queue: until the writer has sent the
  previous `queryUpdate`, a newer result replaces it, so a reader that has
  fallen behind is owed one frame per subscription instead of one per change
  (every `queryUpdate` carries the whole result, so nothing is lost). The
  queue also holds the serialized frame rather than the typed message — a
  queued `serde_json::Value` cost several times its serialized size, so the
  16 MB per-connection ceiling bounded less memory than it claimed — and
  each frame is serialized once instead of twice. RT-022 blamed the
  outbound queue for the server OOM at a 256 MB limit; measured on that
  workload these changes make no difference to memory, because the growth
  is the fan-out pass's working set plus allocator arena retention, not
  queued frames. See `docs/ARCHITECTURE.md` (Outbound slow-client policy)
  for the measurements; the fan-out change in the next entry is what
  brings the memory down.
- **A fan-out pass no longer holds every subscriber's result until the
  slowest one finishes (adversarial round 1 RT-022).** This is where the
  memory RT-022 reported was actually going. A write re-runs every affected
  subscription 16 at a time and kept each `QueryResult` — a document tree
  several times its serialized size — until the whole pass applied, so the
  pass's working set was (affected subscriptions × result size) however fast
  subscribers read, and glibc's per-thread arenas retained what it freed.
  Each re-run is now reduced the moment it finishes (canonical result,
  refreshed boundary, and the push text when one is owed), so a result
  lives only for its own re-run. Measured on the RT-022 workload (150
  subscribers to one 500-row query, 50 writers, 256 MB server, release
  build), peak anonymous memory: 254 MB → 94 MB over 60 s, and 254 MB
  (pinned at the container limit) → 118 MB over 100 s. Write latency and
  the subscribers' delivered updates were unchanged between the runs. The
  push protocol and the skip-verification bookkeeping are untouched; the
  `sub_invalidation_test` matrix pins the boundary refresh.
- **A protocol violation on an authenticated WebSocket is reported as
  `protocolErr`, not `authErr` (adversarial round 1 IMP-010).** Every
  post-auth violation — an undecodable frame, an unknown frame type, an
  out-of-order `auth`, a binary frame, an oversized frame, the frame-rate
  limit — was answered with `authErr` before the `4400` close, although the
  credentials were fine. A client that treats `authErr` as terminal for its
  credentials misread it: the ts-client, for one, dropped to
  `unauthenticated` and stopped reconnecting. These are now a new server
  frame, `{"type":"protocolErr","error":{code,message}}`; the socket still
  closes with `4400`. The message for a frame that failed to decode now
  names the frame and carries serde's text with the path to the field
  (`malformed subscribe frame: query.limit: unknown field `limit`,
  expected ...`) instead of a fixed "malformed message". **A new server
  frame type:** the six clients'
  wire modules all know it (pinned by the `wire-corpus.json`
  `server_messages` section), and a client that does not recognize it
  ignores it and sees the close. `authErr` is unchanged where it is
  literally true: before `authOk`, and for a credential revoked or expired
  since the handshake.
- **Replies already owed to a WebSocket client are delivered before the
  error that closes its connection (adversarial round 1 IMP-005).** When the
  server dropped a connection for a protocol violation or a revoked
  credential, it wrote the error frame straight to the socket, past the
  outbound queue. Everything still queued behind it was discarded: in the
  campaign's 201-ping test 168 of 200 pongs arrived, and for a client that
  had sent a mutation and then a bad frame the `mutateOk` of a write that
  HAD been applied was lost, leaving the client unable to tell whether it
  committed. The error is now the connection's last queued frame, so the
  queue drains in order — earlier replies, then the error, then the close —
  and no further frame from that client is handled once the error is
  queued. The queue is bounded (1024 frames, 16 MB) and each send keeps its
  30 s timeout, so the drain cannot hold a stalled connection open.
- **An oversized `/sync` frame gets the documented `4400`, not a silent
  disconnect (adversarial round 1 RT-030).** README's connection-limits
  table promises `4400` for a frame over 64 KB. The WebSocket protocol layer
  was set to the same 64 KB limit and rejected the frame first, so the
  application's check never ran: the socket was dropped with no close frame
  (the client sees `1006`, indistinguishable from a network drop, which
  invites a reconnect-and-resend loop), and before `authOk` the client was
  told `UNAUTHORIZED`. An oversized frame is now answered with the error
  frame and `4400` (`protocolErr` after `authOk`, `authErr` before it),
  naming `frame too large`. The cap itself is unchanged at 64 KB; the
  protocol layer's limit moved to 128 KB so the oversized frame reaches the
  handler whole, and a frame past that is refused the same way as best
  effort.

### Security

- **Storage `Cache-Control` follows how the request was authorized
  (adversarial round 1 RT-029).** Every storage serve — a signed URL, the
  bearer-authenticated `GET /api/storage/{db}/{id}`, and the unsigned
  opaque `GET /storage/{id}` — sent `Cache-Control: public,
  max-age=31536000, immutable`. A signed URL minted for one second
  therefore stayed fresh in a CDN or browser for a year, past its `exp` and
  past a later delete, and the `public` directive let a shared cache store
  a response that was authorized by an `Authorization` header and replay it
  without the header (RFC 9111 §3.5). A signed URL now answers `public,
  max-age=<seconds left on the signature>`, rounded down. An authenticated
  serve answers `private, max-age=60`. The unsigned opaque URL keeps the
  one-year `immutable` header. The header is the same on the plain serve,
  on `Range` replies and on transformed renders. A cache that fronted
  authenticated storage serves for longer than a minute per request now
  fetches from the origin more often.
- **Live subscriptions are re-authorized on the push path (SEC-301,
  `2d2a2a1`).**
  `fan_out` used to re-check only host-capability tokens and session
  revocation, so an admin removed from `rtdb_auth.admins`, a revoked or
  expired admin session, a revoked machine token, a de-allowlisted user and
  an anonymous user whose database lost anonymous access all kept receiving
  `queryUpdate` pushes until they disconnected. Every batch now runs one
  `auth::push_still_authorized` check per unique credential and drops dead
  subscribers before publication; a transient database error retains them.
- **Share-grant and signed-URL mints enforce the caller's own access
  (SEC-302, SEC-303, `9270881`, `abd5854`).** `POST /api/db/{db}/share-grants` now checks the
  token's table allowlist, reads the target row under the caller's own
  per-row context (a hidden row answers like a missing one, 404) and enforces
  the blob owner; `GET /api/storage/{db}/{id}/signed-url` enforces the blob
  owner like the authed serve route. The admin key keeps its instance-wide
  mint, and the public `/share/{token}` serve path keeps its grant-is-the-
  authority bypass.
- **Forwarded-reply decode errors are generic on the wire (SEC-304,
  `437bc81`).** The serde detail is logged, not returned.
- **Blob ids are random v4 UUIDs (SEC-305, `2dfdee4`).** The id is the sole credential on
  `GET /storage/{id}` when signed URLs are off, and a UUIDv7 carries a
  predictable millisecond prefix. Existing v7 ids stay valid.
- **`rtdb backup download` writes the file owner-only (SEC-307, `06f81da`).**
  Mode 0600 on Unix instead of the umask default.
- **ts-client dev dependency `ws` 8.21.1 → 8.23.0 (SEC-306, `8e92540`)**,
  clearing
  GHSA-37g9-w4hg-h9qr (via happy-dom, dev-only).
- **`cookie` 0.18.3 and `url` 2.5.9 (`3bf06d7`).** Clears RUSTSEC-2026-0594
  (`cookie`) and RUSTSEC-2026-0592 (`url`). `cargo audit --deny warnings` and
  `make audit-deps` exit 0.
- **`serde_json` 1.0.157 (`0751687`).** Clears RUSTSEC-2026-0650 (parsing
  `Value` from untrusted input can overflow the stack with the `raw_value`
  feature active, as it is here via sqlx feature unification; the server has
  zero untrusted-JSON-into-`Value` parse sites, so the aborting path had no
  server surface) and RUSTSEC-2026-0649 (deserializing `RawValue` from a map
  skips JSON validation; not reachable — zero `RawValue` call sites).
  `make audit-deps` exits 0 across all five ecosystems.
- **All three cargo-audit vulnerability ignores cleared (SEC-001).**
  jsonwebtoken 11 → 12 moves the tree to p256 0.14 / elliptic-curve 0.14
  (crypto-bigint 0.7.11) and rsa 0.10, clearing RUSTSEC-2026-0387
  (crypto-bigint timing) and RUSTSEC-2023-0071 (rsa Marvin reachability);
  sqlx 0.9.0 → 0.9.1 lets lockfile-only libsqlite3-sys float to 0.40.0,
  clearing RUSTSEC-2026-0459 (bundled SQLite CVE). `.cargo/audit.toml` now
  ignores only the two unmaintained-informational chrono advisories
  (RUSTSEC-2026-0543/0555 — no fixed release exists), which repairs the
  weekly `deps-audit` CI job that had been red on exactly those warnings;
  `make audit-deps` is green again.
- **2026-11-04 audit hardening (SEC-002/003/004).** Every external GitHub
  Action is now SHA-pinned with a version comment in both workflows
  (`57fcc8c`); the OAuth close interstitials send a `script-src 'sha256-…'`
  CSP instead of `unsafe-inline` (`e3e2b4b`); the ParMeshV1 delivered
  `claim_id` and acked `ack_note` stamps are length-capped fail-closed at the
  policy layer with boundary tests (`43808e9`, `25c1f46`). Python runtime deps
  carry upper bounds (`03dcbfc`). `crypto-bigint 0.5.5` (RUSTSEC-2026-0387)
  remains tracked upstream — it reaches the tree via jsonwebtoken → p256 →
  elliptic-curve, which no stable release fixes yet.
- **Webhook SSRF denylist covers IPv4-mapped and IPv4-compatible IPv6
  addresses.** `is_blocked_ip` evaluated them only against the IPv6 table, so
  `[::ffff:169.254.169.254]` and friends bypassed the entire IPv4 denylist and
  reached cloud metadata or loopback services. Both forms now recurse into the
  IPv4 table, with the compat conversion running after the loopback and
  unspecified checks so `::1` and `::` stay blocked rather than mapping to
  unblocked addresses.
- **Signed storage URLs bind their transform parameters** — see **Breaking**
  above.
- **`/admin/stream` re-validates its credential.** It authenticated once at the
  handshake, leaving a revoked session able to read the op feed indefinitely.
  The existing one-second gauge tick now re-checks any revocable credential and
  closes with 4401. The static admin key is exempt: it is configuration, not
  revocable state.
- **Per-IP rate-limit keys are namespaced by route** — see **Breaking** above.
- **Caps on filter nesting (32), `in`-list length (1000), and search query text
  (4096 bytes)**, enforced at the single choke point every filter passes
  through.
- **`/auth/state` omits the session token in cookie mode**, so a completion poll
  cannot hand a bearer token to a caller that should only ever hold the cookie.
- **Expired admin sessions are denied on per-op WS authorization (SEC-201,
  `3d7a9d4`).** The WebSocket handler re-runs `authorize` on every Subscribe
  and Mutate but was accepting a session that had expired since the handshake;
  revocation now takes effect on open admin connections at the same op
  boundary as ordinary sessions.
- **The `/metrics` Prometheus text branch is admin-gated (SEC-205).** The
  export carries `rtdb_build_info` (exact build identity), so it is scoped
  like the `/admin/metrics` JSON snapshot instead of sharing `/healthz`'s
  unauthenticated posture. The SPA fallback (browser `Accept: text/html`)
  stays public. Scrapers must send the admin bearer; `deploy/README.md`'s
  Monitoring section documents the new posture.
- **Serde/serialization failures on the schema-push and admin paths no longer
  stringified into client-facing 500s (SEC-202).** `serde_json::Error`
  bodies leaked internal type/field detail in the `{code, message}` envelope;
  the affected handlers (schema push, migrate apply, admin export,
  quiesce/unquiesce join, workflow/scheduler/schedule-api status parsing)
  now log the error via `tracing::error!` server-side and return the generic
  `internal error` envelope.
- **Legacy raw-SQL `evalExpr` no longer runs as a database superuser
  (adversarial round 1 IMP-001).** `migrate/apply.rs` interpolated the root
  admin's raw `expr`/`where` into an `UPDATE` and executed it as whatever
  role `RTDB_DATABASE_URL` names — the bootstrap superuser in the shipped
  Compose. The root `admin_key` is an application credential, but raw SQL as
  that role reached past the application: `expr` is an arbitrary expression, so
  `pg_read_file` read the Postgres server's filesystem into a document and
  `lo_export` could write a file out. The SEC-107 principal gate
  (root key only) was the sole control and assumed the root key's reach
  already covered this. The legacy arm now checks, on the migration's own
  connection and before any caller SQL, that `current_user` is not a
  superuser and holds none of `pg_read_server_files`,
  `pg_write_server_files`, `pg_execute_server_program` — directly or by
  membership, since a role's privileges are inherited by its members — and
  refuses with a sanitized `400` otherwise; a dry run is refused the same
  way. The string form is restricted rather than removed because every client
  SDK ships it as public API and the wire corpus pins its shape. Verified on
  the integration-test Postgres (16.16): the superuser, a member of it, and a
  member of each predefined role are all refused; a role holding only its
  schema grants still executes the directive; and Postgres's own denials
  surface as sanitized `400`s — the file read as `SQLSTATE 42501` and the
  finding's multi-statement `where` as `SQLSTATE 42601` (was a bare `500`).

### Documentation

- **README's clone-db route row now matches the server (`77de418`,
  adversarial round 1 RT-033).** The admin table said clone-db copies the
  schema "(no data)"; `clone_db` streams the full snapshot — schema and
  every document, ids/createdAt/version preserved — into the fresh target.
  FEATURE_MATRIX and the ENH-009 plan already described the real behavior.
- **Postgres memory under database churn documented; RT-009 not reproduced
  (adversarial round 1 RT-009).** The finding reported postgres OOM-killed
  under a 1200 MiB cap, once per wire-corpus run, with memory not returned
  after database deletion. Measured with the same image and the same cap: 900
  create-db → push-schema → insert → delete-db cycles, six pooled backends,
  the container at 127 → 625 MiB, over four fifths of it page cache and
  reclaimable slab, and no OOM. Two of the suggested fixes were already in
  place — `delete-db` drops the per-database committer, subscriptions,
  schema-cache and quota entries, and the pool recycles connections on sqlx's
  defaults (30-minute lifetime, 10-minute idle). `deploy/README.md` now
  carries the measurement and a sizing rule for the part the kernel cannot
  reclaim.
- **2026-11-04 audit documentation sweep (DOC-001..011 + ARC-004).**
  kotlin-client added to every hub doc with counts recounted from the tree
  (10 packages, 6 SDKs, 7 wire implementations, 7 runners); the gate
  description matches the 14-leg `checkall`; the two broken cross-references
  are fixed; the Kotlin CHANGELOG entry landed; kotlin-client's README grew
  66→215 lines with signature-verified examples; the README Query-shape
  paragraph became a terminals table plus subsections; the Packages table has
  the `core/` row; the deploy runbook gained the measured per-database
  capacity-planning section; `version-lockstep-check.sh` covers all eight
  manifests. Two audit claims were corrected rather than obeyed: the
  "unused" `WorkflowStatus::as_wire_str` has a grep-invisible caller
  (`server/src/workflows.rs:897`), and the SEC-001 dependency path runs via
  jsonwebtoken → p256 → elliptic-curve, not rsa.
- **Prod hostname scrubbed from the livelock comments (`0c8a92e`).**

This cycle included a full documentation audit and remediation. The 2026-07-21
design spec is demoted to a historical record — `README.md`,
`FEATURE_MATRIX.md`, `docs/ARCHITECTURE.md`, and `wire-corpus/` are the current
references. `docs/ARCHITECTURE.md` gains a multi-instance coordination section,
a presence section, a semantics-corpus section, an admin-CSRF note, and write-
and forward-path sequence diagrams. The README gains a canonical
[verification gates](README.md#verification-gates) table, a
[Multi-instance](README.md#multi-instance) section, WebSocket connection-limit
documentation, corrected presence wire-frame names, and a topology and security
configuration group. Every client README now states that nothing is published to
a registry yet and shows a working repo-local install, and the
ts/rust/python/swift READMEs carry a table of contents (the go and kotlin
READMEs are short enough to have none) and an API reference section. Their
non-compiling examples were corrected against current signatures.

## [0.1.0] - 2026-08-18

First tagged release. Everything below this heading shipped under `[Unreleased]`
before the tag; the dated subsections are chronological within `0.1.0`.

### Fix: grouped aggregate 500s on NULL group keys; engines include the null group (server + ts/rust/python)

`aggregate` with `groupBy` over an optional indexed field returned `INTERNAL`
(a 500) whenever matching rows lacked the group value — the same decode bug
the distinct terminal had (`distinct-includes-null`, one card earlier):
`GROUP BY` includes the SQL NULL group, its key projects to a SQL NULL cell,
and sqlx's `serde_json::Value` decoder rejects NULL cells. The grouped
executor now decodes the key as `Option<Value>` and surfaces the null group
as `key: null`, sorted last (`ORDER BY k`'s NULLS LAST default — the key is
deliberately NOT COALESCEd: jsonb `'null'` sorts before strings, so that
would flip the order). The value cell is now COALESCEd in SQL like the scalar
branch's, so a group whose aggregate input is entirely NULL returns
`value: null` instead of a second 500 (SQL aggregates ignore NULL rows, so a
partially-present group aggregates the present values). The three in-memory
engines mirrored the bug differently — all three silently DROPPED the null
group (on a since-corrected belief that the server's typed column excluded
NULL), and the ts engine additionally fed missing agg values into its reducer
(`sum` over a group with any row missing the field returned `NaN`, and an
all-missing group returned `0`); all three now include the null group sorted
last, skip null agg values, and return `null` for an all-null group. Three
new corpus cases pin it: `aggregate-groupby-includes-null`,
`aggregate-groupby-null-agg-value`, `aggregate-groupby-partial-null-agg`
(all four runners green).

### Fix: distinct terminal 500s on NULL index values (server)

`distinct` over an optional indexed field returned `INTERNAL` (a 500)
whenever matching rows lacked the value: the terminal projects
`SELECT DISTINCT to_jsonb(col) … ORDER BY v`, `to_jsonb(NULL)` is SQL
NULL, and sqlx's `serde_json::Value` decoder rejects NULL cells. The
executor now decodes the projection as `Option<Value>` and surfaces a
missing value as JSON `null` — sorted last, because the unchanged
`ORDER BY v` already places the SQL NULL row last (Postgres ASC defaults
to NULLS LAST, jsonb-type ordering would not: probed live, jsonb `'null'`
sorts BEFORE strings, so a COALESCE-style projection would have flipped
the pinned order). This is the server half of the
`distinct-includes-null` parity gap the SEC-126 entry's engine fixes
exposed — the corpus case's `skip.server` is removed and all four runners
now execute it green.

### Error parity: engines reject kind-mismatched filter values like the server (SEC-126)

The server's filter compile path validates every value-carrying filter leaf
against the field's declared type and returns `BAD_REQUEST` on a JSON-kind
mismatch (`server/src/query/filter.rs` — `field_lhs_and_bind` routes indexed
fields through the `eq_bind_for` typed conversion and declared-but-not-indexed
ones through `validate_jsonb_comparison_value`, the guard that closed
SEC-126's fan-out-forever subscription failure). The three client in-memory
engines evaluated those filters permissively — a number on a string field
matched nothing instead of erroring — so code that passed offline tests could
fail against the real server. All three engines now mirror the server
exactly: indexed fields reuse the engine's eq-bind typing (declared string →
JSON string, number → number, int64 → decimal string, boolean → bool —
preserving the ENH-027 numeric-ordering fix), and non-indexed fields port
`validate_jsonb_comparison_value` including its asymmetry (int64 takes a JSON
number there; decimal strings are rejected). Read terminals, `search`/
`vectorSearch` filters, and the `patchByQuery`/`deleteByQuery` write paths all
validate. Two new corpus cases pin both paths
(`error-filter-kind-mismatch-indexed` / `-jsonb`), and each client gains unit
tests over both paths, `in`-combinator values, and the int64 asymmetry. While
making the new coverage green, all three engines' distinct terminals were
also fixed to include one `null` for absent optional index values (sorted
last) instead of skipping them — the gap `distinct-includes-null` exposed.

### Semantics-corpus coverage: 11 previously unpinned DSL behaviors

Card from the ENH-023 closing review. The corpus (`wire-corpus/semantics/`)
pins the behaviors it covers, but the README documented several DSL behaviors
no fixture exercised — an engine diverging on any of them stayed green. All
are data-only additions; all four runners dir-enumerate the corpus, so no
count assertion needed bumping. Newly pinned: the five txn steps
`replace`/`undelete`/`expectVersion`/`expectAbsent`/`deleteByQuery` (per-step
result shapes — only insert/patch/upsert/patchByQuery were pinned before); the
`or` combinator (every previously pinned combinator was an and/not chain); the
`take`, `first`, and `unique` terminals; `distinct` including NULL index
values; and `aggregate` returning null over an empty match set. Authoring
`distinct-includes-null` surfaced a real server bug — the distinct terminal
500s when the distinct-ed optional index field is missing on some rows
(`to_jsonb(NULL)` is SQL NULL, which sqlx cannot decode into a JSON value;
the aggregate terminal already COALESCEs around exactly this) — so the case
pins the documented semantics for the three client engines and carries a loud
`skip.server` until the one-line fix lands (filed as its own card).

### Dev-db hygiene: `dev-db-clean` autocommit + `sc_` sweep

`make dev-db-clean` rolled back wholesale with "out of shared memory" once
leaked test schemas passed ~2.2k — the script dropped every schema in one
DO-block transaction, and the catalog locks of thousands of cascading DROPs
exceed `max_locks_per_transaction`. The script now generates the DROPs and
executes them through psql `\gexec` in autocommit mode: each schema drop
commits on its own, so progress is durable and an interruption resumes where
it stopped (the script stays idempotent). Its pattern set now also covers the
semantics-corpus runner's `sc_<stem>_<12hex>` databases (schemas +
`rtdb_auth` registry rows) — the runner self-cleans through the same RAII
harness as the integration suites, but its abort-tail had leaked 12 databases
that no cleaner pattern matched. Verified live against 2,324 leaked schemas:
exit 0, zero remaining.

### Property-based parity testing + int64 filter-comparison engine fix (ENH-027)

`server/tests/proptest_parity.rs` generates schemas/documents/queries —
filter trees to depth 3 over the full DSL operator set, int64 boundary
values, optional/null/missing cells — and asserts the Postgres server and the
rust-client in-memory engine agree (ordered comparison when the query's sort
is deterministic, multiset otherwise, system fields projected per the ENH-023
normalization). 64 cases run in the default suite (~4s; `PROPTEST_CASES`
raises the count), and counterexample seeds persist under
`server/proptest-regressions/` so found divergences re-run forever. Its first
generation caught a real divergence, now fixed in **all three** client
engines: an ordering filter (`gt`/`gte`/`lt`/`lte`, and `in`) with a
decimal-string value on a declared `int64` field compared **lexicographically**
in the in-memory engines (`gt("9")` excluded a row with `15`, because
`"15" < "9"` as text) while the server binds typed bigints and compares
numerically. The engines now parse both sides exactly as i64 when the filter
value is a string and the field is a declared `int64` (mirroring the server's
`eq_bind_for(Int64)` path); the minimized case is pinned as
`wire-corpus/semantics/filter-int64-numeric-ordering.json`. CONTRIBUTING
gains the rule: every proptest-found divergence also becomes a
semantics-corpus case so all three clients inherit it.

### Generated, drift-gated CLI reference (ENH-025)

The `cli/README.md` command reference is now generated from the CLI's own
clap definitions (`cli/src/bin/gen-cli-docs.rs` renders the shared
`args::cli()` command at a pinned `term_width`), and `make cli-docs-check` —
wired into `make checkall` — fails when the committed reference no longer
matches the binary, ending the undocumented-subcommand drift class (audit
DOC-202 found 7 of 16 commands undocumented and a false `--url` default).
`make cli-docs` regenerates in place; prose outside the
`cli-reference:begin/end` markers is untouched. The shipped binary now parses
through the same shared command the generator renders.

### Subscription rerun-ratio observability (ENH-024)

The per-db subscription rows served by `GET /admin/subscriptions` and
`GET /admin/metrics` (`perDbSubs`) now also carry the skip-class total and a
`rerunRatio` (`reruns / (reruns + skips)`) computed from the per-db counters
ENH-010 already kept — making a rerun-heavy subscription mix (table-level
reruns of distinct/aggregate/search/vector subscriptions coupling write
latency to subscriber load) visible before it surprises a production
workload. The dashboard Subscriptions page renders the ratio with a warning
treatment above 0.5, and `deploy/README.md`'s "Monitoring the invalidation
fan-out" gives the instance-wide PromQL ratio, a sustained >0.5-for-15m alert
threshold, and the remediation levers (narrow the subscription, split hot
tables, quota caps). `DbSubCounters` is mirrored across the ts, rust, and
python clients.

### Security: non-zero per-IP rate-limit defaults (SEC-203)

Code defaults change from 0 (off) to: `RTDB_ADMIN_RATE_LIMIT_PER_IP_RPM`
0→10, `RTDB_ANONYMOUS_RATE_LIMIT_PER_IP_RPM` 0→10,
`RTDB_STORAGE_RATE_LIMIT_PER_IP_RPM` 0→300. Explicit `0` still disables each.
Behavior change only for bare-env deployments that set no env vars — the
shipped `docker-compose.yml` already set 10/10/600 (compose keeps its
deliberately looser 600 for gallery-heavy traffic; `.env.example` now ships
300). `RTDB_RATE_LIMIT_PER_TOKEN_RPM` / `RTDB_RATE_LIMIT_PER_DB_RPM`
deliberately stay 0: they bound authenticated traffic, where a surprise
non-zero default can break real apps — opt in per deploy.

### Security: forwarding headers gated on `RTDB_TRUSTED_PROXY` (SEC-201)

`CF-Connecting-IP` / `X-Forwarded-For` (per-IP rate-limit keys on the public
storage, admin-login, and anonymous-auth routes) and `X-Forwarded-Proto`
(cookie `Secure` attribute, HSTS) are now consulted only when the new
`RTDB_TRUSTED_PROXY` env var is `true`. Default `false`: on a directly
reachable port those headers are caller-controlled, and trusting them let an
attacker mint a fresh rate-limit bucket per request. The shipped
`docker-compose.yml` (behind the Cloudflare tunnel) sets it to `true`, so the
deployed behavior is unchanged; bare-env deployments that DO sit behind a
tunnel/proxy must set `RTDB_TRUSTED_PROXY=true` or rate limiting will key on
the proxy's address instead of the client's.

### Phrase/operator search + snippets (FM-31)

Search query text is parsed by `websearch_to_tsquery` (was `plainto_tsquery`):
quoted phrases (`"database notes"`) require adjacency, a bare `or` unions
alternatives, `-term` excludes; plain multi-term queries keep AND semantics
(pinned equivalent by tests). The query text stays `$n`-bound with the index's
regconfig, so the upgrade is injection-safe. An optional additive
`snippet: true` on the `search` terminal attaches a `_searchSnippet` string to
every hit — a `ts_headline` fragment with matched terms wrapped in
`<mark>…</mark>` and server-fixed word bounds (`MaxWords=35`, `MinWords=15`);
the client supplies only the boolean. `snippet` is tsquery-mode only:
`snippet: true` + `mode: "trgm"` is a `BAD_REQUEST` (trgm matches substrings —
there is no tsquery tree to highlight). Mirrored in all four clients
(`.search()` opts `snippet`) including the three in-memory harnesses
(adjacent-phrase contains, or-union, minus-exclusion, `<mark>` excerpt stub).
Spec: `docs/superpowers/specs/2026-08-15-phrase-search-snippets-design.md`.

### Substring/autocomplete search via pg_trgm (FM-30)

The `search` terminal accepts an optional `mode: "tsquery"|"trgm"` (omitted =
today's full-text behavior, byte-identical). `trgm` runs case-insensitive
`ILIKE '%q%'` over the search index's text fields — prefix, infix, and
autocomplete fragments that lexeme-based tsquery cannot match — ranked by
`GREATEST(similarity(field, q))` across fields (tie-break `created_at`/`id`
desc), composing with `filter` and `take`. Backed by the `pg_trgm` extension
(auto-created like pgvector) plus a GIN trigram index (`tg_<table>_<index>`)
beside each search index's tsvector GIN: `CREATE INDEX IF NOT EXISTS` on every
additive schema push, so pre-existing deployments backfill on the next push
(idempotent); destructive reconcile and migrate `dropIndex` drop both GINs.
Tradeoff: roughly double the index storage over search fields. Mirrored in all
four clients (`.search()` opts `mode`) including the three in-memory harnesses.
Spec: `docs/superpowers/specs/2026-08-15-trgm-search-design.md`.

### Anon→real account merge (FM-27)

An anonymous user who later signs in with OAuth is merged into the real
account. `GET /auth/{provider}/begin` resolves the caller's anon session
server-side (never caller-supplied) and records it on the pending login row
(`rtdb_auth.oauth_states.anon_user_id`); the callback then merges
synchronously via `merge::merge_users`, crash-safe by ordering: per-database
principal-bearing doc restamps each inside that db's committer turn
(`CommitterRequest::RunMergeUsers`, publishing through the op-feed/audit/
webhook taps with `source = "merge"`), storage blob owner swap, session
re-point (an open WS or stored SDK token promotes to the real principal on
its next op), then a guarded anon-row delete. Every step is idempotent; any
interruption is recovered by signing in again. `POST /admin/merge-users`
(typed confirm, 404 on a missing anon row) runs the merge synchronously as
the operator escape hatch; `rtdb_merge_docs_total` counts restamped docs.
Spec: `docs/superpowers/specs/2026-08-14-anon-merge-design.md`.

### Cross-replica OAuth login state (ENH-022, Stage 0 + Stage 1)

The single-use OAuth `state` token minted at `/auth/{provider}/begin` and
consumed at `/auth/callback` now lives in a `rtdb_auth.oauth_states` table
instead of an in-process `HashMap`. The lifecycle (`pending` → `claiming` →
`completed` | `failed`) is enforced by the database: `claim_pending` does a
conditional `UPDATE ... WHERE status = 'pending'` (single-use claim, replay →
400, race-safe across replicas), and `poll_login` consumes a terminal row with
`UPDATE ... WHERE consumed_at IS NULL RETURNING` so a second `/auth/state` poll
for the same token delivers nothing. This **fixes the silent 2-replica OAuth
login break** — a login begun on one replica completes on another — and closes
the `SEC-132` note that the in-memory map was pruned only opportunistically. A
gated 60 s background sweep deletes expired rows (no new ungated poller).

This is Stage 1 of ENH-022; it does not by itself make multi-instance supported.
Stage 0 documents the constraint that remains: a boot `WARN`, a "Known MVP
limitations" entry in `README.md`, and a "Topology: single instance" section in
`deploy/README.md` naming all four in-process state pieces (op-feed, presence,
rate limiting remain instance-local; the single-writer committer invariant is
untouched). Cross-instance op-feed, presence gossip, shared rate limiting, and
the writer-funnelling decision are later stages. No wire/protocol/DSL change —
no client mirror required.

### Typed backfill expression grammar — `evalExpr` closes SEC-107 (ENH-020)

The `evalExpr` migrate directive's backfill expression is now a **closed, typed
`ValueExpr` grammar** instead of raw SQL. `Field`/`Literal`/`Concat`/arithmetic/
`Coalesce`/`Lower`/`Upper`/`Trim`/`Cast`/`Now`/`Case` — every literal is bound
as a `$n` parameter, every field is schema-validated against the table's
`TableDef`, and there is no subquery, function-call-by-name, or raw-SQL node.
The SEC-107 injection concern (a newline before `FROM` and a bare `SELECT`
without `FROM` both bypassed the old denylist) cannot arise from a `ValueExpr`
payload by construction.

**Dual-accept rollout**: the legacy raw-SQL string form is still accepted for one
deprecation cycle, but gated to the root `admin_key` only. The typed path is
available to delegated dashboard admins for safe backfills. A typed `expr` mixed
with a legacy `where` (or vice versa) is rejected.

**Wire-breaking** for clients emitting the legacy string form that later want
the safe path: migrate to `ValueExpr` before the string form is removed.
`ValueExpr` is mirrored byte-identically across all four clients (ts-client
`ValueExprJson`, rust-client `ValueExpr`, python-client `ValueExpr`) with
`evalExprTyped`/`eval_expr_typed` builder ergonomics, plus wire-corpus cases.

### Streaming storage upload/download (ENH-021)

File size is now decoupled from server RAM. Uploads and downloads stream
through the server in 1 MiB chunks instead of buffering the whole blob, so
N concurrent uploads of a large file no longer cost N × filesize of resident
memory, and `RTDB_MAX_FILE_SIZE` becomes a policy limit rather than a
memory-safety limit. No wire, protocol, or route change — same `POST
/api/storage/{db}` raw-body contract; the HTTP surface is unchanged.

- **Chunked layout**: a new per-db `storage_chunks(blob_id, seq, bytes)` table
  holds new blobs at 1 MiB chunks; the existing `storage` row stays as the
  metadata record (id/sha256/size/contentType/createdAt/owner_id) with its
  inline `bytes` now nullable. Created in `create_database` and retrofitted
  idempotently by `storage::ensure_table`, so pre-ENH-021 databases upgrade
  transparently. Legacy inline blobs still serve (full and ranged) via a
  lazy `probe_layout` fallback — never eager-migrated at boot (the ARC-102
  unbounded-work anti-pattern).
- **Streaming upload**: `upload_handler` consumes `into_data_stream()`
  instead of `to_bytes`, enforcing `RTDB_MAX_FILE_SIZE` incrementally
  (aborts the moment the running total exceeds the limit, rather than after
  buffering) and the per-db storage quota mid-stream (`QUOTA_EXCEEDED`/507,
  committing nothing). Dedup (ENH-008) is preserved by writing chunks under
  a provisional id, computing the final sha256 during the stream, and on a
  content hit deleting the provisional chunks and returning the existing id.
  `owner_id` (SEC-118) stamping is unchanged.
- **Streaming download + chunk-aware Range**: serve builds an axum body from
  a stream over `storage_chunks ORDER BY seq`; a `Range` request reads only
  the covering chunk span, byte-trimming the first and last. The 206 /
  `Content-Range` / 416 semantics are unchanged. Image transforms fetch all
  chunks (the decoder needs the full bytes) and remain cache-keyed as whole
  renders.
- **Raised ceiling**: the compile-time `HARD_MAX_FILE_SIZE` clamp rose
  50 MiB → 2 GiB (now a disk/quota guard, since upload no longer buffers).
  The admin-mutable `RTDB_MAX_FILE_SIZE` default stays 50 MiB; a
  compromised admin token still cannot raise the compile-time clamp.
- **Client mirrors**: `ts-client` `upload` accepts
  `Uint8Array | Blob | ReadableStream | ArrayBuffer | string` (passes the
  body to `fetch` verbatim, no buffering); `rust-client` adds
  `upload_stream<S: TryStream>` (`reqwest::Body::wrap_stream`); `python-client`
  `upload` accepts `bytes | IO[bytes] | Iterable[bytes]` (sync) and
  additionally `AsyncIterable[bytes]` (async). All keep their existing
  buffer-accepting overloads.

### OpenTelemetry (OTLP) distributed tracing export (ENH-018)

Span-level visibility into where a request's time goes — committer queue wait,
SQL execution, subscription fan-out, per-terminal query compilation — exported
over OTLP/gRPC to a collector. Opt-in: a new `otel` cargo feature (default off)
gates the dependencies and subscriber wiring, and `RTDB_OTEL_ENABLED=false`
(the default) gates it again at runtime, so a feature-compiled binary still
makes zero OTLP network calls unless an operator opts in. Server-side only —
no wire, DSL, protocol, or client-mirror change.

- **Spans**: `committer.mutate` (carries `queue_wait_ms` — the gap between
  enqueue and dequeue, the single most useful per-request latency signal and
  the one the architecture made invisible), plus `committer.subscribe` /
  `scheduled` / `migrate` / `reaper` / `restore_schema`, `subs.fan_out`,
  `subs.rerun` (per subscription re-run), `query.execute`, and `txn.execute`.
  Child spans nest under their parent (e.g. a mutate's `txn.execute` and
  `subs.fan_out` are children of `committer.mutate`).
- **Cardinality guard**: span attributes are bounded — `db`, `table`,
  `terminal`, `steps`, `queue_wait_ms` — never doc ids, user ids, or document
  content.
- **Config**: `RTDB_OTEL_ENABLED`, `RTDB_OTEL_ENDPOINT` (default
  `http://127.0.0.1:4317`, the standard OTLP/gRPC port), `RTDB_OTEL_SERVICE_NAME`
  (default `par-rt-db`), `RTDB_OTEL_SAMPLE_RATIO` (default 0.05, clamped to
  `[0, 1]`; a malformed value fails boot via `env_parsed` rather than silently
  defaulting — ARC-118).
- **Shutdown**: the OTLP exporter flushes on SIGTERM (a docker `compose down`
  otherwise drops the last in-flight batch).
- **Version matrix**: `opentelemetry`/`opentelemetry_sdk`/`opentelemetry-otlp`
  0.31 + `tracing-opentelemetry` 0.32, pinned because that pairing breaks
  across minor versions. The 0.31 API renames `TracerProvider` →
  `SdkTracerProvider`, drops the runtime arg from `with_batch_exporter`, and
  replaces `Resource::new` with a builder.

Verified end-to-end against a local `otel/opentelemetry-collector`: a mutation
produces a trace with `committer.mutate` (`queue_wait_ms: 5` on a queued
request) and child `txn.execute` + `subs.fan_out` spans; with the default
off, zero traces are exported.

### Query introspection: explain + slow-query log (ENH-019)

Two admin endpoints that make the query layer observable without running a
query: one compiles a plan, the other replays the recent past. Both are
admin-only and server-side; the explain path returns no rows.

- **`POST /admin/db/{db}/explain`** — re-compiles a Query JSON DSL through the
  same `compile_query` the real query path uses, returning
  `{sql, params, terminal, warnings}`: the exact parameterized SQL Postgres
  would execute, bind values formatted as strings (numbers/booleans via
  `Display`), the query terminal kind (`get`/`collect`/`count`/`unique`/`first`/
  `distinct`/`aggregate`/`paginate`/`search`/`vectorSearch`/`hybridSearch`),
  and compile-time warnings (currently unindexed-filter — a filter on a field
  with no backing index, the most common cause of a slow `collect`).
- **`GET /admin/slow-queries`** — bounded in-memory ring (`VecDeque`, no
  Postgres) of queries whose wall-clock duration exceeded `RTDB_SLOW_QUERY_MS`.
  Each entry carries `startedAtMs`, `durationMs`, `db`, `table`, `terminal`,
  the exact `sql` string explain emits (so a slow row is reproducible via
  EXPLAIN), and `params` only when `RTDB_SLOW_QUERY_LOG_PARAMS=true` — the
  default `false` keeps document content out of the admin log until an
  operator opts in. The response includes `thresholdMs` (0 when logging is
  disabled) and `capacity`.
- **Config**: `RTDB_SLOW_QUERY_MS` (default 0 = disabled), `RTDB_SLOW_QUERY_CAPACITY`
  (default 200; the response never returns more than this many rows),
  `RTDB_SLOW_QUERY_LOG_PARAMS` (default false).
- **Clients**: `RtDbAdminClient.explainQuery(db, query)` /
  `getSlowQueries(opts?: { db?, limit? })` in the ts-client; dashboard Slow
  queries page wires both (the page's inline explain panel accepts a Query
  JSON DSL and renders the returned SQL, bind values, terminal, and warnings).

### Audit remediation (2026-07-25)

Comprehensive remediation of the 2026-07-25 project audit (55 findings; 46
resolved, 9 deferred/no-action per the audit's own verdicts). The full
`make checkall` gate is green. Highlights:

- **Security**: dashboard credentials (admin key + OAuth session token) moved
  into an HttpOnly `rtdb_session` cookie so no secret is ever held in JS
  (SEC-001, both phases — `Auth.token` became optional across all four clients
  so `/sync` can authenticate from the cookie); `is_admin` re-run per WS op so
  admin-role revocation takes effect on open connections (SEC-004); strict
  OAuth-callback origin validation + JS/HTML escaping (SEC-005);
  `react-router-dom` 6.30→7.18 clearing 3 CVEs (SEC-003); upload-size hard
  ceiling + over-ceiling `maxFileSize` rejected at PATCH time (SEC-008);
  unverified-email fallback dropped (SEC-006).
- **Architecture**: `SubscriptionManager` sharded per-db (ARC-001); env-
  configurable pool size (ARC-002); CI on `make checkall` (ARC-003); typed
  protocol enums across all four clients + a cross-client wire-parity corpus
  (ARC-004/008/009/QA-008); rust-client vector `Vec<f32>`→`Vec<f64>` to match
  the wire's f64 precision (ARC-008(a)); `AppState` regrouped into sub-structs
  (ARC-006); `mutation_log` expiry moved to a background task (ARC-007).
- **Quality**: `execute_query` validation cascade refactored to a dispatch
  table (QA-002); TS in-memory `get`-guard drift fixed + a cross-client
  combination matrix (QA-001); dashboard Vitest+RTL suite (QA-003).
- **Docs**: README session-expiry contradiction fixed (DOC-001); Python client
  documented (DOC-002); `CHANGELOG`/`CONTRIBUTING`/`LICENSE` added; design-spec
  statuses flipped to Implemented + `SPEC_STATUS.md` index.

See commit range `b0f7108..` on `main`. The three items previously tracked as
manual follow-ups — SEC-001 (HttpOnly cookie), SEC-008 (PATCH-side `maxFileSize`
check), and ARC-008(a) (`Vec<f32>`→`Vec<f64>`) — are now implemented (CI fix
`oven/setup-bun`→`oven-sh/setup-bun` landed too).

### Shipped 2026-07-26 → 2026-08-07

Post-audit feature work, all under `[Unreleased]` (no tagged release yet). Each
entry cross-references the FEATURE_MATRIX row that is the authoritative parity
contract.

#### Server

- **Microsoft + Apple OAuth** (FEATURE_MATRIX #14) — `auth/microsoft.rs` (Entra ID/Azure AD v2; derives endpoints from `RTDB_MICROSOFT_TENANT`) and `auth/apple.rs` (ES256 JWT `client_secret` signed per-exchange with the registered EC key, `response_mode=form_post` served by a dedicated POST `/auth/apple/callback`, identity keyed on Apple's stable `sub` via a new `apple_sub` column). Six providers now ship behind the `OAuthProvider` trait.
- **Login-CSRF defense** (SEC-012) — `rtdb-oauth-csrf` double-submit cookie (`SameSite=None;HttpOnly`) set at `GET /auth/{provider}/begin`, constant-time-verified at the callback; kill-switch `RTDB_OAUTH_LOGIN_CSRF=false`. The OAuth popup opens `noopener,noreferrer` (reverse-tabnabbing); completion is relayed by the parent polling `GET /auth/state?state=<token>` (not `window.opener.postMessage`, which `noopener` severs). The state token, not the cookie, is the poll capability — the flow works cross-origin where the `SameSite=Lax` session cookie would not be sent.
- **Schema migration** (`POST /admin/db/{db}/migrate`) — ordered `Directive` list (`renameField`/`renameTable`, `changeType` with closed cast matrix + optional `default`, `dropField`/`dropTable`/`dropIndex`, `setDefault`, scoped `evalExpr` raw-SQL doc-rewrite escape) running inside the committer's serialized `RunMigrate` arm so `fan_out` + op-feed + audit + webhook all fire. Dry-run-first. Mirrored across all four clients + the `rtdb migrate` CLI + the dashboard (preview → review → apply).
- **Schema change history** (ENH-013) — every `push-schema`/`migrate`/`restore` captures a snapshot; `GET /admin/db/{db}/schema/history[?limit=&offset=]`, `GET /admin/db/{db}/schema/history/{version}`, `POST /admin/db/{db}/schema/restore` (in-place destructive shape reconcile inside the committer, captures the outgoing shape first so the restore itself is undoable).
- **Per-row auth Model B + Model C** (FEATURE_MATRIX #20) — `collaboratorsField` (owner OR collaborator) and `authorize` (a general `FilterExpr` predicate over doc fields plus `$user`/`$email` principal markers; pre-check + auto-stamp + post-write verify on all five write paths). `ExpectVersion`/`ExpectAbsent` side-channel closed (2026-08-03): a doc the caller cannot see is indistinguishable from absent.
- **Unique + partial (`WHERE`) indexes** (FEATURE_MATRIX #22) — `unique` + `where: FilterExpr` on `IndexDef`; partial predicate compiled to literal SQL at DDL time; `unique_violation` → `CONFLICT` (HTTP 409) wire code.
- **Document TTL / auto-expiry** (FEATURE_MATRIX #23) — `ttl: { field, defaultDurationMs? }` declaration; per-db reaper task enqueues `RunReaper` every `RTDB_TTL_SWEEP_INTERVAL_SECS`, batch-deletes expired rows inside the committer's serialized turn, publishes through all four tap sites with `source = "ttl"`, `owner = None`.
- **Webhooks** (ENH-003, when `RTDB_WEBHOOKS_ENABLED=true`) — per-`DocOp` outbox row drained by a boot worker (reqwest POSTs, exponential backoff, at-least-once); admin CRUD at `/admin/db/{db}/webhooks`.
- **Audit log** (ENH-004, when `RTDB_AUDIT_LOG_ENABLED=true`) — best-effort `rtdb.audit_log` row per `DocOp` at the committer tap sites (`ts_ms, db, table, op, doc_id, principal, source`); `GET /admin/audit?db=&limit=&offset=`.
- **Scoped machine tokens** (ENH-005) — optional `expiresAt`/`readOnly`/`tables` scoping with live expiry, mirrored across ts/rust/python clients + dashboard.
- **Subscription inspector** (ENH-010) — `GET /admin/subscriptions` lists active subscriptions across all dbs with read-set class + skip/re-run counters.
- **Database clone + delete** (ENH-009) — `POST /admin/clone-db` (clones the full snapshot — schema and documents, preserving ids, `createdAt`, and `version`; storage blobs and scheduled transactions are outside the snapshot format and are not copied); `POST /admin/delete-db` (typed `{name, confirm}` guard, retires the per-db committer/scheduler/reaper tasks cleanly).
- **Search language config** (ENH-006) — `RTDB_SEARCH_LANGUAGE` boot config (Postgres `regconfig` for the generated tsvector + `plainto_tsquery`).
- **Vector distance metrics** (ENH-007) — per-vector-index `metric: cosine | l2 | ip` (cosine default); HNSW index over `vector_cosine_ops`/`vector_l2_ops`/`vector_ip_ops`, ranking distance `<=>`/`<->`/`<#>`.
- **Storage dedup** (ENH-008) — `sha256`-keyed dedup at upload; a second upload of the same bytes returns the existing id.
- **Image transforms** (ENH-014) — pure-Rust decode → resize → re-encode on both serve routes (`?w=&h=&fit=&q=&format=`); in-memory `moka` cache, bounded decode concurrency, decode-pixel cap. Passthrough is zero-overhead; transformed responses carry `Cache-Control: public, max-age=31536000, immutable`. `RTDB_IMAGE_*` knobs.
- **Realtime presence** (FEATURE_MATRIX #25, ENH-015) — transient, in-memory, connection-bound (the open `/sync` WS is the liveness signal), not committer-bound or persisted, coalesced via a process-wide flush task. Per-state TTL follow-up: `presenceState` accepts `ttlMs`; the server clears state to `null` after the TTL while the member stays. `RTDB_PRESENCE_*` knobs; `RTDB_PRESENCE_ENABLED` master switch.
- **Per-database resource quotas** (FEATURE_MATRIX #26, ENH-011) — three global caps on `HotConfig` (`maxTablesPerDb`, `maxStorageBytesPerDb`, `maxSubsPerDb`, all `0` = unlimited) enforced hard at push-schema/migrate, `handle_subscribe`, and `handle_mutate`/`handle_scheduled`/`handle_migrate`/`upload_handler`; cached live `pg_total_relation_size` measurement; **no admin bypass** (PrincipalCtx can't distinguish admin from machine token at the committer). Over-cap → `QUOTA_EXCEEDED` (HTTP 507); `rtdb_quota_rejections_total{kind}` metric. Mirrored across all four clients.
- **Backup lifecycle** — `POST /admin/backup` (manual `pg_dump`, 409 if already running), `GET /admin/backups`, `GET|DELETE /admin/backups/{name}`, `POST /admin/restore` (restores into a fresh `rtdb_restored_<stamp>` DB via `pg_restore --no-owner --no-privileges`; the live `rtdb` DB is never touched). Requires `CREATEDB` on the DB role. Mirrored in ts/rust/python admin clients + dashboard.
- **Async python client** (ENH-012) — `RtDbAsyncHttpClient` over `httpx.AsyncClient` (`pip install par-rt-db[aio]`); same method set as the sync twin.

#### Clients (cross-cutting)

- **All four clients at feature parity** (2026-07-29) — ts/rust/python + dashboard. Optimistic updates, in-memory/offline test harness, the full admin control plane (allowlist/admins/metrics/hot-config/ops-feed/tokens/schema/stats), and the wire/DSL surfaces now mirror across all four ports.

### Shipped 2026-08-08 → 2026-08-10

Continued post-audit feature work, still under `[Unreleased]` (no tagged
release). Anchored by the 2026-08-10 audit-remediation cycle and the features
that landed in the same window; entries cross-reference the FEATURE_MATRIX row
that is the authoritative parity contract.

#### Server

- **Active-session management** — `GET /admin/sessions?user=&limit=&offset=` lists live sessions; `DELETE /admin/sessions?user=` revokes every session for a user; `DELETE /admin/sessions/{token_hash}` revokes one. Revocation is live per-op: an open `/sync` connection's next Subscribe/Mutate re-runs the session check and closes on a revoked token. Mirrored across ts/rust/python clients + the `rtdb` CLI.
- **Anonymous auth** (`POST /auth/anonymous`, gated `RTDB_AUTH_ANONYMOUS_ENABLED`, default off) — mints an ephemeral `rtdb_auth.users` row (`anonymous = TRUE`, no email) plus a session, returning the session token in the body and setting the same HttpOnly cookie as OAuth. An anonymous user is a `Principal::User` with `anonymous = true`, `email = None` — `authorize` bypasses the per-db allowlist for it (its creation is its authorization), and per-row `ownerField` stamps its `user_id` so it owns its own drafts/cursors. The anon→real merge on a later OAuth sign-in shipped 2026-08-14 — see the FM-27 entry above. ts-client exposes it as `useRtDbAuth().signInAnonymous()`; machine-side clients (rust/python) are out of scope. See FEATURE_MATRIX #20.
- **By-query transaction steps** — `PatchByQuery{table, filter, patch, limit?}` and `DeleteByQuery{table, filter, limit?}` find rows matching the same `FilterExpr` `.filter()` accepts and act on them in one serialized committer turn. Row visibility matches the read path exactly (the caller's interactive filter composes with `ownerField`/`collaboratorsField`/`authorize`); each affected row records a `DocOp`/`WriteSet` entry so subscriptions, op-feed, audit, and webhooks fire per row. `MAX_BY_QUERY_ROWS = 1000` bounds rows per step; `MAX_BY_QUERY_STEPS_PER_TXN = 16` bounds by-query step count per transaction.
- **`MAX_STEPS` 256 → 1024 + per-transaction affected-row budget (SEC-104)** — the per-transaction step cap is raised to 1024 (ARC-104), and a new aggregate budget `MAX_AFFECTED_ROWS_PER_TXN = 10000` bounds a transaction's worst-case row count (per-id steps count one document each; each by-query step counts up to its `limit`). An over-budget transaction is rejected **before** the committer — an over-cap write never becomes durable. Mirrored across all four clients (wire-corpus pinned).
- **`count` aggregate** — the `aggregate` terminal now supports `sum`/`avg`/`min`/`max`/`count`. `count` counts rows and consumes no aggregate field; grouped `count` is the count-per-group the dashboards need.
- **`filter()` on `search` and `vectorSearch`** (#11, #17) — both query terminals now accept an optional full `FilterExpr` (the same predicate `.filter()` accepts — `vectorSearch` was widened from the original eq-only map over `filterFields` in commit `613c7a6`); ranked results are post-filtered server-side. The `FilterExpr` predicate itself gained `not`/`contains`/`exists` variants.
- **HTTP `Range` requests on storage** (ENH-016) — both serve routes (`GET /storage/{id}`, `GET /api/storage/{db}/{id}`) honor single-range `Range: bytes=…` requests with `206 Partial Content` + `Content-Range`/`Content-Length`/`Accept-Ranges`; out-of-bounds → `416 Range Not Satisfiable`; multipart/non-`bytes`/malformed ranges are ignored per RFC 7233. Read-path only — no committer, protocol, or WS change. Image-transform responses are whole renders and skip `Range`.
- **Signed, time-limited storage URLs** (ENH-017) — `GET /api/storage/{db}/{id}/signed-url?ttlSeconds=3600` (bearer-authorized for `{db}`) mints a URL granting read access to one blob until an absolute expiry (default 1h, max 7d): `GET /storage/{id}?exp=<unix-ms>&sig=<hex>`, verified by an HMAC key derived from `admin_key`. A request with no `exp`/`sig` still serves publicly as before; a bad signature returns 403 `FORBIDDEN`. The `{db}` is in the minting route (SEC-113 — cross-db returns 404) because raw bodies can't carry it and session principals aren't db-scoped.
- **`jsonwebtoken` 9 → 10.4.0** (CVE-2026-25537) — bumped the JWT crate and switched to the `RustCrypto` signing/verification backend (commit `dc9e958`). The 9.x line carried a critical verification vulnerability; 10.4.0 on the RustCrypto backend resolves it.

### Added

#### Server

- **Reactive live queries** over WebSocket `/sync` — push-on-change only, canonical-JSON diffing (FEATURE_MATRIX parity row 0).
- **Atomic multi-step transactions** — declarative DSL: `insert`/`patch`/`replace`/`delete`/`upsert` + `expectVersion`/`expectAbsent` preconditions; serialized through a single-writer committer per database.
- **Typed schema** — `string, number, boolean, null, id, literal, optional, union, array, object`.
- **Secondary and compound indexes** — real Postgres btree per index, `_creationTime` tiebreaker matching Convex ordering.
- **Query surface**: `get`, index-prefix `eq`, `order`, `take`, `collect`, `unique`.
- **System fields** — `_id`, `_creationTime`, and `_version` (powers client-side OCC that Convex doesn't expose).
- **HTTP one-shot** query/mutate with per-database machine tokens (`POST /api/query`, `POST /api/mutate`).
- **Multi-provider OAuth** (GitHub + Google) with cross-provider same-email linking and per-database email allowlists (FEATURE_MATRIX #14).
- **Live permission revocation** — `authorize` re-runs on every WebSocket Subscribe/Mutate; machine-token revocation, allowlist removal, session expiry, and admin-role revocation take effect on open connections (#8). Admin `is_admin` is also re-run per WS op.
- **Range queries** — `gt`/`gte`/`lt`/`lte` after the `eq` prefix (#1).
- **`first()`** terminal — sugar over `take(1)` (#2).
- **`count()`** terminal — uncapped `SELECT COUNT(*)` over the eq-prefix + range-bound WHERE clause (#3).
- **`replace`** step — full-document overwrite (#6).
- **Safe mutation retry** via opt-in idempotency keys (`idempotencyKey` on both transports); 5-minute TTL (#4).
- **Pagination** — keyset pagination via opaque base64 cursor over the full sort-column tuple; `usePaginatedQuery` hook in the TS client (#5).
- **Snapshot export/import per database** — `GET /admin/export-db`, `POST /admin/import-db` (#7).
- **Scheduled transactions** — `afterMs`/`runAt` one-shot, `cron` recurring; per-db `scheduled_txns` side table drained through the committer by a per-db scheduler; at-least-once, no-backfill cron (#9, #10).
- **Full-text search** — declared search index compiles to a generated tsvector column + GIN index; `search` query terminal ranks by `ts_rank`; bound `plainto_tsquery`, no tsquery-syntax injection (#11).
- **db-side `filter()`** expressions — `eq`/`neq`/`gt`/`gte`/`lt`/`lte`/`in` + `and`/`or` combinators compiled to SQL (#15).
- **File storage** — Postgres-native blobs (per-db `storage` table + global `storage_index`); `POST /api/storage/{db}` upload, `GET /storage/{id}` unauthenticated public serve, authed serve/metadata/delete (#16). HTTP-only, bypasses the committer.
- **Vector search** — pgvector extension; `Vector` field type, write-maintained `vector(N)` column, HNSW `vector_cosine_ops` index, `vectorSearch` terminal with optional eq-`filter` over declared `filterFields`; client-supplied embeddings, no server-side generation; live in dev and prod (`pgvector/pgvector:pg17`, vector 0.8.5 — verified 2026-07-25) (#17).
- **Per-row authorization** — opt-in `ownerField`, enforced on every read terminal, every `fan_out` (subscriber's owner captured at subscribe time), and every write (auto-stamp on insert + in-txn ownership pre-check on patch/replace/delete/upsert-update → `Forbidden`/403); immutable post-insert (#20).
- **Fine-grained subscription invalidation** — `get(id)` point reads skip re-runs when the write didn't touch their document; `count`/`collect`/`unique` on a btree index's eq-prefix (+ optional range bound) skip when every written doc is provably outside their window (`WriteSet.doc_values` carries before/after; never under-approximates — deletes always re-run); `take(N)`/`first`/`paginate` skip when every written doc is outside that window *or* ranks beyond the last result's final row (the top-N boundary, refreshed on every re-run; an unfull result is unbounded), for which `doc_values` also carries each written doc's `created_at`; `distinct`/`aggregate`/`search`/`vector`/`hybrid` stay table-level (#21). Guarded by two safety nets, since a wrong skip is otherwise silent: `cmp_binds` is structured so a new `EqBind` variant is a compile error rather than an under-approximating fallback, and `RTDB_SUBS_VERIFY_SKIP_EVERY` shadow-verifies 1 skip in every N — a divergence logs at ERROR, increments `rtdb_subs_missed_pushes_total`, and pushes the corrected result. (This entry described the verifier with a default of 0 = off when written; the shipped default was later raised to 1000, so it is on unless explicitly set to 0.) Skip/re-run effectiveness is counted per read-set class (`rtdb_subs_skips_total{class}`) on `/admin/metrics` + `/metrics`, mirrored in the ts and rust clients, and shown on the dashboard metrics page.
- **Operator dashboard backend** — admin allowlist CRUD (`/admin/admins`), per-db metadata (`/admin/dbs/{db}/{schema,stats}`), live metrics (`/admin/metrics`), realtime op feed (`/admin/ops/recent`, `WS /admin/stream`), hot-reloadable config (`GET/PATCH /admin/config`), admin document access (`POST /admin/db/{db}/query|mutate`, `RTDB_MAX_AFFECTED_DOCS` cap), and same-origin static SPA hosting gated on `RTDB_STATIC_DIR` (#18).
- **Extra validators** — `record`, `any`, `bytes`, `int64` (JSON-string of decimal digits, branded `Int64` on the TS client) (#13).
- **OAuth admin allowlist seed** — `RTDB_ADMIN_EMAILS` env seeds `rtdb_auth.admins` at boot.

#### TypeScript client (`@par-rt-db/client`, `ts-client/`)

- **No-codegen schema** — TS source of types; `Doc`/`Id` inferred from the schema.
- **Reactive WebSocket client** — auto-reconnect, re-auth, resubscribe, heartbeat, stale-callback generation guard.
- **React bindings** — `RtDbProvider`, `useQuery`, `useMutation`, `useConnectionState`, auth gates, `usePaginatedQuery`.
- **HTTP/admin clients** — one-shot query/mutate, schedule, storage, token mint/revoke, schema push, snapshot export/import.
- **In-memory test harness** — `InMemoryRtDbClient` mirroring server query/txn/subscription semantics offline.
- **Optimistic updates** — opt-in `optimisticUpdates` overlaid on each subscription's last result; server reconciles, rolls back on error (#12). Mirrored in the rust and python clients.

#### Rust client (`par-rt-db-client`, `rust-client/`)

- Wire contract, schema/mutation/query DSL, http + reactive ws + admin clients, index helpers, `mutate_with_retry`, `.filter()`/`.search()`/`.vector_search()` builders, schedule + storage surfaces.
- Opt-in live-server integration test (`tests/http_integration.rs`, `#[ignore]`, `RTDB_TEST_SERVER_URL` + `RTDB_TEST_ADMIN_KEY`).
- Optimistic updates (matches FEATURE_MATRIX #12).

#### Python client (`par-rt-db`, `python-client/`)

- Wire contract — `ServerMessage` / `ClientMessage` unions, `AuthedUser`, `Schedule*`, `FilterExpr`, `SearchQuery`/`VectorSearchQuery`, `RtDbError`/`ErrorCode`.
- Schema DSL — 15 `FieldType` variants, btree/search/vector indexes, `TableBuilder`, `ownerField`.
- Mutation DSL — `Step`/`StepResult`/`Transaction`/`Mutation` builders.
- Query DSL — `TableQuery` builders (`get`/`with_index`/`eq`/`gt`/…/`order`/`take`/`unique`/`first`/`count`/`filter`/`search`/`vector_search`/`paginate`), `Query`/`QueryResult`, `encode_cursor`/`decode_cursor`.
- Four-way wire-parity fixtures (Python ↔ server ↔ TS ↔ Rust).
- HTTP/WS/admin/storage client surfaces shipped: sync `httpx` client (`pip install par-rt-db[http]`), async twin over `httpx.AsyncClient` (`pip install par-rt-db[aio]`, ENH-012), reactive `RtDbClient` over `/sync` (`pip install par-rt-db[ws]`), admin client + storage helpers, optimistic updates, and an in-memory/offline test harness (`par_rt_db.in_memory` + `tick()`). The four clients are now at feature parity (2026-07-29).

#### Dashboard (`@par-rt-db/dashboard`, `dashboard/`)

- Operator console SPA — Vite + React 19 + TS, served same-origin at `RTDB_STATIC_DIR`.
- Three-pane "Instrument Manual" UI — admin-key + OAuth (GitHub/Google) login; databases index + per-db stats; schema spec sheet; live data browser (realtime over `/sync` for OAuth admins, ~2s polling for admin-key mode); live metrics instrument panel; op-feed page; hot-config editor; admin allowlist CRUD. Op feed + metrics stream over a single WS to `/admin/stream` (subprotocol auth).

#### Build / operations

- Root `Makefile` with `make build | fmt | fmt-check | lint | typecheck | test | checkall | dev-db-up | dev-db-down | pre-commit | pre-commit-update | deploy` spanning all six packages (server, ts-client, rust-client, python-client, dashboard, cli).
- `pre-commit` runs `gitleaks` + `detect-private-key` + format/lint checks.
- Docker deploy (`Dockerfile`, `docker-compose.yml`) — the dashboard SPA is baked into the image (`dashboard` build stage copies `dist/` to `/app/dashboard-dist`, pointed at by `RTDB_STATIC_DIR`).
- Healthz `/healthz` — `{status:"ok"|"degraded", version, git_commit, build_timestamp, started_at, uptime_seconds, postgres}`; `RTDB_BUILD_COMMIT` bake-in via build-arg for image builds without `.git`.
- Graceful shutdown on `SIGINT`/`SIGTERM` (waits for in-flight requests + open WebSockets; Docker SIGKILL is the backstop).

### Changed

- **Hot config** (`allowed_origins`, `session_ttl_days`, `max_file_size`) — runtime-mutable via `PATCH /admin/config`; persisted in `rtdb_config`, swapped live via `Arc<ArcSwap<HotConfig>>` (no restart). The CORS layer re-reads `allowed_origins` per request.
- **`GET /admin/config`** is structurally redacted — `admin_key`, OAuth secrets, and `database_url` are exposed as configured-bools only, never values.
- **C collation** — Postgres database uses deterministic C collation, eliminating collation-version warnings and making index ordering deterministic.
- **OAuth callback HTML** — strict origin validator + interpolation escaping (security hardening).
- **rust-client: `RtDbAdminClient` extracted** (ARC-121) — the admin control-plane methods (`/admin/*`) moved off `RtDbHttpClient` into a dedicated [`RtDbAdminClient`](rust-client/src/admin/mod.rs) type, mirroring `ts-client`'s and `python`'s split between data plane and control plane. **Non-breaking:** every admin method remains on `RtDbHttpClient` as a `#[deprecated(note = "use RtDbAdminClient")]` thin delegation to the new type, so existing consumers (including the `rtdb` CLI, which migrated to `RtDbAdminClient` directly) keep compiling. Migrate by calling `RtDbHttpClient::admin_client()` (shares the connection pool) and invoking the same-named method on the returned `RtDbAdminClient`.

### Security

- `SEC-001` — admin token held in JS memory instead of `localStorage` in the dashboard.
- `SEC-004` — WS `is_admin` re-runs per op, closing the admin-revocation lag on open `/sync` connections.
- `SEC-005` — OAuth callback strict origin validator + escaping (self-XSS prevention).
- Admin key compared constant-time (`subtle::ConstantTimeEq`), shared by the header path and the `rtdb-admin.<token>` subprotocol path.
- Per-row `ownerField` pre-checks run inside the serialized transaction with no TOCTOU window; machine tokens and scheduled jobs bypass per-row rules but the db-level gate still runs first.
- `GET /storage/{id}` is the single unauthenticated route — opaque uuid-v7 URLs, revoke by delete, cross-db isolated via `storage_index`.

[Unreleased]: https://github.com/paulrobello/par-rt-db/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/paulrobello/par-rt-db/compare/v1.1.4...v1.2.0
[1.1.4]: https://github.com/paulrobello/par-rt-db/compare/v1.1.3...v1.1.4
[1.1.3]: https://github.com/paulrobello/par-rt-db/compare/v1.1.2...v1.1.3
[1.1.2]: https://github.com/paulrobello/par-rt-db/compare/v1.1.1...v1.1.2
[1.1.1]: https://github.com/paulrobello/par-rt-db/compare/v1.1.0...v1.1.1
[1.1.0]: https://github.com/paulrobello/par-rt-db/compare/v1.0.5...v1.1.0
[1.0.5]: https://github.com/paulrobello/par-rt-db/compare/v1.0.4...v1.0.5
[1.0.4]: https://github.com/paulrobello/par-rt-db/compare/v1.0.3...v1.0.4
[1.0.3]: https://github.com/paulrobello/par-rt-db/compare/v1.0.2...v1.0.3
[1.0.2]: https://github.com/paulrobello/par-rt-db/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/paulrobello/par-rt-db/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/paulrobello/par-rt-db/compare/v1.0.0-rc.1...v1.0.0
[1.0.0-rc.1]: https://github.com/paulrobello/par-rt-db/compare/v0.1.0...v1.0.0-rc.1
[0.1.0]: https://github.com/paulrobello/par-rt-db/releases/tag/v0.1.0
