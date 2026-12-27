import Foundation

public struct QuiesceState: Codable, Sendable, Equatable {
    public let quiesced: Bool
    public let generation: Int64
}

// MARK: - RtDbAdminClient

/// Admin control-plane client for par-rt-db (`/admin/*`) — the Swift mirror
/// of rust-client/src/admin/mod.rs `RtDbAdminClient` (itself the mirror of
/// ts-client's). The bearer token must be the instance admin key for these
/// to authorize. Every method's route, payload, and response shape ports
/// one-to-one from the rust client; only the method names are camelCased.
///
/// An actor like `RtDbHttpClient`, but keying the whole admin plane: every
/// call sends `Authorization: Bearer <admin key>` and (ARC-013)
/// `X-Rtdb-Protocol: <WireProtocol.version>`. Construct directly with
/// `init(url:adminKey:)`; for the data plane (queries, mutations,
/// subscriptions on one database) use `RtDbHttpClient`/`RtDbClient`.
public actor RtDbAdminClient {
    /// Base URL with any trailing `/` trimmed (rust `trim_end_matches('/')`).
    /// Internal so the AdminStream.swift extension can build the WS URL.
    let baseUrl: String
    let adminKey: String
    private let session: URLSession
    /// Chunk size for the streaming export/import paths (also the bound-stream buffer).
    private static let streamChunkBytes = 64 * 1024

    // Admin op-feed stream (AdminStream.swift) injection points — internal so
    // AdminStreamTests can script transports and shrink backoff; production
    // callers use the defaults.
    var streamTransportFactoryOverride: (@Sendable (URL) -> any WebSocketTransport)?
    var streamSchedulerOverride: (any WScheduler)?
    var streamBackoffBaseMs: UInt64 = adminStreamBackoffBaseMs
    var streamBackoffMaxMs: UInt64 = adminStreamBackoffMaxMs

    /// Create a standalone admin client. `adminKey` is the instance admin
    /// key (the same value `RtDbHttpClient` would carry as its token for an
    /// admin caller).
    public init(url: String, adminKey: String, session: URLSession = .shared) {
        var base = url
        while base.hasSuffix("/") {
            base.removeLast()
        }
        baseUrl = base
        self.adminKey = adminKey
        self.session = session
    }

    // MARK: Database lifecycle

    /// `POST /admin/create-db` `{name}` → `{ok:true, creationId}`. Returns the
    /// database's creation identity; pass it to `deleteDb(_:confirm:expectedCreationId:)`
    /// for a delete-then-recreate-safe delete.
    @discardableResult
    public func createDb(_ name: String) async throws -> String {
        let response: CreateDbResponse = try await postJson(
            "create db", "/admin/create-db", CreateDbRequest(name: name)
        )
        guard response.ok else {
            throw RtDbError(code: .internal, message: "admin request returned ok=false")
        }
        return response.creationId
    }

    /// `POST /admin/delete-db` `{name, confirm}` → `{ok:true}`. The server
    /// rejects with BAD_REQUEST unless `confirm == name` exactly — the typed
    /// confirmation guard against accidental deletion. Drops the db's
    /// Postgres schema (CASCADE) and every per-db row (registry, tokens,
    /// allowlist, storage index).
    /// A non-nil `expectedCreationId` that differs from the database's current
    /// creation identity fails with CONFLICT and deletes nothing.
    public func deleteDb(
        _ name: String, confirm: String, expectedCreationId: String? = nil
    ) async throws {
        try await postForOk(
            "delete db", "/admin/delete-db",
            DeleteDbRequest(name: name, confirm: confirm, expectedCreationId: expectedCreationId)
        )
    }

    /// `GET /admin/dbs` → `{databases:[...]}`.
    public func listDbs() async throws -> [String] {
        let response: DatabasesResponse = try await getJson("list dbs", "/admin/dbs")
        return response.databases
    }

    /// `GET /admin/export-db?db=<db>` → the database's schema + every
    /// document as JSONL text (the body is text, not JSON-decoded).
    public func exportDb(_ db: String) async throws -> String {
        let (status, data) = try await execute(
            "export db", method: "GET", path: "/admin/export-db",
            query: [URLQueryItem(name: "db", value: db)]
        )
        guard (200 ..< 300).contains(status) else {
            throw RtDbError.decodeEnvelope(from: data)
                ?? RtDbError(code: .badRequest, message: "HTTP \(status)")
        }
        guard let text = String(data: data, encoding: .utf8) else {
            throw RtDbError(code: .internal, message: "invalid export body: not UTF-8")
        }
        return text
    }

    /// `POST /admin/import-db?db=<db>` with an `application/x-ndjson` body of
    /// a snapshot produced by `exportDb(_:)`.
    public func importDb(_ db: String, jsonl: String) async throws {
        try await expectOk(
            "import db", method: "POST", path: "/admin/import-db",
            body: Data(jsonl.utf8), contentType: "application/x-ndjson",
            query: [URLQueryItem(name: "db", value: db)]
        )
    }

    /// Streaming companion to `exportDb(_:)` (`GET /admin/export-db?db=<db>`):
    /// the same JSONL bytes, delivered as chunks (at most 64 KiB each) while
    /// the response is still arriving, so exporting a large database never
    /// holds the whole snapshot in memory. Non-2xx statuses throw before the
    /// stream is returned; a transport failure mid-body finishes the stream
    /// with an `RtDbError`. Cancelling the consuming task stops the download.
    public func exportDbStream(_ db: String) async throws -> AsyncThrowingStream<Data, any Error> {
        let request = try makeRequest(
            "export db", method: "GET", path: "/admin/export-db",
            query: [URLQueryItem(name: "db", value: db)]
        )
        let bytes: URLSession.AsyncBytes
        let response: URLResponse
        do {
            (bytes, response) = try await session.bytes(for: request)
        } catch {
            throw RtDbError(
                code: .internal, message: "export db request failed: \(String(describing: error))"
            )
        }
        guard let http = response as? HTTPURLResponse else {
            throw RtDbError(code: .internal, message: "export db returned a non-HTTP response")
        }
        guard (200 ..< 300).contains(http.statusCode) else {
            var body = Data()
            do {
                for try await byte in bytes {
                    body.append(byte)
                }
            } catch {}
            throw RtDbError.decodeEnvelope(from: body)
                ?? RtDbError(code: .badRequest, message: "HTTP \(http.statusCode)")
        }
        return Self.chunked(bytes)
    }

    /// Streaming companion to `importDb(_:jsonl:)`
    /// (`POST /admin/import-db?db=<db>`, `application/x-ndjson`): uploads the
    /// chunks of `body` as they are produced instead of requiring the whole
    /// snapshot as one `String`, so imports of large databases stay bounded in
    /// client memory. The chunks are concatenated verbatim, so they need not
    /// align to line boundaries. If `body` throws, the upload is aborted and
    /// that error is rethrown.
    public func importDbStream<S: AsyncSequence & Sendable>(
        _ db: String, body: S
    ) async throws where S.Element == Data {
        var request = try makeRequest(
            "import db", method: "POST", path: "/admin/import-db",
            contentType: "application/x-ndjson",
            query: [URLQueryItem(name: "db", value: db)]
        )
        var input: InputStream?
        var output: OutputStream?
        Stream.getBoundStreams(
            withBufferSize: Self.streamChunkBytes, inputStream: &input, outputStream: &output
        )
        guard let input, let output else {
            throw RtDbError(code: .internal, message: "import db could not open an upload stream")
        }
        request.httpBodyStream = input
        let session = session
        let upload = Task { () throws -> (Data, URLResponse) in
            try await session.data(for: request)
        }
        output.open()
        let writer = StreamWriter(output)
        do {
            try await Self.pump(body, into: writer)
        } catch {
            upload.cancel()
            output.close()
            _ = await upload.result
            throw error
        }
        output.close()
        let data: Data
        let response: URLResponse
        do {
            (data, response) = try await upload.value
        } catch {
            throw RtDbError(
                code: .internal, message: "import db request failed: \(String(describing: error))"
            )
        }
        try checkImportResponse(data, response)
    }

    /// `POST /admin/clone-db?from=<from>&to=<to>` → `{ok:true}`. Clones
    /// `from` (schema + documents) into a freshly created `to` in one
    /// server-side step (ENH-009). `to` must not already exist; scope matches
    /// export/import — storage blobs and scheduled transactions are not
    /// copied.
    public func cloneDb(from: String, to: String) async throws {
        try await expectOk(
            "clone db", method: "POST", path: "/admin/clone-db",
            query: [
                URLQueryItem(name: "from", value: from),
                URLQueryItem(name: "to", value: to)
            ]
        )
    }

    // MARK: Schema plane

    /// `POST /admin/push-schema` `{db, schema}` → `{ok:true}`.
    public func pushSchema(db: String, schema: SchemaDef) async throws {
        try await postForOk(
            "push schema", "/admin/push-schema", PushSchemaRequest(db: db, schema: schema)
        )
    }

    /// `POST /admin/db/{db}/schema/preview` `{schema}` → `SchemaPreviewDiff`.
    /// Pure/advisory — validates the pending schema and diffs it against the
    /// currently-applied one WITHOUT applying anything: `added` lists every
    /// new table/column/index an additive-only push would create, `rejected`
    /// lists every drop or type change the DDL layer would refuse.
    public func previewSchema(db: String, schema: SchemaDef) async throws -> SchemaPreviewDiff {
        try await postJson(
            "preview schema", "/admin/db/\(encodePath(db))/schema/preview",
            PreviewSchemaRequest(schema: schema)
        )
    }

    /// `POST /admin/db/{db}/migrate` `{directives, dryRun}` →
    /// `MigrateResult`. Apply (when `dryRun` is false) or preview (when true)
    /// a declarative schema migration. The server validates and folds the
    /// directives transactionally; on a dry run nothing is committed and the
    /// returned `schema` is the derived preview.
    public func migrateSchema(
        db: String, directives: [Directive], dryRun: Bool
    ) async throws -> MigrateResult {
        try await postJson(
            "migrate schema", "/admin/db/\(encodePath(db))/migrate",
            MigrateRequest(directives: directives, dryRun: dryRun)
        )
    }

    /// `GET /admin/dbs/{db}/schema` → the database's pushed `SchemaDef`.
    public func getSchema(_ db: String) async throws -> SchemaDef {
        try await getJson("get schema", "/admin/dbs/\(encodePath(db))/schema")
    }

    /// `GET /admin/db/{db}/schema/json-schema` → the pushed schema compiled to a
    /// JSON Schema (draft 2020-12) document, one `$defs` entry per table.
    public func getJsonSchema(_ db: String) async throws -> JSONValue {
        try await getJson("get json schema", "/admin/db/\(encodePath(db))/schema/json-schema")
    }

    /// `GET /admin/db/{db}/schema/history?limit=&offset=` → newest-first list
    /// of captured schema snapshots (summaries, no `schema` blob). `limit` /
    /// `offset` are optional paging params (server defaults: limit 100
    /// clamped to 1000, offset 0).
    public func schemaHistory(
        _ db: String, limit: Int? = nil, offset: Int? = nil
    ) async throws -> [SchemaHistorySummary] {
        var query: [URLQueryItem] = []
        if let limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        if let offset {
            query.append(URLQueryItem(name: "offset", value: String(offset)))
        }
        let response: SchemaHistoryListResponse = try await getJson(
            "schema history", "/admin/db/\(encodePath(db))/schema/history", query: query
        )
        return response.entries
    }

    /// `GET /admin/db/{db}/schema/history/{version}` → one full snapshot,
    /// including the `schema` blob. Not-found if the database or version does
    /// not exist.
    public func schemaHistoryGet(
        _ db: String, version: Int64
    ) async throws -> SchemaHistoryEntry {
        try await getJson(
            "schema history entry",
            "/admin/db/\(encodePath(db))/schema/history/\(version)"
        )
    }

    /// `POST /admin/db/{db}/schema/restore` `{version, confirm}` → restore
    /// the live schema shape to a prior captured snapshot; returns the
    /// restored version. `confirm` must equal the db name (typed guard,
    /// mirrors delete-db). The redundant `ok` flag collapses into the throw —
    /// errors surface as `RtDbError`.
    public func restoreSchema(
        _ db: String, version: Int64, confirm: String
    ) async throws -> Int64 {
        let response: RestoreSchemaResponse = try await postJson(
            "restore schema", "/admin/db/\(encodePath(db))/schema/restore",
            RestoreSchemaRequest(version: version, confirm: confirm)
        )
        return response.restoredTo
    }

    /// `GET /admin/dbs/{db}/stats` → per-table row counts, sizes, and the
    /// ENH-011 quota/usage fields.
    public func dbStats(_ db: String) async throws -> DbStats {
        try await getJson("db stats", "/admin/dbs/\(encodePath(db))/stats")
    }

    // MARK: Change feed

    /// `GET /admin/db/{db}/changes?since=&table=&limit=` → one
    /// `ChangeFeedResponse` page of the retained change feed — the admin-key
    /// variant of the data-plane `RtDbHttpClient.changes` route. Serves
    /// dashboard/CLI admin consumers: unlike the machine-token data-plane
    /// route there is no per-table allowlist filtering — the admin gate
    /// grants the whole database. Reuses the data-plane wire type; the shapes
    /// are identical.
    ///
    /// Cursor semantics mirror `changes`: `since` returns ops with `seq`
    /// strictly greater (omitted: from the oldest retained op); a page cut by `limit` or by size sets
    /// `nextSeq` to the last op's `seq`, any other to the log `head`, so resuming with
    /// `nextSeq` as the next `since` never re-reads. `table` restricts the
    /// page to one table (`nextSeq`/`head` stay global); `limit` is the page
    /// size (server default 500, clamped 1..1000). A given cursor, 0 included,
    /// that is older than retention or ahead of the log surfaces as
    /// `ErrorCode.cursorExpired` (410); an omitted one never does. An unknown
    /// database is `ErrorCode.notFound` (404). `changes` documents the resync.
    public func adminChanges(
        _ db: String, since: Int64? = nil, table: String? = nil, limit: Int? = nil
    ) async throws -> ChangeFeedResponse {
        var query: [URLQueryItem] = []
        if let since {
            query.append(URLQueryItem(name: "since", value: String(since)))
        }
        if let table {
            query.append(URLQueryItem(name: "table", value: table))
        }
        if let limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        return try await getJson(
            "admin changes", "/admin/db/\(encodePath(db))/changes", query: query
        )
    }

    // MARK: Tokens + allowlist + admins

    /// `POST /admin/mint-token` `{db, name}` → `{tokenId, token}` — a
    /// full-access mint (no expiry, read-write, all tables). For scoped
    /// capabilities pass `options`.
    public func mintToken(
        _ db: String, name: String, options: MintTokenOptions = MintTokenOptions()
    ) async throws -> MintedToken {
        try await postJson(
            "mint token", "/admin/mint-token",
            MintTokenRequest(
                db: db, name: name, expiresAt: options.expiresAt,
                readOnly: options.readOnly, tables: options.tables,
                hostCapability: options.hostCapability, schemaRead: options.schemaRead,
                owner: options.owner, insertValues: options.insertValues
            )
        )
    }

    /// `POST /admin/revoke-token` `{tokenId}` → `{ok:true}`.
    public func revokeToken(_ tokenId: String) async throws {
        try await postForOk(
            "revoke token", "/admin/revoke-token", RevokeTokenRequest(tokenId: tokenId)
        )
    }

    /// `PATCH /admin/token/{tokenId}` `{tables?, owner?, insertValues?}` → the updated
    /// token record (the same shape `listTokens` returns per token). A non-nil `tables` is
    /// an in-place full replace of the table allowlist, where an empty array is
    /// the documented no-restriction form; nil leaves it alone. At least one
    /// field must be given. `owner` is `.unchanged`, `.clear` (JSON `null`,
    /// removing the owner scope) or `.set`; setting or clearing revokes the
    /// token's subscriptions. `insertValues` takes the same three forms and
    /// replaces all insert rules. The change is live on open connections.
    public func updateToken(
        _ tokenId: String, tables: [String]? = nil, owner: FieldEdit<String> = .unchanged,
        insertValues: FieldEdit<[String: InsertRule]> = .unchanged
    ) async throws -> TokenInfo {
        try await patchJson(
            "update token", "/admin/token/\(encodePath(tokenId))",
            UpdateTokenRequest(tables: tables, owner: owner, insertValues: insertValues)
        )
    }

    /// Creates a one-time enrollment grant binding a host capability to `db`
    /// (`POST /admin/enrollment-grants`). `expiresAt` is the grant's absolute
    /// expiry (ms epoch); the optional `tokenExpiresAt` caps the minted
    /// token's lifetime. The returned `grant` is the one-time plaintext —
    /// shown once, never persisted in plaintext server-side. Only the
    /// provided keys are sent; the server denies unknown fields.
    public func createEnrollmentGrant(
        _ options: CreateEnrollmentGrantOptions
    ) async throws -> EnrollmentGrant {
        try await postJson(
            "create enrollment grant", "/admin/enrollment-grants", options
        )
    }

    /// Revokes a pending enrollment grant by id
    /// (`POST /admin/revoke-enrollment-grant` `{grantId}` → `{ok:true}`).
    public func revokeEnrollmentGrant(_ grantId: String) async throws {
        try await postForOk(
            "revoke enrollment grant", "/admin/revoke-enrollment-grant",
            RevokeEnrollmentGrantRequest(grantId: grantId)
        )
    }

    /// `POST /admin/allowlist` `{db, action:"add", email}` → `{ok:true}`.
    public func allowlistAdd(db: String, email: String) async throws {
        try await postForOk(
            "allowlist add", "/admin/allowlist",
            AllowlistWriteRequest(db: db, action: "add", email: email)
        )
    }

    /// `POST /admin/allowlist` `{db, action:"remove", email}` → `{ok:true}`.
    public func allowlistRemove(db: String, email: String) async throws {
        try await postForOk(
            "allowlist remove", "/admin/allowlist",
            AllowlistWriteRequest(db: db, action: "remove", email: email)
        )
    }

    /// `GET /admin/allowlist?db=<db>` → `{emails:[...]}`.
    public func allowlistList(db: String) async throws -> [String] {
        let response: AllowlistListResponse = try await getJson(
            "allowlist list", "/admin/allowlist",
            query: [URLQueryItem(name: "db", value: db)]
        )
        return response.emails
    }

    /// `GET /admin/admins` → `{admins:[{email, githubId?}]}`.
    public func adminsList() async throws -> [AdminMember] {
        let response: AdminsListResponse = try await getJson("admins list", "/admin/admins")
        return response.admins
    }

    /// `POST /admin/admins` `{email, githubId?}` → `{ok:true}`.
    public func adminsAdd(email: String, githubId: Int64? = nil) async throws {
        try await postForOk(
            "admins add", "/admin/admins", AdminsAddRequest(email: email, githubId: githubId)
        )
    }

    /// `DELETE /admin/admins` `{email}` → `{ok:true}`.
    public func adminsRemove(email: String) async throws {
        let response: OkResponse = try await deleteJson(
            "admins remove", "/admin/admins", AdminsRemoveRequest(email: email)
        )
        try requireOk(response)
    }

    /// `GET /admin/tokens?db=<db>` → machine tokens minted for this database.
    public func listTokens(_ db: String) async throws -> [TokenInfo] {
        let response: TokensResponse = try await getJson(
            "list tokens", "/admin/tokens", query: [URLQueryItem(name: "db", value: db)]
        )
        return response.tokens
    }

    // MARK: Metrics / config / op feed

    /// `GET /admin/metrics` → server-wide counters and gauges.
    public func metrics() async throws -> MetricsSnapshot {
        try await getJson("metrics", "/admin/metrics")
    }

    /// `GET /admin/presence` → per-replica live room inspector: one row per
    /// room (name, member count, state bytes, oldest member age). Presence
    /// is in-memory per replica; in multi-instance mode each replica reports
    /// its own rooms without coordination.
    public func presenceRooms() async throws -> PresenceRoomsResponse {
        try await getJson("presenceRooms", "/admin/presence")
    }

    /// `GET /admin/subscriptions?db=<optional>` → live subscription
    /// inspector (ENH-010): every active subscription's db/table/terminal/
    /// read-set class/principal, plus invalidation-effectiveness counters
    /// both server-wide and per-db. Pass a db to scope to one database; nil
    /// for every database on the instance.
    public func listSubscriptions(db: String? = nil) async throws -> SubscriptionsResponse {
        var query: [URLQueryItem] = []
        if let db {
            query.append(URLQueryItem(name: "db", value: db))
        }
        return try await getJson("list subscriptions", "/admin/subscriptions", query: query)
    }

    /// `GET /admin/config` → redacted running config + build identity +
    /// admins.
    public func getConfig() async throws -> ConfigResponse {
        try await getJson("get config", "/admin/config")
    }

    /// `PATCH /admin/config` with a partial hot-config body → the updated
    /// config.
    public func patchConfig(_ patch: HotConfigPatch) async throws -> ConfigResponse {
        try await patchJson("patch config", "/admin/config", patch)
    }

    /// `GET /admin/ops/recent?db=<db>&table=<t>&n=<n>` → recent document-op
    /// events from the in-memory ring, newest-first. `table` and `n` are
    /// optional.
    public func opsRecent(
        _ db: String, table: String? = nil, count: Int? = nil
    ) async throws -> [OpEvent] {
        var query = [URLQueryItem(name: "db", value: db)]
        if let table {
            query.append(URLQueryItem(name: "table", value: table))
        }
        if let count {
            query.append(URLQueryItem(name: "n", value: String(count)))
        }
        let response: OpsRecentResponse = try await getJson(
            "ops recent", "/admin/ops/recent", query: query
        )
        return response.ops
    }

    // MARK: Admin query / mutate / explain / slow queries

    /// `POST /admin/db/{db}/query` `{query, includeDeleted?}` → `{result}`.
    /// Owner-bypass: an admin reads documents across every database
    /// regardless of `ownerField`. Mirrors `RtDbHttpClient.run` but routes
    /// through the admin path with `db` in the URL (singular `db`, not the
    /// plural `dbs` of `getSchema`), so the body omits `db`. The result is
    /// decoded into `T` the same way `run(_:as:)` does — use the type that
    /// matches the query's terminal.
    ///
    /// `includeDeleted` is an internal admin-route parameter, NOT a wire
    /// `Query` field: `true` surfaces soft-deleted (FM-33 `deleted_at`) rows
    /// so an operator can see them; nil (the default) omits the key entirely
    /// so the server's live-rows-only default applies.
    public func adminQuery<T: Codable & Sendable>(
        _ db: String, _ query: Query, includeDeleted: Bool? = nil, as _: T.Type
    ) async throws -> T {
        let response: ResultResponse = try await postJson(
            "admin query", "/admin/db/\(encodePath(db))/query",
            AdminQueryRequest(query: query, includeDeleted: includeDeleted)
        )
        return try parseResult(response.result, terminal: query.readTerminal)
    }

    /// `POST /admin/db/{db}/explain` `{query}` → `{sql, params, terminal,
    /// warnings}` (ENH-019). Compiles a Query DSL body for inspection without
    /// executing it; the returned `sql` is byte-identical to what the read
    /// path would run.
    public func explainQuery(
        _ db: String, _ query: Query
    ) async throws -> ExplainResult {
        try await postJson(
            "explain query", "/admin/db/\(encodePath(db))/explain",
            ExplainQueryRequest(query: query)
        )
    }

    /// `GET /admin/slow-queries?db=<optional>&limit=<n>` → the slow-query
    /// log (ENH-019): the bounded in-memory ring newest-first, optionally
    /// filtered by database. Pass nil for both args for the unfiltered
    /// instance-wide ring.
    public func getSlowQueries(
        db: String? = nil, limit: Int? = nil
    ) async throws -> SlowQueriesResponse {
        var query: [URLQueryItem] = []
        if let db {
            query.append(URLQueryItem(name: "db", value: db))
        }
        if let limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        return try await getJson("slow queries", "/admin/slow-queries", query: query)
    }

    /// `POST /admin/db/{db}/mutate` `{txn, idempotencyKey?}` → `{results}`.
    /// Owner-bypass: an admin writes documents across every database
    /// regardless of `ownerField`. Mirrors `RtDbHttpClient.mutate` but routes
    /// through the admin path with `db` in the URL, so the body omits `db`.
    /// Returns one `StepResult` per step.
    public func adminMutate(
        _ db: String, _ txn: Transaction, idempotencyKey: String? = nil
    ) async throws -> [StepResult] {
        let response: AdminMutateResponse = try await postJson(
            "admin mutate", "/admin/db/\(encodePath(db))/mutate",
            AdminMutateRequest(txn: txn, idempotencyKey: idempotencyKey)
        )
        return response.results
    }

    // MARK: Backups

    /// `POST /admin/backup` (empty body) → 202 `{ok:true}`. Triggers one
    /// `pg_dump` immediately; the dump runs detached and the in-progress flag
    /// is observable via `listBackups()`. A second call while one is running
    /// → 409 CONFLICT. Runs outside the committer.
    public func backupNow() async throws {
        try await postForOk("backup now", "/admin/backup", EmptyRequest())
    }

    /// `GET /admin/backups` → `{running, backups:[{name, sizeBytes,
    /// createdMs}]}`. A missing backup dir returns an empty list.
    public func listBackups() async throws -> BackupsListResponse {
        try await getJson("list backups", "/admin/backups")
    }

    /// `GET /admin/backups/{name}` → the raw dump bytes
    /// (`application/octet-stream`) — NOT JSON-decoded.
    public func downloadBackup(_ name: String) async throws -> Data {
        let (status, data) = try await execute(
            "download backup", method: "GET", path: "/admin/backups/\(encodePath(name))"
        )
        guard (200 ..< 300).contains(status) else {
            throw RtDbError.decodeEnvelope(from: data)
                ?? RtDbError(code: .badRequest, message: "HTTP \(status)")
        }
        return data
    }

    /// `DELETE /admin/backups/{name}` → 204. Returns 404 if the file is
    /// already gone. The same `validate_dump_name` short-circuit as download
    /// runs server-side first.
    public func deleteBackup(_ name: String) async throws {
        let (status, data) = try await execute(
            "delete backup", method: "DELETE", path: "/admin/backups/\(encodePath(name))"
        )
        guard (200 ..< 300).contains(status) else {
            throw RtDbError.decodeEnvelope(from: data)
                ?? RtDbError(code: .badRequest, message: "HTTP \(status)")
        }
    }

    /// `POST /admin/restore` `{name, confirm}` → `{target, instructions}`.
    /// The client sends `confirm == name` (the typed confirmation guard
    /// mirrors `deleteDb`). Restores into a fresh `rtdb_restored_<stamp>` DB;
    /// the live DB is never touched.
    public func restoreBackup(_ name: String) async throws -> RestoreResult {
        try await postJson(
            "restore backup", "/admin/restore",
            RestoreBackupRequest(name: name, confirm: name)
        )
    }

    // MARK: Webhooks

    /// `GET /admin/db/{db}/webhooks` → `{webhooks:[...]}`. Returns an empty
    /// list when webhooks are disabled at boot.
    public func listWebhooks(_ db: String) async throws -> [Webhook] {
        let response: WebhooksResponse = try await getJson(
            "list webhooks", "/admin/db/\(encodePath(db))/webhooks"
        )
        return response.webhooks
    }

    /// `POST /admin/db/{db}/webhooks` `{url, table?, events?, enabled?}` →
    /// `{id}`. Only the provided option keys are sent; the server defaults
    /// `table` to all-tables, `events` to `["*"]`, and `enabled` to true when
    /// their keys are absent. Returns the new webhook's server-assigned id.
    public func createWebhook(
        _ db: String, options: CreateWebhookOptions
    ) async throws -> Int64 {
        let response: CreateWebhookResponse = try await postJson(
            "create webhook", "/admin/db/\(encodePath(db))/webhooks", options
        )
        return response.id
    }

    /// `PUT /admin/db/{db}/webhooks/{id}` `{url?, table?, events?,
    /// enabled?, rotateSecret?}` → the updated `Webhook`. Each present field
    /// overwrites the stored value; nil fields are unchanged. `table` is a
    /// tri-state on the wire: omitted leaves the filter alone, JSON null
    /// (`WebhookEditOptions.table = .clear`) clears it to all-tables,
    /// and a string sets it.
    public func editWebhook(
        _ db: String, id: Int64, options: WebhookEditOptions
    ) async throws -> Webhook {
        try await putJson(
            "edit webhook", "/admin/db/\(encodePath(db))/webhooks/\(id)", options
        )
    }

    /// `DELETE /admin/db/{db}/webhooks/{id}` → `{ok:true}`. Cascades the
    /// webhook's pending deliveries via the foreign key.
    public func deleteWebhook(_ db: String, id: Int64) async throws {
        let response: OkResponse = try await request(
            "delete webhook", method: "DELETE",
            path: "/admin/db/\(encodePath(db))/webhooks/\(id)"
        )
        try requireOk(response)
    }

    /// `GET /admin/db/{db}/webhooks/{id}/deliveries?status=&limit=&offset=`
    /// → `{deliveries:[...]}`, newest `nextAttempt` first. `options` nil for
    /// the server-default first page (limit 50, no status filter, offset 0).
    public func listDeliveries(
        _ db: String, id: Int64, options: ListDeliveriesOptions? = nil
    ) async throws -> [WebhookDelivery] {
        var query: [URLQueryItem] = []
        if let status = options?.status {
            query.append(URLQueryItem(name: "status", value: status))
        }
        if let limit = options?.limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        if let offset = options?.offset {
            query.append(URLQueryItem(name: "offset", value: String(offset)))
        }
        let response: DeliveriesResponse = try await getJson(
            "list deliveries", "/admin/db/\(encodePath(db))/webhooks/\(id)/deliveries",
            query: query
        )
        return response.deliveries
    }

    /// Re-enqueue a failed delivery. Active deliveries return CONFLICT.
    public func redeliverDelivery(
        _ db: String, id: Int64, deliveryId: Int64
    ) async throws -> WebhookDelivery {
        try await request(
            "redeliver delivery", method: "POST",
            path: "/admin/db/\(encodePath(db))/webhooks/\(id)/deliveries/\(deliveryId)/redeliver"
        )
    }

    /// Re-enqueue all failed deliveries for one webhook.
    public func redeliverFailed(_ db: String, id: Int64) async throws -> [WebhookDelivery] {
        let response: DeliveriesResponse = try await request(
            "redeliver failed deliveries", method: "POST",
            path: "/admin/db/\(encodePath(db))/webhooks/\(id)/deliveries/redeliver-failed"
        )
        return response.deliveries
    }

    // MARK: Audit

    /// `GET /admin/audit?db=&table=&op=&principal=&source=&limit=&offset=` →
    /// `{entries:[...]}`, newest `tsMs` first. `db` is always sent; every
    /// other filter is omitted from the query when nil (matches all rows).
    /// `options` nil sends just `db` (server defaults: limit 100, offset 0).
    /// When audit is disabled at boot the server short-circuits to an empty
    /// list.
    public func getAudit(
        _ db: String, options: AuditQuery? = nil
    ) async throws -> [AuditEntry] {
        var query = [URLQueryItem(name: "db", value: db)]
        if let table = options?.table {
            query.append(URLQueryItem(name: "table", value: table))
        }
        if let op = options?.op {
            query.append(URLQueryItem(name: "op", value: op))
        }
        if let principal = options?.principal {
            query.append(URLQueryItem(name: "principal", value: principal))
        }
        if let source = options?.source {
            query.append(URLQueryItem(name: "source", value: source))
        }
        if let limit = options?.limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        if let offset = options?.offset {
            query.append(URLQueryItem(name: "offset", value: String(offset)))
        }
        let response: AuditResponse = try await getJson("get audit", "/admin/audit", query: query)
        return response.entries
    }

    // MARK: Interactive sessions

    /// `GET /admin/sessions?user=&limit=` → `{sessions:[...]}`, newest-first.
    /// `options` nil lists every session server-wide (server default limit
    /// 200, clamped to 1...1000). `options.user` filters by user id or email.
    public func listSessions(
        options: SessionListOptions? = nil
    ) async throws -> [SessionInfo] {
        var query: [URLQueryItem] = []
        if let user = options?.user {
            query.append(URLQueryItem(name: "user", value: user))
        }
        if let limit = options?.limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        let response: SessionsResponse = try await getJson(
            "list sessions", "/admin/sessions", query: query
        )
        return response.sessions
    }

    /// `DELETE /admin/sessions/{tokenHash}` → `{ok:true}`. Revokes a single
    /// session by its non-reversible sha256 digest.
    public func revokeSession(_ tokenHash: String) async throws {
        try await expectOk(
            "revoke session", method: "DELETE",
            path: "/admin/sessions/\(encodePath(tokenHash))"
        )
    }

    /// `DELETE /admin/sessions?user={userId}` → `{ok, revoked}`. Revokes
    /// every session for a user; `revoked` is the count of sessions dropped.
    public func revokeUserSessions(
        userId: String
    ) async throws -> RevokeUserSessionsResponse {
        try await request(
            "revoke user sessions", method: "DELETE", path: "/admin/sessions",
            query: [URLQueryItem(name: "user", value: userId)]
        )
    }

    /// `DELETE /admin/sessions?expired=true` → `{ok, revoked}`. Revokes every
    /// EXPIRED session instance-wide (OAuth/anonymous and admin-key login rows
    /// alike); `revoked` is the count of sessions dropped.
    public func revokeExpiredSessions() async throws -> RevokeUserSessionsResponse {
        try await request(
            "revoke expired sessions", method: "DELETE", path: "/admin/sessions",
            query: [URLQueryItem(name: "expired", value: "true")]
        )
    }

    // MARK: Anon→real account merge

    /// `POST /admin/merge-users` `{anonUserId, realUserId, confirm}` →
    /// `MergeReport`. Runs the anon→real account merge synchronously (FM-27's
    /// admin escape hatch). The server's typed guard is applied for you:
    /// `confirm` is sent as `realUserId` (same pattern as `deleteDb`). A 404
    /// means the anon user row does not exist (nothing to merge).
    public func mergeUsers(
        anonUserId: String, realUserId: String
    ) async throws -> MergeReport {
        try await postJson(
            "merge users", "/admin/merge-users",
            MergeUsersRequest(
                anonUserId: anonUserId, realUserId: realUserId, confirm: realUserId
            )
        )
    }

    // MARK: Workflow runs (admin view)

    /// `GET /admin/db/{db}/workflows?status=&limit=` → `{workflows:[...]}`,
    /// newest first. `options` nil for the server-default first page (limit
    /// default 100, capped at 500, no status filter).
    public func listWorkflows(
        _ db: String, options: WorkflowListOptions? = nil
    ) async throws -> [WorkflowInfo] {
        var query: [URLQueryItem] = []
        if let status = options?.status {
            query.append(URLQueryItem(name: "status", value: status.rawValue))
        }
        if let limit = options?.limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        let response: WorkflowsListResponse = try await getJson(
            "list workflows", "/admin/db/\(encodePath(db))/workflows", query: query
        )
        return response.workflows
    }

    /// `GET /admin/db/{db}/workflows/{id}` → one full run row: the info
    /// projection plus the per-step outcome trail.
    public func getWorkflow(_ db: String, id: String) async throws -> WorkflowInfoFull {
        try await getJson(
            "get workflow", "/admin/db/\(encodePath(db))/workflows/\(encodePath(id))"
        )
    }

    /// `POST /admin/db/{db}/workflows` with the bare `WorkflowSpec` body (no
    /// wrapper) → `{id}`. Returns the new run's id.
    public func startWorkflow(_ db: String, spec: WorkflowSpec) async throws -> String {
        let response: IdResponse = try await postJson(
            "start workflow", "/admin/db/\(encodePath(db))/workflows", spec
        )
        return response.id
    }

    /// `POST /admin/db/{db}/workflows/{id}/cancel` → `{ok}`. False = an
    /// unknown or already-terminal run (a no-op, not an error).
    public func cancelWorkflow(_ db: String, id: String) async throws -> Bool {
        let response: OkResponse = try await request(
            "cancel workflow", method: "POST",
            path: "/admin/db/\(encodePath(db))/workflows/\(encodePath(id))/cancel"
        )
        return response.ok
    }

    /// `POST /admin/db/{db}/workflows/{id}/signal` `{name, payload?}` →
    /// `{ok}`. Ok only on delivery — the typed failures (unknown id, not
    /// waiting, name mismatch) surface as NOT_FOUND/CONFLICT errors.
    public func signalWorkflow(
        _ db: String, id: String, name: String, payload: JSONValue? = nil
    ) async throws -> Bool {
        let response: OkResponse = try await postJson(
            "signal workflow",
            "/admin/db/\(encodePath(db))/workflows/\(encodePath(id))/signal",
            SignalWorkflowParams(name: name, payload: payload)
        )
        return response.ok
    }

    /// `DELETE /admin/db/{db}/workflows/{id}` → `{ok}`. Hard-deletes the run
    /// row — unlike cancel, the outcome trail does not survive. False when
    /// already gone.
    public func deleteWorkflow(_ db: String, id: String) async throws -> Bool {
        let response: OkResponse = try await request(
            "delete workflow", method: "DELETE",
            path: "/admin/db/\(encodePath(db))/workflows/\(encodePath(id))"
        )
        return response.ok
    }

    // MARK: Schedules (admin view)

    /// `GET /admin/db/{db}/schedules` → `{schedules:[...]}`. Lists every
    /// pending and in-flight scheduled job for the database (the admin view
    /// spans all principals).
    public func listSchedules(_ db: String) async throws -> [ScheduleInfo] {
        let response: SchedulesListResponse = try await getJson(
            "list schedules", "/admin/db/\(encodePath(db))/schedules"
        )
        return response.schedules
    }

    /// `POST /admin/db/{db}/schedules` `{when, txn}` → `{id}`. Registers a
    /// scheduled job through the admin surface (the same enqueue the
    /// `schedule` mutation step and the WS `schedule` frame use). Returns the
    /// new job's server-assigned id.
    public func createSchedule(
        _ db: String, when: ScheduleWhen, txn: Transaction
    ) async throws -> String {
        let response: IdResponse = try await postJson(
            "create schedule", "/admin/db/\(encodePath(db))/schedules",
            CreateScheduleRequest(when: when, txn: txn)
        )
        return response.id
    }

    /// `POST /admin/db/{db}/schedules/{id}/cancel` → `{ok}`. False = an
    /// unknown or already-fired id (a no-op, not an error).
    public func cancelSchedule(_ db: String, id: String) async throws -> Bool {
        try await manageSchedule(db, id: id, op: "cancel")
    }

    /// `POST /admin/db/{db}/schedules/{id}/pause` → `{ok}`. False = an
    /// unknown or non-pausable id.
    public func pauseSchedule(_ db: String, id: String) async throws -> Bool {
        try await manageSchedule(db, id: id, op: "pause")
    }

    /// `POST /admin/db/{db}/schedules/{id}/resume` → `{ok}`. False = an
    /// unknown or non-paused id.
    public func resumeSchedule(_ db: String, id: String) async throws -> Bool {
        try await manageSchedule(db, id: id, op: "resume")
    }

    /// Shared bodyless-POST helper for the three manage ops — the server
    /// takes the id + op from the path and no body, and acks `{ok}` where
    /// false means "unknown or terminal id" (a no-op).
    private func manageSchedule(
        _ db: String, id: String, op: String
    ) async throws -> Bool {
        let response: OkResponse = try await request(
            "schedule \(op)", method: "POST",
            path: "/admin/db/\(encodePath(db))/schedules/\(encodePath(id))/\(op)"
        )
        return response.ok
    }

    // MARK: File storage (admin view)

    /// `GET /admin/db/{db}/storage` → `{files:[...]}`. Lists every blob the
    /// database owns (the admin view spans all principals).
    public func listFiles(_ db: String) async throws -> [FileMetadata] {
        let response: FilesListResponse = try await getJson(
            "list files", "/admin/db/\(encodePath(db))/storage"
        )
        return response.files
    }

    /// `POST /admin/db/{db}/storage` with the RAW bytes as the body (not
    /// JSON) → `{id}`. `contentType` sets the `Content-Type` header; when
    /// nil no header is sent and the server stores the blob untyped.
    /// Returns the new blob's server-assigned id.
    public func uploadFile(
        _ db: String, bytes: Data, contentType: String? = nil
    ) async throws -> String {
        let response: IdResponse = try await request(
            "upload file", method: "POST", path: "/admin/db/\(encodePath(db))/storage",
            body: bytes, contentType: contentType
        )
        return response.id
    }

    /// `DELETE /admin/db/{db}/storage/{id}` → `{ok:true}`. Idempotent — the
    /// server acks ok even when the blob is already gone.
    public func deleteFile(_ db: String, id: String) async throws {
        try await expectOk(
            "delete file", method: "DELETE",
            path: "/admin/db/\(encodePath(db))/storage/\(encodePath(id))"
        )
    }

    /// `GET /api/storage/{db}/{id}/signed-url` → `SignedUrl`. Mints an
    /// HMAC-signed, time-limited public serve URL; the transform params ride
    /// the mint so the server binds them into the signature (SEC-003) —
    /// appending them client-side to a signed URL fails verification.
    /// `format: .auto` is the server default and is omitted (rust/ts parity).
    public func getSignedUrl(
        _ db: String,
        _ id: String,
        width: Int? = nil,
        height: Int? = nil,
        fit: Fit? = nil,
        quality: Int? = nil,
        format: OutFormat? = nil
    ) async throws -> SignedUrl {
        var query: [URLQueryItem] = []
        if let width {
            query.append(URLQueryItem(name: "w", value: String(width)))
        }
        if let height {
            query.append(URLQueryItem(name: "h", value: String(height)))
        }
        if let fit {
            query.append(URLQueryItem(name: "fit", value: fit.rawValue))
        }
        if let quality {
            query.append(URLQueryItem(name: "q", value: String(quality)))
        }
        if let format, format != .auto {
            query.append(URLQueryItem(name: "format", value: format.rawValue))
        }
        return try await getJson(
            "signed url",
            "/api/storage/\(encodePath(db))/\(encodePath(id))/signed-url",
            query: query
        )
    }

    // MARK: Anonymous-access toggle (SEC-103)

    /// `GET /admin/db/{db}/anonymous-access` → `{enabled}` — the per-database
    /// flag only. The instance-wide `RTDB_AUTH_ANONYMOUS_ENABLED` boot gate
    /// is separate and always applies on top (both must allow for an
    /// anonymous sign-in to succeed).
    public func getAnonymousAccess(_ db: String) async throws -> Bool {
        let response: AnonymousAccessResponse = try await getJson(
            "get anonymous access", "/admin/db/\(encodePath(db))/anonymous-access"
        )
        return response.enabled
    }

    /// `PATCH /admin/db/{db}/anonymous-access` `{enabled}` → `{ok:true}`.
    /// Flips the per-database anonymous-access flag; a not-found error means
    /// the database is not registered.
    public func setAnonymousAccess(_ db: String, enabled: Bool) async throws {
        try await expectOk(
            "set anonymous access", method: "PATCH",
            path: "/admin/db/\(encodePath(db))/anonymous-access",
            body: jsonBody("set anonymous access", SetAnonymousAccessRequest(enabled: enabled)),
            contentType: "application/json"
        )
    }

    // MARK: Read-only freeze

    /// `GET /admin/db/{db}/readonly` → `{readOnly}` — whether the database is
    /// frozen read-only (client-plane writes rejected with `READ_ONLY` while
    /// frozen).
    public func getReadOnly(_ db: String) async throws -> Bool {
        let response: ReadOnlyResponse = try await getJson(
            "get read-only", "/admin/db/\(encodePath(db))/readonly"
        )
        return response.readOnly
    }

    /// `PATCH /admin/db/{db}/readonly` `{readOnly}` → `{ok:true}`. Freezes
    /// (or unfreezes) the database; a not-found error means the database is
    /// not registered.
    public func setReadOnly(_ db: String, readOnly: Bool) async throws {
        try await expectOk(
            "set read-only", method: "PATCH",
            path: "/admin/db/\(encodePath(db))/readonly",
            body: jsonBody("set read-only", SetReadOnlyRequest(readOnly: readOnly)),
            contentType: "application/json"
        )
    }

    // MARK: Quiescence fence

    /// Read the active write fence and its generation.
    public func getQuiesce(_ db: String) async throws -> QuiesceState {
        try await getJson("get quiesce", "/admin/db/\(encodePath(db))/quiesce")
    }

    /// Drain writes and return the generation required to reopen the database.
    public func quiesce(_ db: String) async throws -> QuiesceState {
        try await request("quiesce", method: "POST", path: "/admin/db/\(encodePath(db))/quiesce")
    }

    /// Reopen writes only for the specified generation.
    public func unquiesce(_ db: String, generation: Int64) async throws -> QuiesceState {
        guard generation >= 0 else {
            throw RtDbError(code: .badRequest, message: "invalid quiesce generation")
        }
        return try await request(
            "unquiesce", method: "DELETE", path: "/admin/db/\(encodePath(db))/quiesce",
            headers: ["x-rtdb-quiesce-generation": String(generation)]
        )
    }

    // MARK: Purge (insertOnly reclamation)

    /// `POST /admin/db/{db}/purge` without `confirm` — phase one of the
    /// two-phase reclamation of insertOnly rows (the sanctioned answer to "a
    /// client bug flooded an append-only table"). Counts the rows matching
    /// `filter` (the same wire shape a Query's `where` uses; nil for every
    /// row of the table) and returns a `confirmToken`; nothing is deleted.
    /// `limit` is the per-call row cap the confirm phase will apply (server
    /// default 10,000, clamped to [1, 10,000]).
    ///
    /// A `truncated: true` reply from the confirm phase means rows still
    /// match: re-preview (the token is bound to the current matching count,
    /// so a stale one refuses with 409) and confirm again until
    /// `truncated: false`. The table must be declared insertOnly — a 400
    /// (BAD_REQUEST) otherwise; a quiesced or read-only database refuses
    /// with READ_ONLY.
    @discardableResult
    public func purgePreview(
        _ db: String, table: String, filter: FilterExpr? = nil, limit: UInt32? = nil
    ) async throws -> PurgePreview {
        let response: PurgeResponse = try await postJson(
            "purge preview", "/admin/db/\(encodePath(db))/purge",
            PurgeRequest(table: table, filter: filter, limit: limit, confirm: nil)
        )
        guard let matching = response.matching, let confirmToken = response.confirmToken,
              let limit = response.limit
        else {
            throw RtDbError(code: .internal, message: "purge preview missing preview fields")
        }
        return PurgePreview(matching: matching, confirmToken: confirmToken, limit: limit)
    }

    /// `POST /admin/db/{db}/purge` with `confirm` — phase two: pass the
    /// `confirmToken` a `purgePreview` returned to delete up to `limit`
    /// rows (server default and cap 10,000). `filter`/`limit` must be the
    /// same values the preview used or the token refuses with 409
    /// (PRECONDITION_FAILED). A `truncated: true` reply means rows still
    /// match — re-preview and confirm again (see `purgePreview`).
    @discardableResult
    public func purge(
        _ db: String, table: String, filter: FilterExpr? = nil, limit: UInt32? = nil,
        confirm token: String
    ) async throws -> PurgeOutcome {
        let response: PurgeResponse = try await postJson(
            "purge", "/admin/db/\(encodePath(db))/purge",
            PurgeRequest(table: table, filter: filter, limit: limit, confirm: token)
        )
        guard let deleted = response.deleted, let truncated = response.truncated else {
            throw RtDbError(code: .internal, message: "purge confirm missing outcome fields")
        }
        return PurgeOutcome(deleted: deleted, truncated: truncated)
    }
}

// MARK: - Transport

extension RtDbAdminClient {
    /// encodeURIComponent parity (rust http.rs `encode_uri_component`) for
    /// caller-supplied path segments — the same allowed set as
    /// `RtDbHttpClient`.
    private static let pathSegmentAllowed = CharacterSet(
        charactersIn: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.!~*'()"
    )

    private func encodePath(_ segment: String) -> String {
        segment.addingPercentEncoding(withAllowedCharacters: Self.pathSegmentAllowed) ?? segment
    }

    /// POST a JSON-encoded body, decode the JSON response as `Res`.
    private func postJson<Res: Decodable>(
        _ what: String, _ path: String, _ body: some Encodable
    ) async throws -> Res {
        try await request(
            what, method: "POST", path: path, body: jsonBody(what, body),
            contentType: "application/json"
        )
    }

    /// PUT a JSON-encoded body, decode the JSON response as `Res` (the one
    /// admin method that PUTs — `editWebhook`).
    private func putJson<Res: Decodable>(
        _ what: String, _ path: String, _ body: some Encodable
    ) async throws -> Res {
        try await request(
            what, method: "PUT", path: path, body: jsonBody(what, body),
            contentType: "application/json"
        )
    }

    /// DELETE with a JSON-encoded body (the admin-plane remove calls that
    /// carry their target in the body rather than the path).
    private func deleteJson<Res: Decodable>(
        _ what: String, _ path: String, _ body: some Encodable
    ) async throws -> Res {
        try await request(
            what, method: "DELETE", path: path, body: jsonBody(what, body),
            contentType: "application/json"
        )
    }

    /// PATCH a JSON-encoded body, decode the JSON response as `Res`.
    private func patchJson<Res: Decodable>(
        _ what: String, _ path: String, _ body: some Encodable
    ) async throws -> Res {
        try await request(
            what, method: "PATCH", path: path, body: jsonBody(what, body),
            contentType: "application/json"
        )
    }

    /// GET and decode a JSON response.
    private func getJson<Res: Decodable>(
        _ what: String, _ path: String, query: [URLQueryItem] = []
    ) async throws -> Res {
        try await request(what, method: "GET", path: path, query: query)
    }

    /// JSON-encode a body; encoding failures wrap as `RtDbError(internal)`
    /// like every other client path.
    private func jsonBody(_ what: String, _ body: some Encodable) throws -> Data {
        do {
            return try JSONEncoder().encode(body)
        } catch {
            throw RtDbError(code: .internal, message: "invalid \(what) request body: \(error)")
        }
    }

    /// POST/PATCH/DELETE a JSON body and require `{ok:true}`.
    private func postForOk(
        _ what: String, _ path: String, _ body: some Encodable
    ) async throws {
        let response: OkResponse = try await postJson(what, path, body)
        try requireOk(response)
    }

    /// Issue a request with a JSON body and require `{ok:true}` — the raw
    /// (non-JSON-encodable) body variants route here too.
    private func expectOk(
        _ what: String,
        method: String,
        path: String,
        body: Data? = nil,
        contentType: String? = nil,
        query: [URLQueryItem] = []
    ) async throws {
        let response: OkResponse = try await request(
            what, method: method, path: path, body: body,
            contentType: contentType, query: query
        )
        try requireOk(response)
    }

    private func requireOk(_ response: OkResponse) throws {
        guard response.ok else {
            throw RtDbError(code: .internal, message: "admin request returned ok=false")
        }
    }

    /// Issue a request and decode the response envelope as `Res`.
    private func request<Res: Decodable>(
        _ what: String,
        method: String,
        path: String,
        body: Data? = nil,
        contentType: String? = nil,
        query: [URLQueryItem] = [],
        headers: [String: String] = [:]
    ) async throws -> Res {
        let (status, data) = try await execute(
            what, method: method, path: path, body: body,
            contentType: contentType, query: query, headers: headers
        )
        guard (200 ..< 300).contains(status) else {
            throw RtDbError.decodeEnvelope(from: data)
                ?? RtDbError(code: .badRequest, message: "HTTP \(status)")
        }
        do {
            return try JSONDecoder().decode(Res.self, from: data)
        } catch {
            throw RtDbError(code: .internal, message: "invalid response body: \(error)")
        }
    }

    private nonisolated static func chunked(_ bytes: URLSession.AsyncBytes) -> AsyncThrowingStream<Data, any Error> {
        AsyncThrowingStream { continuation in
            let pump = Task {
                var chunk = Data()
                chunk.reserveCapacity(streamChunkBytes)
                do {
                    for try await byte in bytes {
                        chunk.append(byte)
                        if chunk.count >= streamChunkBytes {
                            continuation.yield(chunk)
                            chunk = Data()
                            chunk.reserveCapacity(streamChunkBytes)
                        }
                    }
                    if !chunk.isEmpty {
                        continuation.yield(chunk)
                    }
                    continuation.finish()
                } catch is CancellationError {
                    continuation.finish()
                } catch {
                    continuation.finish(throwing: RtDbError(
                        code: .internal,
                        message: "export db stream failed: \(String(describing: error))"
                    ))
                }
            }
            continuation.onTermination = { _ in pump.cancel() }
        }
    }

    private func checkImportResponse(_ data: Data, _ response: URLResponse) throws {
        guard let http = response as? HTTPURLResponse else {
            throw RtDbError(code: .internal, message: "import db returned a non-HTTP response")
        }
        guard (200 ..< 300).contains(http.statusCode) else {
            throw RtDbError.decodeEnvelope(from: data)
                ?? RtDbError(code: .badRequest, message: "HTTP \(http.statusCode)")
        }
        let ok: OkResponse
        do {
            ok = try JSONDecoder().decode(OkResponse.self, from: data)
        } catch {
            throw RtDbError(code: .internal, message: "invalid response body: \(error)")
        }
        try requireOk(ok)
    }

    private nonisolated static func pump<S: AsyncSequence>(
        _ body: S, into writer: StreamWriter
    ) async throws where S.Element == Data {
        for try await chunk in body {
            try Task.checkCancellation()
            try await writer.write(chunk)
        }
    }

    /// Build an authenticated admin request (bearer + ARC-013 protocol header).
    private func makeRequest(
        _ what: String,
        method: String,
        path: String,
        body: Data? = nil,
        contentType: String? = nil,
        query: [URLQueryItem] = [],
        headers: [String: String] = [:]
    ) throws -> URLRequest {
        var components = URLComponents(string: baseUrl + path)
        if !query.isEmpty {
            components?.queryItems = query
        }
        guard let url = components?.url else {
            throw RtDbError(code: .internal, message: "invalid request URL for \(what)")
        }
        var request = URLRequest(url: url)
        request.httpMethod = method
        request.setValue("Bearer \(adminKey)", forHTTPHeaderField: "Authorization")
        // ARC-013: lets the server diagnose/reject a version mismatch instead
        // of a generic 400 from `deny_unknown_fields`.
        request.setValue(String(WireProtocol.version), forHTTPHeaderField: "X-Rtdb-Protocol")
        if let contentType {
            request.setValue(contentType, forHTTPHeaderField: "Content-Type")
        }
        for (name, value) in headers {
            request.setValue(value, forHTTPHeaderField: name)
        }
        request.httpBody = body
        return request
    }

    /// Issue a request; returns `(status, body)`. Transport failures wrap as
    /// `RtDbError(internal)` — raw URL errors never escape to callers.
    private func execute(
        _ what: String,
        method: String,
        path: String,
        body: Data? = nil,
        contentType: String? = nil,
        query: [URLQueryItem] = [],
        headers: [String: String] = [:]
    ) async throws -> (status: Int, data: Data) {
        let request = try makeRequest(
            what, method: method, path: path, body: body, contentType: contentType,
            query: query, headers: headers
        )
        do {
            let (data, response) = try await session.data(for: request)
            guard let http = response as? HTTPURLResponse else {
                throw RtDbError(code: .internal, message: "\(what) returned a non-HTTP response")
            }
            return (http.statusCode, data)
        } catch let error as RtDbError {
            throw error
        } catch {
            throw RtDbError(
                code: .internal, message: "\(what) request failed: \(String(describing: error))"
            )
        }
    }
}

// MARK: - Request bodies (private; nil optionals are omitted when encoded)

private struct CreateDbRequest: Encodable {
    let name: String
}

private struct CreateDbResponse: Decodable {
    let ok: Bool
    let creationId: String
}

private struct DeleteDbRequest: Encodable {
    let name: String
    let confirm: String
    let expectedCreationId: String?
}

private struct PushSchemaRequest: Encodable {
    let db: String
    let schema: SchemaDef
}

private struct PreviewSchemaRequest: Encodable {
    let schema: SchemaDef
}

private struct MintTokenRequest: Encodable {
    let db: String
    let name: String
    let expiresAt: Int64?
    let readOnly: Bool?
    let tables: [String]?
    let hostCapability: HostCapability?
    let schemaRead: Bool?
    let owner: String?
    let insertValues: [String: InsertRule]?

    enum CodingKeys: String, CodingKey {
        case db, name, expiresAt, readOnly, tables, hostCapability, schemaRead, owner
        case insertValues
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(db, forKey: .db)
        try container.encode(name, forKey: .name)
        try container.encodeIfPresent(expiresAt, forKey: .expiresAt)
        try container.encodeIfPresent(readOnly, forKey: .readOnly)
        try container.encodeIfPresent(tables, forKey: .tables)
        try container.encodeIfPresent(hostCapability, forKey: .hostCapability)
        try container.encodeIfPresent(schemaRead, forKey: .schemaRead)
        try container.encodeIfPresent(owner, forKey: .owner)
        try container.encodeIfPresent(insertValues, forKey: .insertValues)
    }
}

private struct RevokeTokenRequest: Encodable {
    let tokenId: String

    enum CodingKeys: String, CodingKey {
        case tokenId
    }
}

private struct UpdateTokenRequest: Encodable {
    let tables: [String]?
    let owner: FieldEdit<String>
    let insertValues: FieldEdit<[String: InsertRule]>

    enum CodingKeys: String, CodingKey {
        case tables, owner, insertValues
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encodeIfPresent(tables, forKey: .tables)
        try container.encode(owner, forKey: .owner)
        try container.encode(insertValues, forKey: .insertValues)
    }
}

private struct RevokeEnrollmentGrantRequest: Encodable {
    let grantId: String

    enum CodingKeys: String, CodingKey {
        case grantId
    }
}

private struct AllowlistWriteRequest: Encodable {
    let db: String
    let action: String
    let email: String
}

private struct AdminsAddRequest: Encodable {
    let email: String
    let githubId: Int64?

    enum CodingKeys: String, CodingKey {
        case email, githubId
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(email, forKey: .email)
        try container.encodeIfPresent(githubId, forKey: .githubId)
    }
}

private struct AdminsRemoveRequest: Encodable {
    let email: String
}

private struct RestoreSchemaRequest: Encodable {
    let version: Int64
    let confirm: String
}

private struct AdminQueryRequest: Encodable {
    let query: Query
    let includeDeleted: Bool?

    enum CodingKeys: String, CodingKey {
        case query, includeDeleted
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(query, forKey: .query)
        try container.encodeIfPresent(includeDeleted, forKey: .includeDeleted)
    }
}

private struct ExplainQueryRequest: Encodable {
    let query: Query
}

private struct AdminMutateRequest: Encodable {
    let txn: Transaction
    let idempotencyKey: String?

    enum CodingKeys: String, CodingKey {
        case txn, idempotencyKey
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(txn, forKey: .txn)
        try container.encodeIfPresent(idempotencyKey, forKey: .idempotencyKey)
    }
}

private struct RestoreBackupRequest: Encodable {
    let name: String
    let confirm: String
}

private struct MergeUsersRequest: Encodable {
    let anonUserId: String
    let realUserId: String
    let confirm: String

    enum CodingKeys: String, CodingKey {
        case anonUserId, realUserId, confirm
    }
}

private struct CreateScheduleRequest: Encodable {
    let when: ScheduleWhen
    let txn: Transaction

    enum CodingKeys: String, CodingKey {
        case when, txn
    }
}

private struct SetAnonymousAccessRequest: Encodable {
    let enabled: Bool
}

private struct SetReadOnlyRequest: Encodable {
    let readOnly: Bool
}

private struct PurgeRequest: Encodable {
    let table: String
    let filter: FilterExpr?
    let limit: UInt32?
    let confirm: String?

    enum CodingKeys: String, CodingKey {
        case table, filter, limit, confirm
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(table, forKey: .table)
        try container.encodeIfPresent(filter, forKey: .filter)
        try container.encodeIfPresent(limit, forKey: .limit)
        try container.encodeIfPresent(confirm, forKey: .confirm)
    }
}

/// Encodes as `{}` — `backupNow`'s empty JSON body.
private struct EmptyRequest: Encodable {}

// MARK: - Response envelopes (private)

private struct OkResponse: Decodable {
    let ok: Bool
}

private struct SignalWorkflowParams: Encodable {
    let name: String
    let payload: JSONValue?
}

private struct DatabasesResponse: Decodable {
    let databases: [String]
}

private struct AllowlistListResponse: Decodable {
    let emails: [String]
}

private struct AdminsListResponse: Decodable {
    let admins: [AdminMember]
}

private struct TokensResponse: Decodable {
    let tokens: [TokenInfo]
}

private struct SchemaHistoryListResponse: Decodable {
    let entries: [SchemaHistorySummary]
}

private struct RestoreSchemaResponse: Decodable {
    let restoredTo: Int64

    enum CodingKeys: String, CodingKey {
        case restoredTo
    }
}

private struct OpsRecentResponse: Decodable {
    let ops: [OpEvent]
}

private struct ResultResponse: Decodable {
    let result: JSONValue
}

private struct AdminMutateResponse: Decodable {
    let results: [StepResult]
}

private struct CreateWebhookResponse: Decodable {
    let id: Int64
}

private struct WebhooksResponse: Decodable {
    let webhooks: [Webhook]
}

private struct DeliveriesResponse: Decodable {
    let deliveries: [WebhookDelivery]
}

private struct AuditResponse: Decodable {
    let entries: [AuditEntry]
}

private struct SessionsResponse: Decodable {
    let sessions: [SessionInfo]
}

private struct WorkflowsListResponse: Decodable {
    let workflows: [WorkflowInfo]
}

private struct SchedulesListResponse: Decodable {
    let schedules: [ScheduleInfo]
}

private struct FilesListResponse: Decodable {
    let files: [FileMetadata]
}

private struct IdResponse: Decodable {
    let id: String
}

private struct AnonymousAccessResponse: Decodable {
    let enabled: Bool
}

private struct ReadOnlyResponse: Decodable {
    let readOnly: Bool
}

/// Phase-shaped purge reply (the server skips absent fields), decoded once
/// and projected into `PurgePreview`/`PurgeOutcome` by the phase methods.
private struct PurgeResponse: Decodable {
    let matching: Int64?
    let confirmToken: String?
    let limit: UInt32?
    let deleted: UInt64?
    let truncated: Bool?
}

/// The preview half of a two-phase `POST /admin/db/{db}/purge`: the count of
/// rows matching the purge filter, the one-shot `confirmToken` to hand back
/// to `purge`, and the per-call row cap the confirm will apply.
public struct PurgePreview: Equatable, Sendable {
    public let matching: Int64
    public let confirmToken: String
    public let limit: UInt32

    public init(matching: Int64, confirmToken: String, limit: UInt32) {
        self.matching = matching
        self.confirmToken = confirmToken
        self.limit = limit
    }
}

/// The confirm half of a two-phase `POST /admin/db/{db}/purge`: rows deleted
/// by this call, and whether rows still match (`truncated: true` — re-preview
/// and confirm again until it reports false).
public struct PurgeOutcome: Equatable, Sendable {
    public let deleted: UInt64
    public let truncated: Bool

    public init(deleted: UInt64, truncated: Bool) {
        self.deleted = deleted
        self.truncated = truncated
    }
}

/// Blocking writes into the bound stream backing a streaming upload. The
/// write parks on a private queue until URLSession drains the pipe, which is
/// the backpressure that keeps the upload's memory bounded.
private final class StreamWriter: @unchecked Sendable {
    private let output: OutputStream
    private let queue = DispatchQueue(label: "par-rt-db.admin.import-writer")

    init(_ output: OutputStream) {
        self.output = output
    }

    func write(_ data: Data) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
            queue.async {
                var offset = 0
                let total = data.count
                data.withUnsafeBytes { raw in
                    guard let base = raw.bindMemory(to: UInt8.self).baseAddress else { return }
                    while offset < total {
                        let written = self.output.write(base + offset, maxLength: total - offset)
                        if written < 0 {
                            break
                        }
                        if written == 0 {
                            // Pipe full or reader not open yet: wait for the consumer to drain.
                            if self.output.streamStatus == .error || self.output.streamStatus == .closed {
                                break
                            }
                            Thread.sleep(forTimeInterval: 0.002)
                            continue
                        }
                        offset += written
                    }
                }
                if offset < total {
                    continuation.resume(throwing: RtDbError(
                        code: .internal, message: "import db upload stream closed early"
                    ))
                } else {
                    continuation.resume()
                }
            }
        }
    }
}
