import Foundation

// MARK: - Transform option enums

/// Mirrors rust-client/src/http.rs::Fit — the image-transform `fit` mode
/// (ENH-014). Wire strings are kebab-case: `contain` (default), `cover`,
/// `scale-down`.
public enum Fit: String, Codable, Sendable {
    /// Fit entirely inside the target box, preserving aspect ratio (default).
    case contain
    /// Fill the box, cropping the overflow.
    case cover
    /// Never upscale; downscale as `contain` would.
    case scaleDown = "scale-down"
}

/// Mirrors rust-client/src/http.rs::OutFormat — the image-transform output
/// format. Wire strings are lowercase: `auto` (server default), `jpeg`, `png`.
public enum OutFormat: String, Codable, Sendable {
    /// Let the server pick (default).
    case auto
    /// JPEG output.
    case jpeg
    /// PNG output.
    case png
}

public struct ShareGrant: Codable, Sendable, Equatable {
    public let token: String
    public let url: String
    public let expiresAt: Int64
}

// MARK: - BatchQueryOutcome

/// Mirrors rust-client/src/wire.rs::BatchQueryOutcome (itself the mirror of
/// the server's http_api::BatchQueryOutcome) — camelCase, omit-when-nil.
/// `result` is the raw untagged query-result value (present when `ok`);
/// `error` is the standard `{code, message}` envelope (present when not).
public struct BatchQueryOutcome: Equatable, Codable, Sendable {
    /// Whether the query executed.
    public var ok: Bool
    /// The raw untagged query result (present when `ok`).
    public var result: JSONValue?
    /// The `{code, message}` envelope (present when not `ok`).
    public var error: RtDbError?

    public init(ok: Bool, result: JSONValue? = nil, error: RtDbError? = nil) {
        self.ok = ok
        self.result = result
        self.error = error
    }

    enum CodingKeys: String, CodingKey {
        case ok, result, error
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        ok = try container.decode(Bool.self, forKey: .ok)
        result = try container.decodeIfPresent(JSONValue.self, forKey: .result)
        error = try container.decodeIfPresent(RtDbError.self, forKey: .error)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(ok, forKey: .ok)
        try container.encodeIfPresent(result, forKey: .result)
        try container.encodeIfPresent(error, forKey: .error)
    }
}

// MARK: - BatchMutateOutcome

/// One aligned slot of a `/api/mutate-batch` response. Mirrors rust-client
/// wire::BatchMutateOutcome — camelCase, omit-when-nil. `results` carries the
/// txn's step results when `ok`; `error` the standard `{code, message}`
/// envelope otherwise (never both).
public struct BatchMutateOutcome: Equatable, Codable, Sendable {
    public var ok: Bool
    public var results: [StepResult]?
    public var error: RtDbError?

    public init(ok: Bool, results: [StepResult]? = nil, error: RtDbError? = nil) {
        self.ok = ok
        self.results = results
        self.error = error
    }

    enum CodingKeys: String, CodingKey {
        case ok, results, error
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        ok = try container.decode(Bool.self, forKey: .ok)
        results = try container.decodeIfPresent([StepResult].self, forKey: .results)
        error = try container.decodeIfPresent(RtDbError.self, forKey: .error)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(ok, forKey: .ok)
        try container.encodeIfPresent(results, forKey: .results)
        try container.encodeIfPresent(error, forKey: .error)
    }
}

// MARK: - RtDbHttpClient

/// One-shot HTTP client for one par-rt-db database: typed queries, atomic
/// transactions, scheduling/cron, durable workflows, and file storage, all
/// bearer-token authorized — the Swift mirror of rust-client/src/http.rs
/// `RtDbHttpClient`. Route/method/body shapes are ported one-to-one; for live
/// query subscriptions use the WS client.
public actor RtDbHttpClient {
    /// Base URL with any trailing `/` trimmed (rust `trim_end_matches('/')`).
    private let baseUrl: String
    private let db: String
    private let token: String
    private let session: URLSession

    public init(url: String, db: String, token: String, session: URLSession = .shared) {
        var base = url
        while base.hasSuffix("/") {
            base.removeLast()
        }
        baseUrl = base
        self.db = db
        self.token = token
        self.session = session
    }

    // MARK: Data plane

    /// Run any built query and return the raw untagged `QueryResult` payload
    /// (`POST /api/query` `{db, query}` → `{result}`).
    public func run(_ query: Query) async throws -> JSONValue {
        let response: QueryResponse = try await postJson(
            "query", "/api/query", QueryRequest(db: db, query: query)
        )
        return response.result
    }

    /// Run any built query, decoding `{result}` into `T` via `parseResult` —
    /// the terminal is derived from the query itself. Use the type that
    /// matches the terminal: `[Doc]` for array terminals, `Doc?` for
    /// get/unique/first, `Int` for count, `Paginated<Doc>` for paginate.
    public func run<T: Codable & Sendable>(_ query: Query, as _: T.Type) async throws -> T {
        let raw = try await run(query)
        return try parseResult(raw, terminal: query.readTerminal)
    }

    /// Point read: `{"table", "get": id}` → the doc, or nil when absent.
    public func get(_ table: String, _ id: String) async throws -> JSONValue? {
        let result = try await run(TableQuery(table).get(id).build())
        return result == .null ? nil : result
    }

    /// The single doc matching `value` on `index`, or nil when none matches
    /// (the indexed `eq` query with the `first` terminal — server runs
    /// `LIMIT 1`, so duplicate matches never error).
    public func findOneByIndex(
        _ table: String, _ index: String, _ value: JSONValue
    ) async throws -> JSONValue? {
        let result = try await run(
            TableQuery(table).withIndex(index).eq(value).first().build()
        )
        return result == .null ? nil : result
    }

    /// Run a batch of independent queries in one round trip
    /// (`POST /api/query-batch`). A per-query execution error becomes that
    /// slot's `{ok: false, error}` outcome and never fails the call; the
    /// returned array is length-aligned with the input order.
    public func batchQuery(_ queries: [Query]) async throws -> [BatchQueryOutcome] {
        let response: BatchResponse = try await postJson(
            "batch query", "/api/query-batch", BatchRequest(db: db, queries: queries)
        )
        return response.results
    }

    /// Run a transaction (`POST /api/mutate` `{db, txn, idempotencyKey?}`);
    /// returns one `StepResult` per step. A live
    /// `idempotencyKey` replays the cached result for an equal transaction and
    /// throws `IDEMPOTENCY_MISMATCH` for a different one.
    public func mutate(
        _ txn: Transaction, idempotencyKey: String? = nil
    ) async throws -> [StepResult] {
        let response: MutateResponse = try await postJson(
            "mutate", "/api/mutate",
            MutateRequest(db: db, txn: txn, idempotencyKey: idempotencyKey)
        )
        return response.results
    }

    /// Run independent transactions in one round trip
    /// (`POST /api/mutate-batch`). The response slots are aligned with `txns`
    /// and each may fail without rolling back the others (the batch is
    /// deliberately not atomic — an atomic multi-step write is what the txn
    /// DSL is for). `idempotencyKeys`, when given, must match `txns` in
    /// length; a non-nil key engages the server's per-entry idempotency cache.
    public func mutateBatch(
        _ txns: [Transaction], idempotencyKeys: [String?]? = nil
    ) async throws -> [BatchMutateOutcome] {
        if let keys = idempotencyKeys, keys.count != txns.count {
            throw RtDbError(
                code: .badRequest,
                message: "idempotencyKeys count must match txns count"
            )
        }
        let entries = txns.enumerated().map { offset, txn in
            BatchMutateEntry(txn: txn, idempotencyKey: idempotencyKeys?[offset])
        }
        let response: BatchMutateResponse = try await postJson(
            "batch mutate", "/api/mutate-batch", BatchMutateRequest(db: db, txns: entries)
        )
        return response.results
    }

    /// Upsert by index-field value: a one-step transaction that matches `eq`
    /// on `index` — match → patch, no match → insert — returning the doc id.
    /// More than one match rejects with PRECONDITION_FAILED (not transient,
    /// so no retry).
    public func upsertByIndex(
        _ table: String,
        index: String,
        eq: [JSONValue],
        insert: JSONValue,
        patch: JSONValue
    ) async throws -> String {
        guard let insertObject = insert.objectValue else {
            throw RtDbError(code: .badRequest, message: "upsertByIndex insert must be a JSON object")
        }
        guard let patchObject = patch.objectValue else {
            throw RtDbError(code: .badRequest, message: "upsertByIndex patch must be a JSON object")
        }
        let txn = try MutationBuilder()
            .upsert(table, index: index, eq: eq, insert: insertObject, patch: patchObject)
            .build()
        let results = try await mutate(txn)
        guard case let .upsert(id, _)? = results.last else {
            throw RtDbError(code: .internal, message: "upsert returned no result")
        }
        return id
    }

    /// Run a transaction through `retryOnPrecondition`, re-running the SAME
    /// txn when the server rejects with PRECONDITION_FAILED (useful for
    /// `expectAbsent` races; a read-modify-write needs a rebuilt txn).
    public func mutateWithRetry(_ txn: Transaction) async throws -> [StepResult] {
        try await Self.retryMutate(txn, client: self)
    }

    /// The retry closure must form in a nonisolated context — one formed
    /// inside the actor is actor-isolated and Swift 6 rejects passing it to
    /// the nonisolated `retryOnPrecondition`.
    private nonisolated static func retryMutate(
        _ txn: Transaction, client: RtDbHttpClient
    ) async throws -> [StepResult] {
        try await retryOnPrecondition { try await client.mutate(txn) }
    }

    // MARK: Scheduler

    /// Schedule `txn` to fire at `when` (`POST /api/schedule`
    /// `{db, when, txn, external?}`); returns the new schedule's id. The
    /// server validates cron expressions and resolves the due time. `external:
    /// true` marks an external-claim job: the internal scheduler never
    /// executes it — an application worker claims it via `claimSchedules` and
    /// finalizes it with the returned fencing token.
    public func schedule(
        _ txn: Transaction, when: ScheduleWhen, external: Bool? = nil
    ) async throws -> String {
        let response: IdResponse = try await postJson(
            "schedule", "/api/schedule",
            ScheduleRequest(db: db, when: when, txn: txn, external: external)
        )
        return response.id
    }

    /// Atomically claim due external jobs for an application worker
    /// (`POST /api/schedule/claim` `{db, limit?, leaseMs?}`); returns the
    /// claimed jobs, each stamped with its `leaseGeneration` fencing token.
    /// The token must be passed back to `completeSchedule`/`retrySchedule`/
    /// `failSchedule` — a stale token (a newer claim exists) is rejected with
    /// CONFLICT. `limit` defaults to 8, capped at 64; `leaseMs` defaults to
    /// 300_000, bounded to [1_000, 86_400_000].
    public func claimSchedules(
        limit: Int64? = nil, leaseMs: Int64? = nil
    ) async throws -> [ClaimedSchedule] {
        let response: ClaimSchedulesResponse = try await postJson(
            "claim schedules", "/api/schedule/claim",
            ClaimSchedulesRequest(db: db, limit: limit, leaseMs: leaseMs)
        )
        return response.jobs
    }

    /// Complete an externally claimed job (`POST /api/schedule/{id}/complete`
    /// `{db, lease}`). A one-shot is deleted (its terminal); a recurring job
    /// advances to its next due instant. A stale `lease` is CONFLICT.
    public func completeSchedule(_ id: String, lease: Int64) async throws {
        try await finalizeSchedule(id, op: "complete", lease: lease, error: nil)
    }

    /// Re-arm an externally claimed job at `now + delayMs` (default 60_000)
    /// recording `error` as `last_error` (`POST /api/schedule/{id}/retry`
    /// `{db, lease, delayMs?, error?}`). A stale `lease` is CONFLICT.
    public func retrySchedule(
        _ id: String, lease: Int64, delayMs: Int64? = nil, error: String? = nil
    ) async throws {
        try await finalizeSchedule(id, op: "retry", lease: lease, delayMs: delayMs, error: error)
    }

    /// Mark an externally claimed job terminally failed with `error`
    /// (`POST /api/schedule/{id}/fail` `{db, lease, error}`). A stale `lease`
    /// is CONFLICT.
    public func failSchedule(_ id: String, lease: Int64, error: String) async throws {
        try await finalizeSchedule(id, op: "fail", lease: lease, error: error)
    }

    /// Shared body for the three external finalize ops (`{db, lease,
    /// delayMs?, error?}`); nil optionals are omitted. A `{ok: true}` ack is
    /// the success shape on every transition.
    private func finalizeSchedule(
        _ id: String, op: String, lease: Int64, delayMs: Int64? = nil, error: String?
    ) async throws {
        let response: OkResponse = try await postJson(
            "schedule \(op)", "/api/schedule/\(encodePath(id))/\(op)",
            FinalizeScheduleRequest(db: db, lease: lease, delayMs: delayMs, error: error)
        )
        _ = response.ok
    }

    /// Cancel a scheduled job (`POST /api/schedule/{id}/cancel`).
    public func cancelSchedule(_ id: String) async throws {
        try await manageSchedule(id, op: "cancel")
    }

    /// Pause a scheduled job (`POST /api/schedule/{id}/pause`).
    public func pauseSchedule(_ id: String) async throws {
        try await manageSchedule(id, op: "pause")
    }

    /// Resume a paused scheduled job (`POST /api/schedule/{id}/resume`).
    public func resumeSchedule(_ id: String) async throws {
        try await manageSchedule(id, op: "resume")
    }

    /// Shared body for the three manage ops. A 200 `{ok: false}` (unknown or
    /// already-terminal id) is a no-op ack, not an error — this Void surface
    /// drops the flag the rust client returns.
    private func manageSchedule(_ id: String, op: String) async throws {
        let response: OkResponse = try await postJson(
            "schedule \(op)", "/api/schedule/\(encodePath(id))/\(op)", DbRequest(db: db)
        )
        _ = response.ok
    }

    /// List scheduled jobs for this database (`POST /api/schedules`).
    public func listSchedules() async throws -> [ScheduleInfo] {
        let response: SchedulesResponse = try await postJson(
            "list schedules", "/api/schedules", DbRequest(db: db)
        )
        return response.schedules
    }

    // MARK: Bulk ops

    /// Starts a background bulk delete (ARC-005): `filter` (the same DSL
    /// `FilterExpr` a deleteByQuery step takes) is frozen at submit — ids are
    /// snapshotted by a read-only serialized turn, and an over-cap match
    /// rejects `BAD_REQUEST` ("narrow the filter"). The delete then progresses
    /// chunk by chunk through the committer queue, so interactive writes
    /// interleave between chunk turns. Poll progress with `bulkStatus` using
    /// the returned `opId`.
    public func bulkDelete(table: String, filter: FilterExpr) async throws -> BulkOpAccepted {
        try await postJson(
            "bulk delete", "/api/bulk/delete",
            BulkDeleteRequest(db: db, table: table, filter: filter)
        )
    }

    /// Polls a bulk op started with `bulkDelete`
    /// (`GET /api/bulk/{id}?db=`). `error` is present ONLY when `state` is
    /// `"failed"`.
    public func bulkStatus(_ id: String) async throws -> BulkOpInfo {
        try await getJson(
            "bulk status", "/api/bulk/\(encodePath(id))",
            query: [URLQueryItem(name: "db", value: db)]
        )
    }

    // MARK: Workflows

    /// Start a durable workflow run (`POST /api/workflows` `{db, spec}`);
    /// returns the new run's id.
    public func startWorkflow(_ spec: WorkflowSpec) async throws -> String {
        let response: IdResponse = try await postJson(
            "start workflow", "/api/workflows", StartWorkflowRequest(db: db, spec: spec)
        )
        return response.id
    }

    /// Cancel a workflow run (`POST /api/workflows/{id}/cancel`). A
    /// `{cancelled: false}` body (missing/already-terminal run) is a no-op
    /// ack, not an error — this Void surface drops the flag the rust client
    /// returns.
    public func cancelWorkflow(_ id: String) async throws {
        let response: CancelledResponse = try await postJson(
            "cancel workflow", "/api/workflows/\(encodePath(id))/cancel", DbRequest(db: db)
        )
        _ = response.cancelled
    }

    /// Deliver a named signal to a waiting run (`POST /api/workflows/{id}/signal`
    /// `{db, name, payload?}`). A 200 always carries `{delivered: true}` — the
    /// typed failures (unknown id, not waiting, name mismatch) surface as
    /// NOT_FOUND/CONFLICT errors, so this Void surface drops the flag.
    public func signalWorkflow(_ id: String, name: String, payload: JSONValue? = nil) async throws {
        let response: SignalWorkflowResponse = try await postJson(
            "signal workflow", "/api/workflows/\(encodePath(id))/signal",
            SignalWorkflowRequest(db: db, name: name, payload: payload)
        )
        _ = response.delivered
    }

    /// List this database's workflow runs, newest first
    /// (`POST /api/workflows/list`).
    public func listWorkflows() async throws -> [WorkflowInfo] {
        let response: WorkflowsResponse = try await postJson(
            "list workflows", "/api/workflows/list", DbRequest(db: db)
        )
        return response.workflows
    }

    // MARK: Change feed

    /// Read a page of the durable change feed
    /// (`GET /api/db/{db}/changes?since=N&table=T&limit=L`, machine token
    /// only). `since` returns ops with `seq > since`, oldest first; `table`
    /// filters to one table (the cursor stays global); `limit` is the page
    /// size (server default 500, clamped to 1000). Advance with
    /// `since = response.nextSeq` while `nextSeq < head`.
    ///
    /// Omitting `since` starts at the oldest retained op and never expires. A
    /// given cursor, 0 included, that predates retention or is ahead of the log
    /// throws `CURSOR_EXPIRED` (410). To resync: call with no `since` and keep
    /// its `head` and `logId`, re-read the mirrored data with queries, then
    /// resume from `since: head`. Taking `head` first means a write made during
    /// the snapshot is replayed, not lost.
    public func changes(
        since: Int64? = nil, table: String? = nil, limit: Int? = nil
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
        return try await getJson("changes", "/api/db/\(db)/changes", query: query)
    }

    // MARK: Auth + schema facade

    /// Validate the bearer (session) token via `GET /auth/me`; machine tokens
    /// get 401.
    public func authMe() async throws -> AuthedUser {
        let response: MeResponse = try await getJson("auth_me", "/auth/me")
        return response.user
    }

    /// Validate an arbitrary session/machine token via `GET /auth/validate`,
    /// returning the authed user. Unlike `authMe` (which validates this
    /// client's own bearer), this takes the token to validate as an argument
    /// and accepts both token kinds — for a trusted backend validating a
    /// player's credential. An invalid/expired token surfaces as the standard
    /// `RtDbError` auth envelope.
    public func authValidate(_ token: String) async throws -> AuthedUser {
        let response: MeResponse = try await getJson(
            "auth_validate", "/auth/validate", overrideAuth: token
        )
        return response.user
    }

    /// Redeems a one-time enrollment grant for a machine token
    /// (`POST /auth/enroll` `{grant}` → `{tokenId, token, db, capability}`).
    /// Public and unauthenticated: the request carries no Authorization
    /// header — the grant string itself is the credential. The server accepts
    /// ONLY `{grant}` (deny_unknown_fields), rejecting any attempt to
    /// override the db or capability the grant fixes. An invalid, expired,
    /// revoked, or already-used grant surfaces as the standard `RtDbError`
    /// UNAUTHORIZED envelope. The returned `db`/`capability` are the ones the
    /// grant fixed — pass them to a fresh `RtDbHttpClient` for the data
    /// plane.
    public func enroll(_ grant: String) async throws -> EnrollResult {
        let data: Data
        do {
            data = try JSONEncoder().encode(EnrollRequest(grant: grant))
        } catch {
            throw RtDbError(code: .internal, message: "invalid enroll request body: \(error)")
        }
        let (status, body) = try await execute(
            "enroll", method: "POST", path: "/auth/enroll", body: data,
            contentType: "application/json", authenticated: false
        )
        return try decode(status, body, as: EnrollResult.self)
    }

    /// Push a schema to this client's database (`POST /admin/push-schema`
    /// `{db, schema}` → `{ok: true}`) — the admin route with the same token.
    public func pushSchema(_ schema: SchemaDef) async throws {
        let response: OkResponse = try await postJson(
            "push schema", "/admin/push-schema", PushSchemaRequest(db: db, schema: schema)
        )
        guard response.ok else {
            throw RtDbError(code: .internal, message: "admin request returned ok=false")
        }
    }

    /// Read the pushed schema using this client's machine credential.
    public func fetchSchema() async throws -> SchemaDef {
        try await getJson("fetch schema", "/api/db/\(encodePath(db))/schema")
    }

    /// Issue a time-limited grant for one document and optional blob.
    public func mintShareGrant(
        table: String, id: String, blobId: String? = nil, ttlSeconds: Int64? = nil
    ) async throws -> ShareGrant {
        try await postJson(
            "mint share grant", "/api/db/\(encodePath(db))/share-grants",
            MintShareGrantRequest(table: table, id: id, blobId: blobId, ttlSeconds: ttlSeconds)
        )
    }

    /// Revoke a grant in this client's configured database.
    public func revokeShareGrant(_ token: String) async throws {
        let segment = try shareSegment(token)
        let response: OkResponse = try await request(
            "revoke share grant", method: "DELETE",
            path: "/api/db/\(encodePath(db))/share-grants/\(segment)"
        )
        guard response.ok else {
            throw RtDbError(code: .internal, message: "revoke share grant returned ok=false")
        }
    }

    /// Read the granted document without sending this client's credential.
    public func readShare(_ token: String) async throws -> JSONValue {
        try await publicShare(token, suffix: "")
    }

    /// Sign the blob bound to a grant without authentication.
    public func getShareSignedUrl(_ token: String, ttlSeconds: Int64? = nil) async throws -> SignedUrl {
        var suffix = "/signed-url"
        if let ttlSeconds { suffix += "?ttlSeconds=\(ttlSeconds)" }
        return try await publicShare(token, suffix: suffix)
    }

    /// Validate a pending schema and diff it against the applied one WITHOUT
    /// applying (`POST /admin/db/{db}/schema/preview` `{schema}`); returns the
    /// raw `{added, rejected}` diff object. Pure/advisory — `pushSchema`
    /// remains the authoritative gate.
    public func previewSchema(_ schema: SchemaDef) async throws -> JSONValue {
        try await postJson(
            "preview schema", "/admin/db/\(db)/schema/preview",
            PreviewSchemaRequest(schema: schema)
        )
    }

    // MARK: Storage

    /// Upload raw bytes (`POST /api/storage/{db}`, body is the bytes,
    /// `contentType` sets Content-Type and the stored type); returns the
    /// server-assigned file id.
    public func upload(_ data: Data, contentType: String) async throws -> String {
        let response: UploadResponse = try await request(
            "upload", method: "POST", path: "/api/storage/\(db)",
            body: data, contentType: contentType
        )
        return response.id
    }

    /// Delete the file `id` (`DELETE /api/storage/{db}/{id}`) — also revokes
    /// its public serve URL. Idempotent: deleting an unknown id still returns
    /// `{ok: true}`.
    public func deleteFile(_ id: String) async throws {
        let response: OkResponse = try await request(
            "delete file", method: "DELETE", path: "/api/storage/\(db)/\(encodePath(id))"
        )
        guard response.ok else {
            throw RtDbError(code: .internal, message: "delete file returned ok=false")
        }
    }

    /// List the database's stored files (`GET /api/storage/{db}`) — newest
    /// first. `limit` (1...1000, server default and ceiling 1000) and `offset`
    /// (>= 0, default 0) page the listing; the server rejects invalid values.
    public func listFiles(limit: Int? = nil, offset: Int? = nil) async throws -> [FileMetadata] {
        var query: [URLQueryItem] = []
        if let limit {
            query.append(URLQueryItem(name: "limit", value: String(limit)))
        }
        if let offset {
            query.append(URLQueryItem(name: "offset", value: String(offset)))
        }
        let response: FilesResponse = try await getJson(
            "list files", "/api/storage/\(db)", query: query
        )
        return response.files
    }

    /// Stored metadata for `id` (`GET /api/storage/{db}/{id}/metadata`);
    /// returns the raw `{id, sha256, size, contentType?, creationTime}` object.
    public func getFileMetadata(_ id: String) async throws -> JSONValue {
        try await getJson(
            "file metadata", "/api/storage/\(db)/\(encodePath(id))/metadata"
        )
    }

    /// Mint an HMAC-signed, time-limited public URL
    /// (`GET /api/storage/{db}/{id}/signed-url?ttlSeconds=N`); returns the URL
    /// — the body's `expiresAt` (epoch ms) is dropped by this String surface.
    public func getSignedUrl(_ id: String, ttlSeconds: Int) async throws -> String {
        let response: SignedUrlResponse = try await getJson(
            "signed url", "/api/storage/\(db)/\(encodePath(id))/signed-url",
            query: [URLQueryItem(name: "ttlSeconds", value: String(ttlSeconds))]
        )
        return response.url
    }

    /// The public serve URL — no request is made.
    public nonisolated func getUrl(_ id: String) -> String {
        "\(baseUrl)/storage/\(id)"
    }

    /// The public serve URL with image-transform query params appended
    /// (ENH-014). Params are emitted in rust's fixed order `w, h, fit, q,
    /// format`, only when set; `format: .auto` is the server default and is
    /// omitted. No request is made.
    public nonisolated func transformUrl(
        _ id: String,
        width: Int? = nil,
        height: Int? = nil,
        fit: Fit? = nil,
        quality: Int? = nil,
        format: OutFormat? = nil
    ) -> String {
        var parts: [String] = []
        if let width {
            parts.append("w=\(width)")
        }
        if let height {
            parts.append("h=\(height)")
        }
        if let fit {
            parts.append("fit=\(fit.rawValue)")
        }
        if let quality {
            parts.append("q=\(quality)")
        }
        if let format, format != .auto {
            parts.append("format=\(format.rawValue)")
        }
        let base = getUrl(id)
        return parts.isEmpty ? base : "\(base)?\(parts.joined(separator: "&"))"
    }
}

// MARK: - Terminal derivation

extension Query {
    /// The read terminal this query carries — the discriminator `parseResult`
    /// gates the untagged QueryResult payload with. First set field wins:
    /// `TableQuery.build()` has already rejected invalid combinations, and
    /// `search` before `take` is safe because they compose and both produce
    /// arrays.
    var readTerminal: QueryTerminal {
        if get != nil {
            return .get
        }
        if unique {
            return .unique
        }
        if first {
            return .first
        }
        if count {
            return .count
        }
        if distinct {
            return .distinct
        }
        if let aggregate {
            return aggregateTerminal(for: aggregate)
        }
        if paginate != nil {
            return .paginate
        }
        if search != nil {
            return .search
        }
        if vectorSearch != nil {
            return .vectorSearch
        }
        if hybridSearch != nil {
            return .hybridSearch
        }
        if take != nil {
            return .take
        }
        return .collect
    }
}

/// The `QueryResult` variant one `AggregateSpec` produces (server
/// `compile_aggregate_terminal`'s routing comment, server/src/query/terminals.rs):
/// legacy single-`op` + no groupBy -> scalar; legacy single-`op` +
/// `groupBy: true` -> the legacy `[{key, value}]` rows; every other
/// combination (an `aggregates` map, and/or an explicit `groupBy` field
/// list) -> the wire-v2 shapes, ungrouped as one alias -> value object,
/// grouped as `[{keys, values}]` rows.
private func aggregateTerminal(for aggregate: AggregateSpec) -> QueryTerminal {
    let legacy = aggregate.op != nil && aggregate.aggregates == nil
    switch (legacy, aggregate.groupBy) {
    case (true, .bool(false)): return .aggregate
    case (true, .bool(true)): return .aggregateGroups
    case (_, .bool(false)): return .aggregateMulti
    default: return .aggregateMultiGroups
    }
}

// MARK: - Transport

extension RtDbHttpClient {
    /// encodeURIComponent parity (rust http.rs `encode_uri_component`) for
    /// caller-supplied path segments: ASCII alphanumerics plus `-_.!~*'()`
    /// pass through; every other byte (each byte of a multi-byte UTF-8
    /// sequence included) percent-encodes with uppercase hex.
    private static let pathSegmentAllowed = CharacterSet(
        charactersIn: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.!~*'()"
    )

    private func encodePath(_ segment: String) -> String {
        segment.addingPercentEncoding(withAllowedCharacters: Self.pathSegmentAllowed) ?? segment
    }

    private func shareSegment(_ token: String) throws -> String {
        guard !token.isEmpty, token != ".", token != ".." else {
            throw RtDbError(code: .badRequest, message: "invalid share token")
        }
        return encodePath(token)
    }

    private func publicShare<T: Decodable>(_ token: String, suffix: String) async throws -> T {
        let segment = try shareSegment(token)
        return try await request(
            "read share", method: "GET", path: "/share/\(segment)\(suffix)", authenticated: false
        )
    }

    /// POST a JSON-encoded body and decode the JSON response.
    private func postJson<Res: Decodable>(
        _ what: String, _ path: String, _ body: some Encodable
    ) async throws -> Res {
        let data: Data
        do {
            data = try JSONEncoder().encode(body)
        } catch {
            throw RtDbError(code: .internal, message: "invalid \(what) request body: \(error)")
        }
        return try await request(
            what, method: "POST", path: path, body: data, contentType: "application/json"
        )
    }

    /// GET and decode a JSON response. `overrideAuth` replaces the client's
    /// own bearer — for `authValidate`, whose bearer is the token being
    /// validated.
    private func getJson<Res: Decodable>(
        _ what: String,
        _ path: String,
        query: [URLQueryItem] = [],
        overrideAuth: String? = nil
    ) async throws -> Res {
        try await request(what, method: "GET", path: path, query: query, overrideAuth: overrideAuth)
    }

    /// Issue a request and decode the response envelope as `Res`.
    private func request<Res: Decodable>(
        _ what: String,
        method: String,
        path: String,
        body: Data? = nil,
        contentType: String? = nil,
        query: [URLQueryItem] = [],
        overrideAuth: String? = nil,
        authenticated: Bool = true
    ) async throws -> Res {
        let (status, data) = try await execute(
            what, method: method, path: path, body: body,
            contentType: contentType, query: query, overrideAuth: overrideAuth,
            authenticated: authenticated
        )
        return try decode(status, data, as: Res.self)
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
        overrideAuth: String? = nil,
        authenticated: Bool = true
    ) async throws -> (status: Int, data: Data) {
        var components = URLComponents(string: baseUrl + path)
        if !query.isEmpty {
            components?.queryItems = query
        }
        guard let url = components?.url else {
            throw RtDbError(code: .internal, message: "invalid request URL for \(what)")
        }
        var request = URLRequest(url: url)
        request.httpMethod = method
        if authenticated {
            request.setValue("Bearer \(overrideAuth ?? token)", forHTTPHeaderField: "Authorization")
        }
        // ARC-013: lets the server diagnose/reject a version mismatch instead
        // of a generic 400 from `deny_unknown_fields`.
        request.setValue(String(WireProtocol.version), forHTTPHeaderField: "X-Rtdb-Protocol")
        if let contentType {
            request.setValue(contentType, forHTTPHeaderField: "Content-Type")
        }
        request.httpBody = body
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

    /// 2xx decodes `T`; any other status decodes the `{code, message}`
    /// envelope, falling back to `HTTP <status>` — the raw body text never
    /// leaks into a thrown error.
    private func decode<T: Decodable>(_ status: Int, _ data: Data, as _: T.Type) throws -> T {
        guard (200 ..< 300).contains(status) else {
            throw RtDbError.decodeEnvelope(from: data)
                ?? RtDbError(code: .badRequest, message: "HTTP \(status)")
        }
        do {
            return try JSONDecoder().decode(T.self, from: data)
        } catch {
            throw RtDbError(code: .internal, message: "invalid response body: \(error)")
        }
    }
}

// MARK: - Request bodies (private; nil optionals are omitted when encoded)

private struct QueryRequest: Encodable {
    let db: String
    let query: Query
}

private struct BatchRequest: Encodable {
    let db: String
    let queries: [Query]
}

private struct MutateRequest: Encodable {
    let db: String
    let txn: Transaction
    let idempotencyKey: String?
}

private struct BatchMutateEntry: Encodable {
    let txn: Transaction
    let idempotencyKey: String?
}

private struct BatchMutateRequest: Encodable {
    let db: String
    let txns: [BatchMutateEntry]
}

private struct ScheduleRequest: Encodable {
    let db: String
    let when: ScheduleWhen
    let txn: Transaction
    let external: Bool?
}

private struct ClaimSchedulesRequest: Encodable {
    let db: String
    let limit: Int64?
    let leaseMs: Int64?
}

private struct BulkDeleteRequest: Encodable {
    let db: String
    let table: String
    let filter: FilterExpr
}

/// `POST /auth/enroll` request — the server accepts ONLY this field
/// (`deny_unknown_fields`); the grant is the whole credential.
private struct EnrollRequest: Encodable {
    let grant: String

    enum CodingKeys: String, CodingKey {
        case grant
    }
}

private struct FinalizeScheduleRequest: Encodable {
    let db: String
    let lease: Int64
    let delayMs: Int64?
    let error: String?
}

private struct DbRequest: Encodable {
    let db: String
}

private struct StartWorkflowRequest: Encodable {
    let db: String
    let spec: WorkflowSpec
}

private struct PushSchemaRequest: Encodable {
    let db: String
    let schema: SchemaDef
}

private struct PreviewSchemaRequest: Encodable {
    let schema: SchemaDef
}

private struct MintShareGrantRequest: Encodable {
    let table: String
    let id: String
    let blobId: String?
    let ttlSeconds: Int64?
}

// MARK: - Response envelopes (private)

private struct QueryResponse: Decodable {
    let result: JSONValue
}

private struct BatchResponse: Decodable {
    let results: [BatchQueryOutcome]
}

private struct MutateResponse: Decodable {
    let results: [StepResult]
}

private struct BatchMutateResponse: Decodable {
    let results: [BatchMutateOutcome]
}

private struct IdResponse: Decodable {
    let id: String
}

private struct OkResponse: Decodable {
    let ok: Bool
}

private struct CancelledResponse: Decodable {
    let cancelled: Bool
}

private struct SignalWorkflowRequest: Encodable {
    let db: String
    let name: String
    let payload: JSONValue?
}

private struct SignalWorkflowResponse: Decodable {
    let delivered: Bool
}

private struct SchedulesResponse: Decodable {
    let schedules: [ScheduleInfo]
}

private struct ClaimSchedulesResponse: Decodable {
    let jobs: [ClaimedSchedule]
}

private struct WorkflowsResponse: Decodable {
    let workflows: [WorkflowInfo]
}

private struct MeResponse: Decodable {
    let user: AuthedUser
}

private struct UploadResponse: Decodable {
    let id: String
}

private struct FilesResponse: Decodable {
    let files: [FileMetadata]
}

private struct SignedUrlResponse: Decodable {
    let url: String
}
