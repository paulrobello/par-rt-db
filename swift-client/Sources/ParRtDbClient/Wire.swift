import Foundation

/// The wire protocol version this client speaks (ARC-013). Sent as
/// `protocolVersion` on the WS `auth` frame and as the `X-Rtdb-Protocol` HTTP
/// header; a server whose `PROTOCOL_VERSION` is older rejects a value greater
/// than its own with `unsupportedProtocol`. Mirrors server
/// `protocol::PROTOCOL_VERSION`.
public enum WireProtocol {
    /// ARC-013 (wire-v2 bundle): 1 -> 2 for multi-op aggregates, composite
    /// groupBy, the mutate-batch endpoint, and cron timezone support.
    /// ARC-013 (2026-09-22 presence deltas): 2 -> 3 adds the `presenceDelta`
    /// server frame, which the server emits only to connections that
    /// negotiated at least version 3 — an older SDK keeps receiving full
    /// `presenceSnapshot` frames instead.
    public static let version: UInt32 = 3
}

// MARK: - Internally tagged enum decode helpers (serde parity)

/// serde's internally-tagged-enum prelude: reads the discriminant and the full
/// raw payload key set in one permissive pass. Strictly-keyed containers cannot
/// see unknown keys, so this raw pass is what powers per-variant
/// `deny_unknown_fields` (see `rejectUnknownVariantFields`).
func taggedEnumPayload(
    _ typeName: String, tagKey: String, from decoder: Decoder
) throws -> (tag: String, keys: Set<String>) {
    let raw = try decoder.container(keyedBy: AnyStringCodingKey.self)
    let key = AnyStringCodingKey(stringValue: tagKey)
    do {
        let tag = try raw.decode(String.self, forKey: key)
        return (tag, Set(raw.allKeys.map(\.stringValue)))
    } catch {
        throw DecodingError.keyNotFound(
            key,
            DecodingError.Context(
                codingPath: decoder.codingPath,
                debugDescription: "\(typeName): missing field '\(tagKey)'"
            )
        )
    }
}

/// Per-variant `deny_unknown_fields`: throws when `keys` carries a field the
/// MATCHED variant does not declare. serde (and the pydantic clients'
/// `extra='forbid'`) reject per variant, not per union — a key declared on a
/// different variant (`queryId` on an auth frame) is still unknown. Pass the
/// tag key inside `allowed`.
func rejectUnknownVariantFields(
    _ typeName: String, variant: String, keys: Set<String>, allowed: Set<String>
) throws {
    if let first = keys.subtracting(allowed).sorted().first {
        throw DecodingError.dataCorrupted(
            DecodingError.Context(
                codingPath: [],
                debugDescription: "\(typeName).\(variant): unknown field '\(first)'"
            )
        )
    }
}

// MARK: - AuthedUser

/// Mirrors server/src/protocol.rs::UserKind — `"user"` | `"machine"` on the
/// wire (snake_case). Closed domain: an unknown string is a decode error.
public enum UserKind: String, Codable, Sendable {
    case user
    case machine
}

/// Mirrors server/src/protocol.rs::AuthedUser — camelCase keys. `email`/`name`
/// are plain Options (JSON `null` on the wire when absent, never omitted);
/// `githubLogin`/`githubId`/`userId` are omitted entirely when absent. No unknown-field
/// rejection: the server and rust-client AuthedUser carry no
/// `deny_unknown_fields`.
public struct AuthedUser: Equatable, Codable, Sendable {
    /// Whether this is a human OAuth/anonymous user or a machine token.
    public var kind: UserKind
    /// Email from the OAuth provider, when the provider supplies one.
    public var email: String?
    /// Display name from the OAuth provider, when the provider supplies one.
    public var name: String?
    /// GitHub login, present only for GitHub-authenticated sessions.
    public var githubLogin: String?
    /// GitHub numeric user id, present only for GitHub-authenticated sessions.
    public var githubId: Int64?
    /// Stable opaque identity of a validated user principal (the server's
    /// users.id). Absent on the wire for machine tokens.
    public var userId: String?
    /// The bearer-mode session's public id, present only when the validated
    /// session row carries a stamped revoke capability (the
    /// `/auth/session/verify` binding target). Cookie-mode and machine
    /// principals omit the key.
    public var sessionId: String?

    public init(
        kind: UserKind, email: String? = nil, name: String? = nil,
        githubLogin: String? = nil, githubId: Int64? = nil, userId: String? = nil,
        sessionId: String? = nil
    ) {
        self.kind = kind
        self.email = email
        self.name = name
        self.githubLogin = githubLogin
        self.githubId = githubId
        self.userId = userId
        self.sessionId = sessionId
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case kind, email, name, githubLogin, githubId, userId, sessionId
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        kind = try container.decode(UserKind.self, forKey: .kind)
        email = try container.decodeIfPresent(String.self, forKey: .email)
        name = try container.decodeIfPresent(String.self, forKey: .name)
        githubLogin = try container.decodeIfPresent(String.self, forKey: .githubLogin)
        githubId = try container.decodeIfPresent(Int64.self, forKey: .githubId)
        userId = try container.decodeIfPresent(String.self, forKey: .userId)
        sessionId = try container.decodeIfPresent(String.self, forKey: .sessionId)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(kind, forKey: .kind)
        try container.encode(email, forKey: .email) // plain Option: nil -> null
        try container.encode(name, forKey: .name) // plain Option: nil -> null
        try container.encodeIfPresent(githubLogin, forKey: .githubLogin)
        try container.encodeIfPresent(githubId, forKey: .githubId)
        try container.encodeIfPresent(userId, forKey: .userId)
        try container.encodeIfPresent(sessionId, forKey: .sessionId)
    }
}

// MARK: - Presence

/// Mirrors server/src/protocol.rs::PresenceMember — camelCase; `connectionId`
/// is the opaque per-session key, `state` an opaque client-supplied blob.
public struct PresenceMember: Equatable, Codable, Sendable {
    /// Opaque per-session key identifying this connection within the room.
    public var connectionId: String
    /// The authenticated identity that joined the room.
    public var user: AuthedUser
    /// Client-supplied presence payload (cursor position, status, etc.).
    public var state: JSONValue

    public init(connectionId: String, user: AuthedUser, state: JSONValue) {
        self.connectionId = connectionId
        self.user = user
        self.state = state
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case connectionId, user, state
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        connectionId = try container.decode(String.self, forKey: .connectionId)
        user = try container.decode(AuthedUser.self, forKey: .user)
        state = try container.decode(JSONValue.self, forKey: .state)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(connectionId, forKey: .connectionId)
        try container.encode(user, forKey: .user)
        try container.encode(state, forKey: .state)
    }
}

// MARK: - ClientMessage

/// Mirrors server/src/protocol.rs::ClientMessage — internally tagged on
/// `"type"`, camelCase tags and fields, unknown fields rejected per variant
/// (the server closes the WS on them).
public enum ClientMessage: Equatable, Codable, Sendable {
    /// Authenticate the socket (first frame). `token` is optional — a browser
    /// dashboard authenticates from the HttpOnly session cookie, sending only
    /// `db` (SEC-001 phase 2). `protocolVersion` is ARC-013: the protocol
    /// version this client speaks; absent means version 1.
    case auth(token: String?, db: String, protocolVersion: UInt32?)
    /// Start a live query subscription.
    case subscribe(queryId: String, query: Query)
    /// Stop a subscription.
    case unsubscribe(queryId: String)
    /// Run a transaction. A live `idempotencyKey` replays the cached result for
    /// an equal transaction; a different one is `IDEMPOTENCY_MISMATCH`.
    case mutate(mutId: String, idempotencyKey: String?, txn: Transaction)
    /// Schedule a transaction for later. `external` marks an external-claim
    /// job: never executed by the server's internal scheduler, served to
    /// application workers via `POST /api/schedule/claim` instead.
    case schedule(scheduleId: String, when: ScheduleWhen, txn: Transaction, external: Bool?)
    /// Cancel a scheduled job.
    case cancelSchedule(scheduleId: String, id: String)
    /// Pause a cron job.
    case pauseSchedule(scheduleId: String, id: String)
    /// Resume a paused cron job.
    case resumeSchedule(scheduleId: String, id: String)
    /// List scheduled jobs.
    case listSchedules(scheduleId: String)
    /// Start a durable workflow run.
    case startWorkflow(workflowId: String, spec: WorkflowSpec)
    /// Cancel a workflow run.
    case cancelWorkflow(workflowId: String, id: String)
    /// Deliver a named signal to a waiting run (`awaitSignal` steps). The
    /// reply reuses `workflowAck`.
    case signalWorkflow(workflowId: String, id: String, name: String, payload: JSONValue?)
    /// List workflow runs; `status` filters by lifecycle.
    case listWorkflows(workflowId: String, status: WorkflowStatus?)
    /// Join a presence room; `state` is the opaque presence blob.
    case presence(room: String, state: JSONValue?)
    /// Update presence state without (re)joining; `ttlMs` per-state expiry.
    case presenceState(room: String, state: JSONValue, ttlMs: UInt64?)
    /// Leave a presence room.
    case leavePresence(room: String)
    /// Open a change-feed push channel. `since` omitted = start at the head;
    /// `tables` is omitted from the wire when empty (all tables).
    case feedSubscribe(feedId: String, since: Int64?, feedEpoch: String?, tables: [String])
    /// Flow-control ack: every op with `seq <= seq` has been processed.
    case feedAck(feedId: String, seq: Int64)
    /// Close a change-feed channel.
    case feedUnsubscribe(feedId: String)
    /// Keepalive; the server replies `pong`.
    case ping

    enum CodingKeys: String, CodingKey, CaseIterable {
        case type, token, db, protocolVersion, queryId, query, mutId, idempotencyKey, txn
        case scheduleId, when, id, workflowId, spec, status, name, payload
        case external
        case room, state, ttlMs
        case feedId, since, feedEpoch, tables, seq
    }

    // swiftlint:disable:next cyclomatic_complexity function_body_length
    public init(from decoder: Decoder) throws {
        let payload = try taggedEnumPayload("ClientMessage", tagKey: "type", from: decoder)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        switch payload.tag {
        case "auth":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "token", "db", "protocolVersion"]
            )
            self = try .auth(
                token: container.decodeIfPresent(String.self, forKey: .token),
                db: container.decode(String.self, forKey: .db),
                protocolVersion: container.decodeIfPresent(UInt32.self, forKey: .protocolVersion)
            )
        case "subscribe":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "queryId", "query"]
            )
            self = try .subscribe(
                queryId: container.decode(String.self, forKey: .queryId),
                query: container.decode(Query.self, forKey: .query)
            )
        case "unsubscribe":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "queryId"]
            )
            self = try .unsubscribe(queryId: container.decode(String.self, forKey: .queryId))
        case "mutate":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "mutId", "idempotencyKey", "txn"]
            )
            self = try .mutate(
                mutId: container.decode(String.self, forKey: .mutId),
                idempotencyKey: container.decodeIfPresent(String.self, forKey: .idempotencyKey),
                txn: container.decode(Transaction.self, forKey: .txn)
            )
        case "schedule":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "scheduleId", "when", "txn", "external"]
            )
            self = try .schedule(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                when: container.decode(ScheduleWhen.self, forKey: .when),
                txn: container.decode(Transaction.self, forKey: .txn),
                external: container.decodeIfPresent(Bool.self, forKey: .external)
            )
        case "cancelSchedule":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "scheduleId", "id"]
            )
            self = try .cancelSchedule(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                id: container.decode(String.self, forKey: .id)
            )
        case "pauseSchedule":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "scheduleId", "id"]
            )
            self = try .pauseSchedule(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                id: container.decode(String.self, forKey: .id)
            )
        case "resumeSchedule":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "scheduleId", "id"]
            )
            self = try .resumeSchedule(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                id: container.decode(String.self, forKey: .id)
            )
        case "listSchedules":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "scheduleId"]
            )
            self = try .listSchedules(scheduleId: container.decode(String.self, forKey: .scheduleId))
        case "startWorkflow":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "workflowId", "spec"]
            )
            self = try .startWorkflow(
                workflowId: container.decode(String.self, forKey: .workflowId),
                spec: container.decode(WorkflowSpec.self, forKey: .spec)
            )
        case "cancelWorkflow":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "workflowId", "id"]
            )
            self = try .cancelWorkflow(
                workflowId: container.decode(String.self, forKey: .workflowId),
                id: container.decode(String.self, forKey: .id)
            )
        case "signalWorkflow":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "workflowId", "id", "name", "payload"]
            )
            self = try .signalWorkflow(
                workflowId: container.decode(String.self, forKey: .workflowId),
                id: container.decode(String.self, forKey: .id),
                name: container.decode(String.self, forKey: .name),
                payload: container.decodeIfPresent(JSONValue.self, forKey: .payload)
            )
        case "listWorkflows":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "workflowId", "status"]
            )
            self = try .listWorkflows(
                workflowId: container.decode(String.self, forKey: .workflowId),
                status: container.decodeIfPresent(WorkflowStatus.self, forKey: .status)
            )
        case "presence":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "room", "state"]
            )
            self = try .presence(
                room: container.decode(String.self, forKey: .room),
                state: container.decodeIfPresent(JSONValue.self, forKey: .state)
            )
        case "presenceState":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "room", "state", "ttlMs"]
            )
            self = try .presenceState(
                room: container.decode(String.self, forKey: .room),
                state: container.decode(JSONValue.self, forKey: .state),
                ttlMs: container.decodeIfPresent(UInt64.self, forKey: .ttlMs)
            )
        case "leavePresence":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "room"]
            )
            self = try .leavePresence(room: container.decode(String.self, forKey: .room))
        case "feedSubscribe":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "feedId", "since", "feedEpoch", "tables"]
            )
            self = try .feedSubscribe(
                feedId: container.decode(String.self, forKey: .feedId),
                since: container.decodeIfPresent(Int64.self, forKey: .since),
                feedEpoch: container.decodeIfPresent(String.self, forKey: .feedEpoch),
                tables: container.decodeIfPresent([String].self, forKey: .tables) ?? []
            )
        case "feedAck":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "feedId", "seq"]
            )
            self = try .feedAck(
                feedId: container.decode(String.self, forKey: .feedId),
                seq: container.decode(Int64.self, forKey: .seq)
            )
        case "feedUnsubscribe":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "feedId"]
            )
            self = try .feedUnsubscribe(feedId: container.decode(String.self, forKey: .feedId))
        case "ping":
            try rejectUnknownVariantFields(
                "ClientMessage", variant: payload.tag, keys: payload.keys,
                allowed: ["type"]
            )
            self = .ping
        case let unknown:
            throw DecodingError.dataCorrupted(
                DecodingError.Context(
                    codingPath: decoder.codingPath,
                    debugDescription: "ClientMessage: unknown type '\(unknown)'"
                )
            )
        }
    }

    // swiftlint:disable:next cyclomatic_complexity function_body_length
    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .auth(token, db, protocolVersion):
            try container.encode("auth", forKey: .type)
            try container.encodeIfPresent(token, forKey: .token)
            try container.encode(db, forKey: .db)
            try container.encodeIfPresent(protocolVersion, forKey: .protocolVersion)
        case let .subscribe(queryId, query):
            try container.encode("subscribe", forKey: .type)
            try container.encode(queryId, forKey: .queryId)
            try container.encode(query, forKey: .query)
        case let .unsubscribe(queryId):
            try container.encode("unsubscribe", forKey: .type)
            try container.encode(queryId, forKey: .queryId)
        case let .mutate(mutId, idempotencyKey, txn):
            try container.encode("mutate", forKey: .type)
            try container.encode(mutId, forKey: .mutId)
            try container.encodeIfPresent(idempotencyKey, forKey: .idempotencyKey)
            try container.encode(txn, forKey: .txn)
        case let .schedule(scheduleId, when, txn, external):
            try container.encode("schedule", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(when, forKey: .when)
            try container.encode(txn, forKey: .txn)
            try container.encodeIfPresent(external, forKey: .external)
        case let .cancelSchedule(scheduleId, id):
            try container.encode("cancelSchedule", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(id, forKey: .id)
        case let .pauseSchedule(scheduleId, id):
            try container.encode("pauseSchedule", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(id, forKey: .id)
        case let .resumeSchedule(scheduleId, id):
            try container.encode("resumeSchedule", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(id, forKey: .id)
        case let .listSchedules(scheduleId):
            try container.encode("listSchedules", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
        case let .startWorkflow(workflowId, spec):
            try container.encode("startWorkflow", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(spec, forKey: .spec)
        case let .cancelWorkflow(workflowId, id):
            try container.encode("cancelWorkflow", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(id, forKey: .id)
        case let .signalWorkflow(workflowId, id, name, payload):
            try container.encode("signalWorkflow", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(id, forKey: .id)
            try container.encode(name, forKey: .name)
            try container.encodeIfPresent(payload, forKey: .payload)
        case let .listWorkflows(workflowId, status):
            try container.encode("listWorkflows", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encodeIfPresent(status, forKey: .status)
        case let .presence(room, state):
            try container.encode("presence", forKey: .type)
            try container.encode(room, forKey: .room)
            try container.encodeIfPresent(state, forKey: .state)
        case let .presenceState(room, state, ttlMs):
            try container.encode("presenceState", forKey: .type)
            try container.encode(room, forKey: .room)
            try container.encode(state, forKey: .state)
            try container.encodeIfPresent(ttlMs, forKey: .ttlMs)
        case let .leavePresence(room):
            try container.encode("leavePresence", forKey: .type)
            try container.encode(room, forKey: .room)
        case let .feedSubscribe(feedId, since, feedEpoch, tables):
            try container.encode("feedSubscribe", forKey: .type)
            try container.encode(feedId, forKey: .feedId)
            try container.encodeIfPresent(since, forKey: .since)
            try container.encodeIfPresent(feedEpoch, forKey: .feedEpoch)
            if !tables.isEmpty {
                try container.encode(tables, forKey: .tables)
            }
        case let .feedAck(feedId, seq):
            try container.encode("feedAck", forKey: .type)
            try container.encode(feedId, forKey: .feedId)
            try container.encode(seq, forKey: .seq)
        case let .feedUnsubscribe(feedId):
            try container.encode("feedUnsubscribe", forKey: .type)
            try container.encode(feedId, forKey: .feedId)
        case .ping:
            try container.encode("ping", forKey: .type)
        }
    }
}

// MARK: - ServerMessage

/// Mirrors server/src/protocol.rs::ServerMessage — internally tagged on
/// `"type"`, camelCase tags and fields. Unlike `ClientMessage`, unknown fields
/// are TOLERATED: the rust-client's ServerMessage deliberately omits
/// `deny_unknown_fields` so a newer server can add fields without breaking
/// older clients (client-side forward compatibility).
public enum ServerMessage: Equatable, Codable, Sendable {
    /// Authentication succeeded. `protocolVersion` (ARC-013) is the server's
    /// `PROTOCOL_VERSION`, present only when this client's `auth` frame
    /// carried one.
    case authOk(user: AuthedUser, protocolVersion: UInt32?)
    /// The handshake was rejected; the socket closes. Only `UNAUTHORIZED` and
    /// `FORBIDDEN` condemn the credential; any other code is transient.
    case authErr(error: RtDbError)
    /// A protocol violation on an authenticated connection (undecodable,
    /// out-of-order, oversized, or over-rate frame). Sent once, then the
    /// socket closes with 4400 — not a credential failure.
    case protocolErr(error: RtDbError)
    /// A live query's new full result (sent only on change).
    case queryUpdate(queryId: String, result: JSONValue)
    /// Transaction applied; one entry per step.
    case mutateOk(mutId: String, results: [JSONValue])
    /// Transaction failed and rolled back.
    case mutateErr(mutId: String, error: RtDbError)
    /// Subscription rejected (bad query, authz).
    case subscribeErr(queryId: String, error: RtDbError)
    /// Job scheduled.
    case scheduleOk(scheduleId: String, id: String)
    /// Scheduling failed.
    case scheduleErr(scheduleId: String, error: RtDbError)
    /// Reply to cancel/pause/resume; `error` omitted when `ok`.
    case scheduleAck(scheduleId: String, ok: Bool, error: RtDbError?)
    /// Reply to `listSchedules`.
    case listSchedulesOk(scheduleId: String, schedules: [ScheduleInfo])
    /// Run started.
    case startWorkflowOk(workflowId: String, info: WorkflowInfo)
    /// Run rejected (spec validation, authz).
    case startWorkflowErr(workflowId: String, error: RtDbError)
    /// Reply to cancelWorkflow; `error` omitted when `ok`.
    case workflowAck(workflowId: String, ok: Bool, error: RtDbError?)
    /// Reply to `listWorkflows`.
    case listWorkflowsOk(workflowId: String, workflows: [WorkflowInfo])
    /// Full room membership (on join and on every change).
    case presenceSnapshot(room: String, members: [PresenceMember])
    /// Incremental alternative to `presenceSnapshot` (protocol v3): the
    /// room's membership change since the server's last broadcast, diffed
    /// against a shared per-room baseline. `seq` is a per-room monotonic
    /// counter proving delta-to-delta contiguity (`presenceSnapshot` carries
    /// no `seq`, so the snapshot → first-delta transition is not itself
    /// verifiable). The three arrays are omitted from the wire when empty
    /// (serde `skip_serializing_if = "Vec::is_empty"`), so decode defaults
    /// them to `[]`. The server sends this frame only to connections that
    /// negotiated protocol version ≥ 3; a caught-up client that sees a `seq`
    /// gap must re-join the room to force a fresh full snapshot.
    case presenceDelta(
        room: String, seq: UInt64, joined: [PresenceMember], left: [String],
        stateChanged: [PresenceMember]
    )
    /// Presence operation failed.
    case presenceErr(room: String, error: RtDbError)
    /// One batch of durable change ops for a feed (oldest first,
    /// at-least-once); dedupe on `(feedEpoch, op.seq)`. The first frame after
    /// `feedSubscribe` always arrives (possibly empty) to confirm it.
    case feedEvents(feedId: String, feedEpoch: String, ops: [ChangeOp], head: Int64)
    /// Terminal for the feed; `CURSOR_EXPIRED` means resync over HTTP.
    case feedErr(feedId: String, error: RtDbError)
    /// Reply to `ping`.
    case pong

    enum CodingKeys: String, CodingKey, CaseIterable {
        case type, user, error, queryId, result, mutId, results, schedules
        case scheduleId, id, ok, workflowId, info, workflows, room, members
        case protocolVersion, seq, joined, left, stateChanged
        case feedId, feedEpoch, ops, head
    }

    // swiftlint:disable:next cyclomatic_complexity function_body_length
    public init(from decoder: Decoder) throws {
        let payload = try taggedEnumPayload("ServerMessage", tagKey: "type", from: decoder)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        switch payload.tag {
        case "authOk":
            self = try .authOk(
                user: container.decode(AuthedUser.self, forKey: .user),
                protocolVersion: container.decodeIfPresent(UInt32.self, forKey: .protocolVersion)
            )
        case "authErr":
            self = try .authErr(error: container.decode(RtDbError.self, forKey: .error))
        case "protocolErr":
            self = try .protocolErr(error: container.decode(RtDbError.self, forKey: .error))
        case "queryUpdate":
            self = try .queryUpdate(
                queryId: container.decode(String.self, forKey: .queryId),
                result: container.decode(JSONValue.self, forKey: .result)
            )
        case "mutateOk":
            self = try .mutateOk(
                mutId: container.decode(String.self, forKey: .mutId),
                results: container.decode([JSONValue].self, forKey: .results)
            )
        case "mutateErr":
            self = try .mutateErr(
                mutId: container.decode(String.self, forKey: .mutId),
                error: container.decode(RtDbError.self, forKey: .error)
            )
        case "subscribeErr":
            self = try .subscribeErr(
                queryId: container.decode(String.self, forKey: .queryId),
                error: container.decode(RtDbError.self, forKey: .error)
            )
        case "scheduleOk":
            self = try .scheduleOk(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                id: container.decode(String.self, forKey: .id)
            )
        case "scheduleErr":
            self = try .scheduleErr(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                error: container.decode(RtDbError.self, forKey: .error)
            )
        case "scheduleAck":
            self = try .scheduleAck(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                ok: container.decode(Bool.self, forKey: .ok),
                error: container.decodeIfPresent(RtDbError.self, forKey: .error)
            )
        case "listSchedulesOk":
            self = try .listSchedulesOk(
                scheduleId: container.decode(String.self, forKey: .scheduleId),
                schedules: container.decode([ScheduleInfo].self, forKey: .schedules)
            )
        case "startWorkflowOk":
            self = try .startWorkflowOk(
                workflowId: container.decode(String.self, forKey: .workflowId),
                info: container.decode(WorkflowInfo.self, forKey: .info)
            )
        case "startWorkflowErr":
            self = try .startWorkflowErr(
                workflowId: container.decode(String.self, forKey: .workflowId),
                error: container.decode(RtDbError.self, forKey: .error)
            )
        case "workflowAck":
            self = try .workflowAck(
                workflowId: container.decode(String.self, forKey: .workflowId),
                ok: container.decode(Bool.self, forKey: .ok),
                error: container.decodeIfPresent(RtDbError.self, forKey: .error)
            )
        case "listWorkflowsOk":
            self = try .listWorkflowsOk(
                workflowId: container.decode(String.self, forKey: .workflowId),
                workflows: container.decode([WorkflowInfo].self, forKey: .workflows)
            )
        case "presenceSnapshot":
            self = try .presenceSnapshot(
                room: container.decode(String.self, forKey: .room),
                members: container.decode([PresenceMember].self, forKey: .members)
            )
        case "presenceDelta":
            self = try .presenceDelta(
                room: container.decode(String.self, forKey: .room),
                seq: container.decode(UInt64.self, forKey: .seq),
                joined: container.decodeIfPresent([PresenceMember].self, forKey: .joined) ?? [],
                left: container.decodeIfPresent([String].self, forKey: .left) ?? [],
                stateChanged: container.decodeIfPresent([PresenceMember].self, forKey: .stateChanged) ?? []
            )
        case "presenceErr":
            self = try .presenceErr(
                room: container.decode(String.self, forKey: .room),
                error: container.decode(RtDbError.self, forKey: .error)
            )
        case "feedEvents":
            self = try .feedEvents(
                feedId: container.decode(String.self, forKey: .feedId),
                feedEpoch: container.decode(String.self, forKey: .feedEpoch),
                ops: container.decode([ChangeOp].self, forKey: .ops),
                head: container.decode(Int64.self, forKey: .head)
            )
        case "feedErr":
            self = try .feedErr(
                feedId: container.decode(String.self, forKey: .feedId),
                error: container.decode(RtDbError.self, forKey: .error)
            )
        case "pong":
            self = .pong
        case let unknown:
            throw DecodingError.dataCorrupted(
                DecodingError.Context(
                    codingPath: decoder.codingPath,
                    debugDescription: "ServerMessage: unknown type '\(unknown)'"
                )
            )
        }
    }

    // swiftlint:disable:next cyclomatic_complexity function_body_length
    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .authOk(user, protocolVersion):
            try container.encode("authOk", forKey: .type)
            try container.encode(user, forKey: .user)
            try container.encodeIfPresent(protocolVersion, forKey: .protocolVersion)
        case let .authErr(error):
            try container.encode("authErr", forKey: .type)
            try container.encode(error, forKey: .error)
        case let .protocolErr(error):
            try container.encode("protocolErr", forKey: .type)
            try container.encode(error, forKey: .error)
        case let .queryUpdate(queryId, result):
            try container.encode("queryUpdate", forKey: .type)
            try container.encode(queryId, forKey: .queryId)
            try container.encode(result, forKey: .result)
        case let .mutateOk(mutId, results):
            try container.encode("mutateOk", forKey: .type)
            try container.encode(mutId, forKey: .mutId)
            try container.encode(results, forKey: .results)
        case let .mutateErr(mutId, error):
            try container.encode("mutateErr", forKey: .type)
            try container.encode(mutId, forKey: .mutId)
            try container.encode(error, forKey: .error)
        case let .subscribeErr(queryId, error):
            try container.encode("subscribeErr", forKey: .type)
            try container.encode(queryId, forKey: .queryId)
            try container.encode(error, forKey: .error)
        case let .scheduleOk(scheduleId, id):
            try container.encode("scheduleOk", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(id, forKey: .id)
        case let .scheduleErr(scheduleId, error):
            try container.encode("scheduleErr", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(error, forKey: .error)
        case let .scheduleAck(scheduleId, ok, error):
            try container.encode("scheduleAck", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(ok, forKey: .ok)
            try container.encodeIfPresent(error, forKey: .error)
        case let .listSchedulesOk(scheduleId, schedules):
            try container.encode("listSchedulesOk", forKey: .type)
            try container.encode(scheduleId, forKey: .scheduleId)
            try container.encode(schedules, forKey: .schedules)
        case let .startWorkflowOk(workflowId, info):
            try container.encode("startWorkflowOk", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(info, forKey: .info)
        case let .startWorkflowErr(workflowId, error):
            try container.encode("startWorkflowErr", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(error, forKey: .error)
        case let .workflowAck(workflowId, ok, error):
            try container.encode("workflowAck", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(ok, forKey: .ok)
            try container.encodeIfPresent(error, forKey: .error)
        case let .listWorkflowsOk(workflowId, workflows):
            try container.encode("listWorkflowsOk", forKey: .type)
            try container.encode(workflowId, forKey: .workflowId)
            try container.encode(workflows, forKey: .workflows)
        case let .presenceSnapshot(room, members):
            try container.encode("presenceSnapshot", forKey: .type)
            try container.encode(room, forKey: .room)
            try container.encode(members, forKey: .members)
        case let .presenceDelta(room, seq, joined, left, stateChanged):
            try container.encode("presenceDelta", forKey: .type)
            try container.encode(room, forKey: .room)
            try container.encode(seq, forKey: .seq)
            // Byte parity with serde `skip_serializing_if = "Vec::is_empty"`:
            // empty buckets are omitted from the wire entirely.
            if !joined.isEmpty {
                try container.encode(joined, forKey: .joined)
            }
            if !left.isEmpty {
                try container.encode(left, forKey: .left)
            }
            if !stateChanged.isEmpty {
                try container.encode(stateChanged, forKey: .stateChanged)
            }
        case let .presenceErr(room, error):
            try container.encode("presenceErr", forKey: .type)
            try container.encode(room, forKey: .room)
            try container.encode(error, forKey: .error)
        case let .feedEvents(feedId, feedEpoch, ops, head):
            try container.encode("feedEvents", forKey: .type)
            try container.encode(feedId, forKey: .feedId)
            try container.encode(feedEpoch, forKey: .feedEpoch)
            try container.encode(ops, forKey: .ops)
            try container.encode(head, forKey: .head)
        case let .feedErr(feedId, error):
            try container.encode("feedErr", forKey: .type)
            try container.encode(feedId, forKey: .feedId)
            try container.encode(error, forKey: .error)
        case .pong:
            try container.encode("pong", forKey: .type)
        }
    }
}

// MARK: - Scheduling

/// Mirrors server/src/protocol.rs::ScheduleWhen — internally tagged `"type"`,
/// camelCase tags, unknown fields rejected.
public enum ScheduleWhen: Equatable, Codable, Sendable {
    /// Fire `ms` milliseconds from now.
    case afterMs(ms: Int64)
    /// Fire at this UTC epoch-ms instant (in the past = fire immediately).
    case runAt(ms: Int64)
    /// Fire on this 5-field cron schedule (UTC, min-first). `tz` is an
    /// optional IANA timezone used to evaluate the cron's local wall clock;
    /// omitted on the wire when absent.
    case cron(expr: String, tz: String? = nil)
    /// Fire every `everyMs` milliseconds, starting one interval from now.
    /// Missed windows (downtime, pause) are skipped, never backfilled —
    /// each fire re-arms from its actual fire time, like cron recompute.
    case interval(everyMs: Int64)

    enum CodingKeys: String, CodingKey, CaseIterable {
        case type, ms, expr, tz, everyMs
    }

    public init(from decoder: Decoder) throws {
        let payload = try taggedEnumPayload("ScheduleWhen", tagKey: "type", from: decoder)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        switch payload.tag {
        case "afterMs":
            try rejectUnknownVariantFields(
                "ScheduleWhen", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "ms"]
            )
            self = try .afterMs(ms: container.decode(Int64.self, forKey: .ms))
        case "runAt":
            try rejectUnknownVariantFields(
                "ScheduleWhen", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "ms"]
            )
            self = try .runAt(ms: container.decode(Int64.self, forKey: .ms))
        case "cron":
            try rejectUnknownVariantFields(
                "ScheduleWhen", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "expr", "tz"]
            )
            self = try .cron(
                expr: container.decode(String.self, forKey: .expr),
                tz: container.decodeIfPresent(String.self, forKey: .tz)
            )
        case "interval":
            try rejectUnknownVariantFields(
                "ScheduleWhen", variant: payload.tag, keys: payload.keys,
                allowed: ["type", "everyMs"]
            )
            self = try .interval(everyMs: container.decode(Int64.self, forKey: .everyMs))
        case let unknown:
            throw DecodingError.dataCorrupted(
                DecodingError.Context(
                    codingPath: decoder.codingPath,
                    debugDescription: "ScheduleWhen: unknown type '\(unknown)'"
                )
            )
        }
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .afterMs(ms):
            try container.encode("afterMs", forKey: .type)
            try container.encode(ms, forKey: .ms)
        case let .runAt(ms):
            try container.encode("runAt", forKey: .type)
            try container.encode(ms, forKey: .ms)
        case let .cron(expr, tz):
            try container.encode("cron", forKey: .type)
            try container.encode(expr, forKey: .expr)
            try container.encodeIfPresent(tz, forKey: .tz)
        case let .interval(everyMs):
            try container.encode("interval", forKey: .type)
            try container.encode(everyMs, forKey: .everyMs)
        }
    }
}

/// Mirrors server/src/protocol.rs::ScheduleKind — `"oneshot"` | `"cron"`
/// | `"interval"`.
public enum ScheduleKind: String, Codable, Sendable {
    case oneshot
    case cron
    case interval
}

/// Mirrors server/src/protocol.rs::ScheduleStatus — `"pending"` | `"running"`
/// | `"paused"` | `"error"`.
public enum ScheduleStatus: String, Codable, Sendable {
    case pending
    case running
    case paused
    case error
}

/// Mirrors server/src/protocol.rs::ScheduleInfo — camelCase; `cron`, `tz`,
/// `everyMs`, and `lastError` are omitted on the wire when absent. No
/// unknown-field rejection (the server type carries no
/// `deny_unknown_fields`).
public struct ScheduleInfo: Equatable, Codable, Sendable {
    /// Server-assigned schedule id.
    public var id: String
    /// One-shot, cron, or interval firing pattern.
    public var kind: ScheduleKind
    /// Epoch-ms of the next (or, for a fired one-shot, the last) run.
    public var dueAt: Int64
    /// Cron expression, present only when `kind == .cron`.
    public var cron: String?
    /// IANA timezone used for cron evaluation, present only when set.
    public var tz: String?
    /// Interval jobs only: the fixed recurrence in ms (`kind: "interval"`).
    public var everyMs: Int64?
    /// Current lifecycle state.
    public var status: ScheduleStatus
    /// Error from the most recent failed run, present only after a failure.
    public var lastError: String?
    /// Epoch-ms when the schedule was created.
    public var createdAt: Int64
    /// Total number of times this schedule has fired.
    public var firedCount: Int64
    /// True when the job is never executed by the internal scheduler and is
    /// served to application workers via the external claim surface instead.
    /// Decodes tolerantly (absent → false, the server's `#[serde(default)]`);
    /// omitted on encode when false so pre-flag payloads round-trip.
    public var external: Bool
    /// Cumulative count of recurring-job windows that elapsed before this job
    /// was next claimed (e.g. the process was down across one or more fire
    /// times). Recurring jobs skip missed windows by design — this is
    /// observability, not a policy change. Decodes tolerantly (absent → 0);
    /// omitted on encode when 0 so ordinary jobs' payloads round-trip.
    public var missedCount: Int64
    /// Epoch ms of the last fire at which a missed window was detected,
    /// present only when `missedCount` is nonzero.
    public var lastMissedAt: Int64?

    public init(
        id: String, kind: ScheduleKind, dueAt: Int64, cron: String? = nil, tz: String? = nil,
        everyMs: Int64? = nil, status: ScheduleStatus, lastError: String? = nil, createdAt: Int64,
        firedCount: Int64, external: Bool = false, missedCount: Int64 = 0,
        lastMissedAt: Int64? = nil
    ) {
        self.id = id
        self.kind = kind
        self.dueAt = dueAt
        self.cron = cron
        self.tz = tz
        self.everyMs = everyMs
        self.status = status
        self.lastError = lastError
        self.createdAt = createdAt
        self.firedCount = firedCount
        self.external = external
        self.missedCount = missedCount
        self.lastMissedAt = lastMissedAt
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case id, kind, dueAt, cron, tz, everyMs, status, lastError, createdAt, firedCount, external
        case missedCount, lastMissedAt
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        id = try container.decode(String.self, forKey: .id)
        kind = try container.decode(ScheduleKind.self, forKey: .kind)
        dueAt = try container.decode(Int64.self, forKey: .dueAt)
        cron = try container.decodeIfPresent(String.self, forKey: .cron)
        tz = try container.decodeIfPresent(String.self, forKey: .tz)
        everyMs = try container.decodeIfPresent(Int64.self, forKey: .everyMs)
        status = try container.decode(ScheduleStatus.self, forKey: .status)
        lastError = try container.decodeIfPresent(String.self, forKey: .lastError)
        createdAt = try container.decode(Int64.self, forKey: .createdAt)
        firedCount = try container.decode(Int64.self, forKey: .firedCount)
        external = try container.decodeIfPresent(Bool.self, forKey: .external) ?? false
        missedCount = try container.decodeIfPresent(Int64.self, forKey: .missedCount) ?? 0
        lastMissedAt = try container.decodeIfPresent(Int64.self, forKey: .lastMissedAt)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(id, forKey: .id)
        try container.encode(kind, forKey: .kind)
        try container.encode(dueAt, forKey: .dueAt)
        try container.encodeIfPresent(cron, forKey: .cron)
        try container.encodeIfPresent(tz, forKey: .tz)
        try container.encodeIfPresent(everyMs, forKey: .everyMs)
        try container.encode(status, forKey: .status)
        try container.encodeIfPresent(lastError, forKey: .lastError)
        try container.encode(createdAt, forKey: .createdAt)
        try container.encode(firedCount, forKey: .firedCount)
        if external {
            try container.encode(external, forKey: .external)
        }
        if missedCount != 0 {
            try container.encode(missedCount, forKey: .missedCount)
        }
        try container.encodeIfPresent(lastMissedAt, forKey: .lastMissedAt)
    }
}

/// Mirrors server/src/protocol.rs::ClaimedSchedule — one job returned by
/// `POST /api/schedule/claim`, camelCase; `cron`/`tz`/`everyMs` are omitted
/// when absent. The `leaseGeneration` is the per-job monotonic fencing token:
/// it increments on every claim, and the worker's complete/retry/fail calls
/// are rejected CONFLICT once a newer generation exists.
public struct ClaimedSchedule: Equatable, Codable, Sendable {
    /// The claimed job's id.
    public var id: String
    /// One-shot, cron, or interval.
    public var kind: ScheduleKind
    /// When the job came due, epoch ms.
    public var dueAt: Int64
    /// The declarative transaction the worker executes externally.
    public var txn: Transaction
    /// The cron expression, for cron jobs.
    public var cron: String?
    /// The IANA timezone for cron evaluation, when the job declares one.
    public var tz: String?
    /// The fixed recurrence in ms, for interval jobs.
    public var everyMs: Int64?
    /// Per-job monotonic fencing token assigned atomically by the claim.
    public var leaseGeneration: Int64
    /// Lease expiry instant, epoch ms — past this the job is re-claimable by
    /// another worker (or another claim by the same worker).
    public var leaseDeadlineMs: Int64

    public init(
        id: String, kind: ScheduleKind, dueAt: Int64, txn: Transaction, cron: String? = nil,
        tz: String? = nil, everyMs: Int64? = nil, leaseGeneration: Int64, leaseDeadlineMs: Int64
    ) {
        self.id = id
        self.kind = kind
        self.dueAt = dueAt
        self.txn = txn
        self.cron = cron
        self.tz = tz
        self.everyMs = everyMs
        self.leaseGeneration = leaseGeneration
        self.leaseDeadlineMs = leaseDeadlineMs
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case id, kind, dueAt, txn, cron, tz, everyMs, leaseGeneration, leaseDeadlineMs
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        id = try container.decode(String.self, forKey: .id)
        kind = try container.decode(ScheduleKind.self, forKey: .kind)
        dueAt = try container.decode(Int64.self, forKey: .dueAt)
        txn = try container.decode(Transaction.self, forKey: .txn)
        cron = try container.decodeIfPresent(String.self, forKey: .cron)
        tz = try container.decodeIfPresent(String.self, forKey: .tz)
        everyMs = try container.decodeIfPresent(Int64.self, forKey: .everyMs)
        leaseGeneration = try container.decode(Int64.self, forKey: .leaseGeneration)
        leaseDeadlineMs = try container.decode(Int64.self, forKey: .leaseDeadlineMs)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(id, forKey: .id)
        try container.encode(kind, forKey: .kind)
        try container.encode(dueAt, forKey: .dueAt)
        try container.encode(txn, forKey: .txn)
        try container.encodeIfPresent(cron, forKey: .cron)
        try container.encodeIfPresent(tz, forKey: .tz)
        try container.encodeIfPresent(everyMs, forKey: .everyMs)
        try container.encode(leaseGeneration, forKey: .leaseGeneration)
        try container.encode(leaseDeadlineMs, forKey: .leaseDeadlineMs)
    }
}

// MARK: - Bulk ops

/// Reply to `POST /api/bulk/delete` (ARC-005): the background bulk delete was
/// accepted and its per-op driver kicked. `matched` is the number of ids the
/// filter froze at submit time; `state` is always `"running"` in this reply —
/// poll `BulkOpInfo` via `bulkStatus` for progress. Mirrors server
/// `http_api::bulk::BulkDeleteResponse` byte-for-byte (camelCase).
public struct BulkOpAccepted: Equatable, Codable, Sendable {
    /// The background op's id — pass to `bulkStatus`.
    public var opId: String
    /// How many ids the filter froze at submit time.
    public var matched: Int64
    /// Always `"running"` in this reply.
    public var state: String

    public init(opId: String, matched: Int64, state: String) {
        self.opId = opId
        self.matched = matched
        self.state = state
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case opId, matched, state
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        opId = try container.decode(String.self, forKey: .opId)
        matched = try container.decode(Int64.self, forKey: .matched)
        state = try container.decode(String.self, forKey: .state)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(opId, forKey: .opId)
        try container.encode(matched, forKey: .matched)
        try container.encode(state, forKey: .state)
    }
}

/// Poll reply for `GET /api/bulk/{id}?db=` (ARC-005). `matched` is the frozen
/// id count; `deleted` the cumulative rows removed so far. `error` is present
/// ONLY when `state` is `"failed"` (the server `skip_serializing_if`s it —
/// running/complete payloads carry no `error` key at all). Mirrors server
/// `http_api::bulk::BulkStatusResponse` byte-for-byte (camelCase).
public struct BulkOpInfo: Equatable, Codable, Sendable {
    /// The op's id.
    public var id: String
    /// One of `running`, `complete`, `failed`.
    public var state: String
    /// How many ids the filter froze at submit time.
    public var matched: Int64
    /// Cumulative rows removed so far.
    public var deleted: Int64
    /// Failure text — present only when `state` is `"failed"`.
    public var error: String?

    public init(
        id: String, state: String, matched: Int64, deleted: Int64, error: String? = nil
    ) {
        self.id = id
        self.state = state
        self.matched = matched
        self.deleted = deleted
        self.error = error
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case id, state, matched, deleted, error
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        id = try container.decode(String.self, forKey: .id)
        state = try container.decode(String.self, forKey: .state)
        matched = try container.decode(Int64.self, forKey: .matched)
        deleted = try container.decode(Int64.self, forKey: .deleted)
        error = try container.decodeIfPresent(String.self, forKey: .error)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(id, forKey: .id)
        try container.encode(state, forKey: .state)
        try container.encode(matched, forKey: .matched)
        try container.encode(deleted, forKey: .deleted)
        try container.encodeIfPresent(error, forKey: .error)
    }
}

// MARK: - Change feed

/// Mirrors server/src/change_log.rs::ChangeRow — one committed document
/// change from `GET /api/db/{db}/changes`, camelCase. `doc` is the stored
/// post-image and is ALWAYS present on the wire: JSON `null` (nil here) for
/// `delete` and migrate-backfill ops, where the consumer re-fetches. No
/// unknown-field rejection (the server type is serialize-only).
public struct ChangeOp: Equatable, Codable, Sendable {
    /// Log position; strictly increasing in commit order.
    public var seq: Int64
    /// Table the change landed in.
    public var table: String
    /// The changed document's id.
    public var docId: String
    /// One of `insert` / `patch` / `replace` / `delete` / `upsert`.
    public var kind: String
    /// Post-image, or nil when the row carries no end-state.
    public var doc: JSONValue?
    /// Commit time, epoch ms.
    public var ts: Int64

    public init(seq: Int64, table: String, docId: String, kind: String, doc: JSONValue?, ts: Int64) {
        self.seq = seq
        self.table = table
        self.docId = docId
        self.kind = kind
        self.doc = doc
        self.ts = ts
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case seq, table, docId, kind, doc, ts
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        seq = try container.decode(Int64.self, forKey: .seq)
        table = try container.decode(String.self, forKey: .table)
        docId = try container.decode(String.self, forKey: .docId)
        kind = try container.decode(String.self, forKey: .kind)
        doc = try container.decodeIfPresent(JSONValue.self, forKey: .doc)
        ts = try container.decode(Int64.self, forKey: .ts)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(seq, forKey: .seq)
        try container.encode(table, forKey: .table)
        try container.encode(docId, forKey: .docId)
        try container.encode(kind, forKey: .kind)
        try container.encode(doc, forKey: .doc) // plain Option: nil -> null
        try container.encode(ts, forKey: .ts)
    }
}

/// Mirrors server/src/protocol.rs::ChangeFeedResponse — one page of the
/// durable change feed, camelCase. `nextSeq` is the last returned op's `seq`
/// only on a full page; otherwise the log is exhausted and `nextSeq == head`.
/// `logId` identifies the log instance so a consumer can detect a db dropped
/// and recreated under the same name (seqs restart at 0, the id changes).
public struct ChangeFeedResponse: Equatable, Codable, Sendable {
    /// Ops strictly after the requested `since`, oldest first.
    public var ops: [ChangeOp]
    /// The cursor to pass as the next `since`.
    public var nextSeq: Int64
    /// The log's current end.
    public var head: Int64
    /// Per-log identity; a change means the cursor is meaningless — resync.
    public var logId: String

    public init(ops: [ChangeOp], nextSeq: Int64, head: Int64, logId: String) {
        self.ops = ops
        self.nextSeq = nextSeq
        self.head = head
        self.logId = logId
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case ops, nextSeq, head, logId
    }
}

// MARK: - Workflows

/// Mirrors server/src/protocol.rs::StepRetry — camelCase, unknown fields
/// rejected. `maxAttempts` counts TOTAL attempts; the other fields default
/// (1s initial backoff doubling to a 60s cap) and are ALWAYS serialized.
public struct StepRetry: Equatable, Codable, Sendable {
    /// Total attempts allowed, including the first (non-retry) attempt.
    public var maxAttempts: UInt32
    /// Backoff before the first retry, in ms.
    public var initialRetryMs: UInt64
    /// Cap on backoff between retries, in ms (doubles from `initialRetryMs` up to this).
    public var maxRetryMs: UInt64

    public init(maxAttempts: UInt32, initialRetryMs: UInt64 = 1000, maxRetryMs: UInt64 = 60000) {
        self.maxAttempts = maxAttempts
        self.initialRetryMs = initialRetryMs
        self.maxRetryMs = maxRetryMs
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case maxAttempts, initialRetryMs, maxRetryMs
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("StepRetry", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        maxAttempts = try container.decode(UInt32.self, forKey: .maxAttempts)
        initialRetryMs = try container.decodeIfPresent(UInt64.self, forKey: .initialRetryMs) ?? 1000
        maxRetryMs = try container.decodeIfPresent(UInt64.self, forKey: .maxRetryMs) ?? 60000
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(maxAttempts, forKey: .maxAttempts)
        try container.encode(initialRetryMs, forKey: .initialRetryMs)
        try container.encode(maxRetryMs, forKey: .maxRetryMs)
    }
}

/// Mirrors server/src/protocol.rs::AwaitSignalSpec — an `awaitSignal` step's
/// wait declaration: park the run until a signal named `name` is delivered;
/// `timeoutMs` bounds each wait attempt (omitted = wait indefinitely, cancel
/// is the escape). CamelCase, unknown fields rejected; `timeoutMs` omitted
/// when nil.
public struct AwaitSignalSpec: Equatable, Codable, Sendable {
    /// The signal name this step waits for.
    public var name: String
    /// Bound on each wait attempt, in ms; nil waits indefinitely.
    public var timeoutMs: UInt64?

    public init(name: String, timeoutMs: UInt64? = nil) {
        self.name = name
        self.timeoutMs = timeoutMs
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case name, timeoutMs
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("AwaitSignalSpec", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        name = try container.decode(String.self, forKey: .name)
        timeoutMs = try container.decodeIfPresent(UInt64.self, forKey: .timeoutMs)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(name, forKey: .name)
        try container.encodeIfPresent(timeoutMs, forKey: .timeoutMs)
    }
}

/// Mirrors server/src/protocol.rs::WorkflowStepSpec — camelCase, unknown
/// fields rejected; the optional fields are omitted when nil. A step carries
/// exactly one of `txn`/`awaitSignal` (the server's `validate_spec` enforces
/// it at submit; the `awaitSignal(name:timeoutMs:)` factory in
/// MutationDsl.swift constructs the wait variant).
public struct WorkflowStepSpec: Equatable, Codable, Sendable {
    /// The transaction to run, when this is a txn step (mutually exclusive with `awaitSignal`).
    public var txn: Transaction?
    /// The wait declaration, when this is an `awaitSignal` step.
    public var awaitSignal: AwaitSignalSpec?
    /// Retry policy for this step; nil means no retry on failure.
    public var retry: StepRetry?
    /// Delay before this step runs, in ms.
    public var sleepBeforeMs: UInt64?

    public init(
        txn: Transaction?, awaitSignal: AwaitSignalSpec? = nil, retry: StepRetry? = nil,
        sleepBeforeMs: UInt64? = nil
    ) {
        self.txn = txn
        self.awaitSignal = awaitSignal
        self.retry = retry
        self.sleepBeforeMs = sleepBeforeMs
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case txn, awaitSignal, retry, sleepBeforeMs
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("WorkflowStepSpec", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        txn = try container.decodeIfPresent(Transaction.self, forKey: .txn)
        awaitSignal = try container.decodeIfPresent(AwaitSignalSpec.self, forKey: .awaitSignal)
        retry = try container.decodeIfPresent(StepRetry.self, forKey: .retry)
        sleepBeforeMs = try container.decodeIfPresent(UInt64.self, forKey: .sleepBeforeMs)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encodeIfPresent(txn, forKey: .txn)
        try container.encodeIfPresent(awaitSignal, forKey: .awaitSignal)
        try container.encodeIfPresent(retry, forKey: .retry)
        try container.encodeIfPresent(sleepBeforeMs, forKey: .sleepBeforeMs)
    }
}

/// Mirrors server/src/protocol.rs::WorkflowSpec — camelCase, unknown fields
/// rejected. Stored verbatim per run; a run snapshots its spec.
public struct WorkflowSpec: Equatable, Codable, Sendable {
    /// Workflow name (not unique — labels the run, does not identify it).
    public var name: String
    /// Ordered steps the run executes in sequence.
    public var steps: [WorkflowStepSpec]

    public init(name: String, steps: [WorkflowStepSpec]) {
        self.name = name
        self.steps = steps
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case name, steps
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("WorkflowSpec", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        name = try container.decode(String.self, forKey: .name)
        steps = try container.decode([WorkflowStepSpec].self, forKey: .steps)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(name, forKey: .name)
        try container.encode(steps, forKey: .steps)
    }
}

/// Mirrors server/src/protocol.rs::WorkflowStatus — snake_case wire strings.
public enum WorkflowStatus: String, Codable, Sendable {
    case pending
    case running
    case waiting
    case success
    case failed
    case cancelled
}

/// Mirrors server/src/protocol.rs::OutcomeStatus — lowercase wire strings.
public enum OutcomeStatus: String, Codable, Sendable {
    case success
    case failed
}

/// Mirrors server/src/protocol.rs::StepOutcome — camelCase, unknown fields
/// rejected; `error`/`signal` omitted when nil. `signal` carries a delivered
/// awaitSignal payload verbatim (success outcomes only).
public struct StepOutcome: Equatable, Codable, Sendable {
    /// Zero-based index of the step this outcome reports on.
    public var stepIndex: UInt32
    /// Whether the step ultimately succeeded or failed.
    public var status: OutcomeStatus
    /// Number of attempts made for this step (1 if it succeeded on the first try).
    public var attempts: UInt32
    /// Epoch-ms when this outcome was recorded.
    public var at: Int64
    /// Failure message, present only when `status == .failed`.
    public var error: String?
    /// The delivered `awaitSignal` payload, present only on a successful signal step.
    public var signal: JSONValue?

    public init(
        stepIndex: UInt32, status: OutcomeStatus, attempts: UInt32, at: Int64, error: String? = nil,
        signal: JSONValue? = nil
    ) {
        self.stepIndex = stepIndex
        self.status = status
        self.attempts = attempts
        self.at = at
        self.error = error
        self.signal = signal
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case stepIndex, status, attempts, at, error, signal
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("StepOutcome", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        stepIndex = try container.decode(UInt32.self, forKey: .stepIndex)
        status = try container.decode(OutcomeStatus.self, forKey: .status)
        attempts = try container.decode(UInt32.self, forKey: .attempts)
        at = try container.decode(Int64.self, forKey: .at)
        error = try container.decodeIfPresent(String.self, forKey: .error)
        signal = try container.decodeIfPresent(JSONValue.self, forKey: .signal)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(stepIndex, forKey: .stepIndex)
        try container.encode(status, forKey: .status)
        try container.encode(attempts, forKey: .attempts)
        try container.encode(at, forKey: .at)
        try container.encodeIfPresent(error, forKey: .error)
        try container.encodeIfPresent(signal, forKey: .signal)
    }
}

/// Mirrors server/src/protocol.rs::WorkflowInfo — camelCase, unknown fields
/// rejected; optional fields omitted when nil.
public struct WorkflowInfo: Equatable, Codable, Sendable {
    /// Server-assigned run id.
    public var id: String
    /// Workflow name from the run's `WorkflowSpec`.
    public var name: String
    /// Current lifecycle state.
    public var status: WorkflowStatus
    /// Zero-based index of the step currently executing (or about to).
    public var currentStep: UInt32
    /// Total number of steps in this run's spec.
    public var stepCount: UInt32
    /// Attempts made on the current step.
    public var attempts: UInt32
    /// Epoch-ms the run will wake and retry, present only while sleeping.
    public var sleepUntil: Int64?
    /// Most recent failure message, present only after a failed step.
    public var lastError: String?
    /// Name of the signal being awaited, present only in `.waiting` status.
    public var waitingFor: String?
    /// Epoch-ms the current wait began, present only in `.waiting` status.
    public var waitedSince: Int64?
    /// Epoch-ms when the run was created.
    public var createdAt: Int64
    /// Epoch-ms of the last state change.
    public var updatedAt: Int64
    /// Epoch-ms when the run started executing, present once it has started.
    public var startedAt: Int64?
    /// Epoch-ms when the run reached a terminal state, present once finished.
    public var finishedAt: Int64?

    public init(
        id: String, name: String, status: WorkflowStatus, currentStep: UInt32,
        stepCount: UInt32, attempts: UInt32, sleepUntil: Int64? = nil,
        lastError: String? = nil, waitingFor: String? = nil, waitedSince: Int64? = nil,
        createdAt: Int64, updatedAt: Int64, startedAt: Int64? = nil, finishedAt: Int64? = nil
    ) {
        self.id = id
        self.name = name
        self.status = status
        self.currentStep = currentStep
        self.stepCount = stepCount
        self.attempts = attempts
        self.sleepUntil = sleepUntil
        self.lastError = lastError
        self.waitingFor = waitingFor
        self.waitedSince = waitedSince
        self.createdAt = createdAt
        self.updatedAt = updatedAt
        self.startedAt = startedAt
        self.finishedAt = finishedAt
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case id, name, status, currentStep, stepCount, attempts
        case sleepUntil, lastError, waitingFor, waitedSince
        case createdAt, updatedAt, startedAt, finishedAt
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("WorkflowInfo", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        id = try container.decode(String.self, forKey: .id)
        name = try container.decode(String.self, forKey: .name)
        status = try container.decode(WorkflowStatus.self, forKey: .status)
        currentStep = try container.decode(UInt32.self, forKey: .currentStep)
        stepCount = try container.decode(UInt32.self, forKey: .stepCount)
        attempts = try container.decode(UInt32.self, forKey: .attempts)
        sleepUntil = try container.decodeIfPresent(Int64.self, forKey: .sleepUntil)
        lastError = try container.decodeIfPresent(String.self, forKey: .lastError)
        waitingFor = try container.decodeIfPresent(String.self, forKey: .waitingFor)
        waitedSince = try container.decodeIfPresent(Int64.self, forKey: .waitedSince)
        createdAt = try container.decode(Int64.self, forKey: .createdAt)
        updatedAt = try container.decode(Int64.self, forKey: .updatedAt)
        startedAt = try container.decodeIfPresent(Int64.self, forKey: .startedAt)
        finishedAt = try container.decodeIfPresent(Int64.self, forKey: .finishedAt)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(id, forKey: .id)
        try container.encode(name, forKey: .name)
        try container.encode(status, forKey: .status)
        try container.encode(currentStep, forKey: .currentStep)
        try container.encode(stepCount, forKey: .stepCount)
        try container.encode(attempts, forKey: .attempts)
        try container.encodeIfPresent(sleepUntil, forKey: .sleepUntil)
        try container.encodeIfPresent(lastError, forKey: .lastError)
        try container.encodeIfPresent(waitingFor, forKey: .waitingFor)
        try container.encodeIfPresent(waitedSince, forKey: .waitedSince)
        try container.encode(createdAt, forKey: .createdAt)
        try container.encode(updatedAt, forKey: .updatedAt)
        try container.encodeIfPresent(startedAt, forKey: .startedAt)
        try container.encodeIfPresent(finishedAt, forKey: .finishedAt)
    }
}

// MARK: - FilterExpr

/// Mirrors server/src/dsl.rs::FilterExpr — internally tagged `"op"`, lowercase
/// tags, unknown fields rejected per variant. Leaves compare one declared
/// field to a value (`in` to a non-empty list); `and`/`or` nest arbitrarily;
/// `not` wraps a nested expr; `contains` tests membership of `value` in
/// `doc.field[]`; `exists` tests the field is present and non-null;
/// `olderThan` is the execution-time-relative age predicate (by-query-only).
public indirect enum FilterExpr: Equatable, Codable, Sendable {
    /// `field == value`.
    case eq(field: String, value: JSONValue)
    /// `field != value`.
    case neq(field: String, value: JSONValue)
    /// `field > value`.
    case gt(field: String, value: JSONValue)
    /// `field >= value`.
    case gte(field: String, value: JSONValue)
    /// `field < value`.
    case lt(field: String, value: JSONValue)
    /// `field <= value`.
    case lte(field: String, value: JSONValue)
    /// `field` equals any of `values` (non-empty).
    case inValues(field: String, values: [JSONValue])
    /// Every sub-expression matches.
    case and(exprs: [FilterExpr])
    /// Any sub-expression matches.
    case or(exprs: [FilterExpr])
    /// Negation.
    case not(expr: FilterExpr)
    /// `value` is a member of `doc.field[]`.
    case contains(field: String, value: JSONValue)
    /// The field is present and non-null.
    case exists(field: String)
    /// Execution-time-relative age predicate (by-query step filters only):
    /// the field's epoch-ms value is strictly older than `now − ms`, with
    /// `now` taken from the engine clock at execution.
    case olderThan(field: String, ms: Int64)

    enum CodingKeys: String, CodingKey, CaseIterable {
        case op, field, value, values, exprs, expr, ms
    }

    // swiftlint:disable:next cyclomatic_complexity function_body_length
    public init(from decoder: Decoder) throws {
        let payload = try taggedEnumPayload("FilterExpr", tagKey: "op", from: decoder)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        func leaf(_ field: CodingKeys, value: CodingKeys) throws -> (String, JSONValue) {
            try (container.decode(String.self, forKey: field),
                 container.decode(JSONValue.self, forKey: value))
        }
        switch payload.tag {
        case "eq":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .eq(field: field, value: value)
        case "neq":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .neq(field: field, value: value)
        case "gt":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .gt(field: field, value: value)
        case "gte":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .gte(field: field, value: value)
        case "lt":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .lt(field: field, value: value)
        case "lte":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .lte(field: field, value: value)
        case "in":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "values"]
            )
            self = try .inValues(
                field: container.decode(String.self, forKey: .field),
                values: container.decode([JSONValue].self, forKey: .values)
            )
        case "and":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "exprs"]
            )
            self = try .and(exprs: container.decode([FilterExpr].self, forKey: .exprs))
        case "or":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "exprs"]
            )
            self = try .or(exprs: container.decode([FilterExpr].self, forKey: .exprs))
        case "not":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "expr"]
            )
            self = try .not(expr: container.decode(FilterExpr.self, forKey: .expr))
        case "contains":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "value"]
            )
            let (field, value) = try leaf(.field, value: .value)
            self = .contains(field: field, value: value)
        case "exists":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field"]
            )
            self = try .exists(field: container.decode(String.self, forKey: .field))
        case "olderThan":
            try rejectUnknownVariantFields(
                "FilterExpr", variant: payload.tag, keys: payload.keys,
                allowed: ["op", "field", "ms"]
            )
            self = try .olderThan(
                field: container.decode(String.self, forKey: .field),
                ms: container.decode(Int64.self, forKey: .ms)
            )
        case let unknown:
            throw DecodingError.dataCorrupted(
                DecodingError.Context(
                    codingPath: decoder.codingPath,
                    debugDescription: "FilterExpr: unknown op '\(unknown)'"
                )
            )
        }
    }

    // swiftlint:disable:next cyclomatic_complexity function_body_length
    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .eq(field, value):
            try container.encode("eq", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .neq(field, value):
            try container.encode("neq", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .gt(field, value):
            try container.encode("gt", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .gte(field, value):
            try container.encode("gte", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .lt(field, value):
            try container.encode("lt", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .lte(field, value):
            try container.encode("lte", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .inValues(field, values):
            try container.encode("in", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(values, forKey: .values)
        case let .and(exprs):
            try container.encode("and", forKey: .op)
            try container.encode(exprs, forKey: .exprs)
        case let .or(exprs):
            try container.encode("or", forKey: .op)
            try container.encode(exprs, forKey: .exprs)
        case let .not(expr):
            try container.encode("not", forKey: .op)
            try container.encode(expr, forKey: .expr)
        case let .contains(field, value):
            try container.encode("contains", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(value, forKey: .value)
        case let .exists(field):
            try container.encode("exists", forKey: .op)
            try container.encode(field, forKey: .field)
        case let .olderThan(field, ms):
            try container.encode("olderThan", forKey: .op)
            try container.encode(field, forKey: .field)
            try container.encode(ms, forKey: .ms)
        }
    }
}

// MARK: - Search terminals

/// Mirrors server/src/dsl.rs::SearchMode — lowercase: `"tsquery"` (default
/// full-text) | `"trgm"` (substring/autocomplete).
public enum SearchMode: String, Codable, Sendable {
    case tsquery
    case trgm
}

/// Mirrors core SearchRankMode — tsquery-mode ranking function.
public enum SearchRankMode: String, Codable, Sendable {
    case tsRank = "ts_rank"
    case tsRankCd = "ts_rank_cd"
}

/// Mirrors server/src/dsl.rs::SearchQuery — camelCase, unknown fields
/// rejected; `filter`/`mode`/`snippet` omitted when nil.
public struct SearchQuery: Equatable, Codable, Sendable {
    /// Name of the search index to query.
    public var index: String
    /// The search text.
    public var query: String
    /// Optional predicate narrowing results before ranking.
    public var filter: FilterExpr?
    /// Full-text vs. substring/autocomplete matching; defaults to `.tsquery`.
    public var mode: SearchMode?
    /// Whether to include highlighted snippets in results.
    public var snippet: Bool?
    /// Tsquery-mode ranking function; rejected in trgm mode.
    public var rankMode: SearchRankMode?
    /// Trgm-mode similarity floor in 0...1; rejected in tsquery mode.
    public var minSimilarity: Double?

    public init(
        index: String, query: String, filter: FilterExpr? = nil,
        mode: SearchMode? = nil, snippet: Bool? = nil,
        rankMode: SearchRankMode? = nil, minSimilarity: Double? = nil
    ) {
        self.index = index
        self.query = query
        self.filter = filter
        self.mode = mode
        self.snippet = snippet
        self.rankMode = rankMode
        self.minSimilarity = minSimilarity
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case index, query, filter, mode, snippet, rankMode, minSimilarity
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("SearchQuery", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        index = try container.decode(String.self, forKey: .index)
        query = try container.decode(String.self, forKey: .query)
        filter = try container.decodeIfPresent(FilterExpr.self, forKey: .filter)
        mode = try container.decodeIfPresent(SearchMode.self, forKey: .mode)
        snippet = try container.decodeIfPresent(Bool.self, forKey: .snippet)
        rankMode = try container.decodeIfPresent(SearchRankMode.self, forKey: .rankMode)
        minSimilarity = try container.decodeIfPresent(Double.self, forKey: .minSimilarity)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(index, forKey: .index)
        try container.encode(query, forKey: .query)
        try container.encodeIfPresent(filter, forKey: .filter)
        try container.encodeIfPresent(mode, forKey: .mode)
        try container.encodeIfPresent(snippet, forKey: .snippet)
        try container.encodeIfPresent(rankMode, forKey: .rankMode)
        try container.encodeIfPresent(minSimilarity, forKey: .minSimilarity)
    }
}

/// Mirrors server/src/dsl.rs::VectorSearchQuery — camelCase, unknown fields
/// rejected. `vector` is `[Double]` (f64) for wire-precision parity with the
/// other clients (ARC-008(a)); `filter` omitted when nil.
public struct VectorSearchQuery: Equatable, Codable, Sendable {
    /// Name of the vector index to query.
    public var index: String
    /// Query embedding, compared using the index's configured metric.
    public var vector: [Double]
    /// Maximum number of nearest neighbors to return.
    public var limit: UInt32
    /// Optional predicate narrowing candidates before ranking.
    public var filter: FilterExpr?

    public init(index: String, vector: [Double], limit: UInt32, filter: FilterExpr? = nil) {
        self.index = index
        self.vector = vector
        self.limit = limit
        self.filter = filter
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case index, vector, limit, filter
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("VectorSearchQuery", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        index = try container.decode(String.self, forKey: .index)
        vector = try container.decode([Double].self, forKey: .vector)
        limit = try container.decode(UInt32.self, forKey: .limit)
        filter = try container.decodeIfPresent(FilterExpr.self, forKey: .filter)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(index, forKey: .index)
        try container.encode(vector, forKey: .vector)
        try container.encode(limit, forKey: .limit)
        try container.encodeIfPresent(filter, forKey: .filter)
    }
}

/// Mirrors server/src/dsl.rs::HybridSearchQuery — camelCase, unknown fields
/// rejected; `searchIndex`/`vectorIndex`/`k` omitted when nil.
public struct HybridSearchQuery: Equatable, Codable, Sendable {
    /// The search text.
    public var query: String
    /// Query embedding for the vector side of the fusion.
    public var vector: [Double]
    /// Maximum number of fused results to return.
    public var limit: UInt32
    /// Search index to use; defaults to the table's sole search index if omitted.
    public var searchIndex: String?
    /// Vector index to use; defaults to the table's sole vector index if omitted.
    public var vectorIndex: String?
    /// Reciprocal-rank-fusion constant; server default applies when omitted.
    public var k: UInt32?

    public init(
        query: String, vector: [Double], limit: UInt32, searchIndex: String? = nil,
        vectorIndex: String? = nil, k: UInt32? = nil
    ) {
        self.query = query
        self.vector = vector
        self.limit = limit
        self.searchIndex = searchIndex
        self.vectorIndex = vectorIndex
        self.k = k
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case query, vector, limit, searchIndex, vectorIndex, k
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("HybridSearchQuery", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        query = try container.decode(String.self, forKey: .query)
        vector = try container.decode([Double].self, forKey: .vector)
        limit = try container.decode(UInt32.self, forKey: .limit)
        searchIndex = try container.decodeIfPresent(String.self, forKey: .searchIndex)
        vectorIndex = try container.decodeIfPresent(String.self, forKey: .vectorIndex)
        k = try container.decodeIfPresent(UInt32.self, forKey: .k)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(query, forKey: .query)
        try container.encode(vector, forKey: .vector)
        try container.encode(limit, forKey: .limit)
        try container.encodeIfPresent(searchIndex, forKey: .searchIndex)
        try container.encodeIfPresent(vectorIndex, forKey: .vectorIndex)
        try container.encodeIfPresent(k, forKey: .k)
    }
}

/// Mirrors server/src/dsl.rs::AggregateOp — lowercase: sum/avg/min/max/count.
public enum AggregateOp: String, Codable, Sendable {
    case sum
    case avg
    case min
    case max
    case count
}

/// Wire v2 (ARC-013) widening of `AggregateSpec.groupBy`: `false`/`true` keep
/// the legacy wire bytes byte-identical, while a field list groups by those
/// declared index fields. Mirrors server `dsl::GroupBy` (untagged
/// `Bool(bool) | Fields(Vec<String>)`).
public enum AggregateGroupBy: Equatable, Sendable {
    case bool(Bool)
    case fields([String])

    /// `false` — the default when `AggregateSpec` omits `groupBy`.
    public static let `false` = AggregateGroupBy.bool(false)
}

extension AggregateGroupBy: Codable {
    public init(from decoder: Decoder) throws {
        let container = try decoder.singleValueContainer()
        if let flag = try? container.decode(Bool.self) {
            self = .bool(flag)
            return
        }
        self = try .fields(container.decode([String].self))
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.singleValueContainer()
        switch self {
        case let .bool(flag): try container.encode(flag)
        case let .fields(fields): try container.encode(fields)
        }
    }
}

/// Mirrors server `HavingCmp` (unknown fields rejected): comparison bounds for
/// one `having` entry. Bounds on one name AND together; at least one is
/// required; numeric aggregates only. Unset bounds are omitted on the wire.
public struct HavingCmp: Equatable, Codable, Sendable {
    public var eq: Double?
    public var ne: Double?
    public var gt: Double?
    public var gte: Double?
    public var lt: Double?
    public var lte: Double?

    public init(
        eq: Double? = nil, ne: Double? = nil, gt: Double? = nil,
        gte: Double? = nil, lt: Double? = nil, lte: Double? = nil
    ) {
        self.eq = eq
        self.ne = ne
        self.gt = gt
        self.gte = gte
        self.lt = lt
        self.lte = lte
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case eq, ne, gt, gte, lt, lte
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("HavingCmp", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        eq = try container.decodeIfPresent(Double.self, forKey: .eq)
        ne = try container.decodeIfPresent(Double.self, forKey: .ne)
        gt = try container.decodeIfPresent(Double.self, forKey: .gt)
        gte = try container.decodeIfPresent(Double.self, forKey: .gte)
        lt = try container.decodeIfPresent(Double.self, forKey: .lt)
        lte = try container.decodeIfPresent(Double.self, forKey: .lte)
    }
}

/// A grouped aggregate result that hit the `MAX_TAKE` group cap:
/// `{"groups": [...], "truncated": true}`. Under the cap the result stays the
/// bare array, so decode the `[AggregateGroup]` / `[AggregateMultiGroup]`
/// array first and fall back to this shape (see `QueryTerminal`).
public struct AggregateGroupsTruncated<Row: Codable & Equatable & Sendable>: Codable, Equatable, Sendable {
    public var groups: [Row]
    public var truncated: Bool

    public init(groups: [Row], truncated: Bool = true) {
        self.groups = groups
        self.truncated = truncated
    }
}

/// Mirrors server/src/dsl.rs::AggregateSpec — camelCase, unknown fields
/// rejected. Wire v2: exactly one of `op` (legacy single scalar op) or
/// `aggregates` (alias -> op map, evaluated in one pass) must be set — both
/// or neither is `BadRequest`, enforced server-side (not duplicated here).
/// `groupBy` widens from a bool to bool|[String]; it is omitted when the
/// legacy `false` (client convention predating v2; the server's
/// `#[serde(default)]` accepts an absent field the same way).
public struct AggregateSpec: Equatable, Codable, Sendable {
    /// Legacy single aggregate operation. Exactly one of `op`/`aggregates`.
    public var op: AggregateOp?
    /// Wire-v2 alias -> op map, evaluated in one pass. Exactly one of
    /// `op`/`aggregates`.
    public var aggregates: [String: AggregateOp]?
    /// Legacy bool or wire-v2 explicit field list; defaults to `.false`.
    public var groupBy: AggregateGroupBy
    /// Post-group filter over aggregate values: name -> bounds. A name is an
    /// `aggregates` alias or, for a single-`op` spec, the lowercase op name.
    /// Requires a grouped spec; failing groups are dropped BEFORE the cap.
    public var having: [String: HavingCmp]?

    /// Legacy single-op constructor.
    public init(op: AggregateOp, groupBy: Bool = false, having: [String: HavingCmp]? = nil) {
        self.op = op
        aggregates = nil
        self.groupBy = .bool(groupBy)
        self.having = having
    }

    /// Wire-v2 multi-op constructor: several named ops in one pass.
    public init(
        aggregates: [String: AggregateOp], groupBy: AggregateGroupBy = .false,
        having: [String: HavingCmp]? = nil
    ) {
        op = nil
        self.aggregates = aggregates
        self.groupBy = groupBy
        self.having = having
    }

    /// Wire-v2 single-op with composite groupBy constructor.
    public init(op: AggregateOp, groupBy: AggregateGroupBy, having: [String: HavingCmp]? = nil) {
        self.op = op
        aggregates = nil
        self.groupBy = groupBy
        self.having = having
    }

    enum CodingKeys: String, CodingKey, CaseIterable {
        case op, aggregates, groupBy, having
    }

    public init(from decoder: Decoder) throws {
        try decoder.rejectUnknownKeys("AggregateSpec", as: CodingKeys.self)
        let container = try decoder.container(keyedBy: CodingKeys.self)
        op = try container.decodeIfPresent(AggregateOp.self, forKey: .op)
        aggregates = try container.decodeIfPresent([String: AggregateOp].self, forKey: .aggregates)
        groupBy = try container.decodeIfPresent(AggregateGroupBy.self, forKey: .groupBy) ?? .false
        having = try container.decodeIfPresent([String: HavingCmp].self, forKey: .having)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encodeIfPresent(op, forKey: .op)
        try container.encodeIfPresent(aggregates, forKey: .aggregates)
        // The server's legacy single-op shape serializes groupBy explicitly
        // (`{op, groupBy:false}`); only the v2 default may omit it.
        if groupBy != .false || op != nil {
            try container.encode(groupBy, forKey: .groupBy)
        }
        try container.encodeIfPresent(having, forKey: .having)
    }
}
