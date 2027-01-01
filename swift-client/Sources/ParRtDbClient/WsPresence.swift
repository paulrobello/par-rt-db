import Foundation

// MARK: - Presence (ENH-015)

/// One observable member-list state for a presence room — the presence
/// counterpart of `QuerySnapshot` (rust `ws.rs::PresenceSnapshot`):
/// `.pending` until the first `presenceSnapshot`, then the latest member
/// list on each fan-out, or `.rejected` if the server rejects the join.
public enum PresenceSnapshot: Equatable, Sendable {
    /// No `presenceSnapshot` has arrived yet (a fresh handle starts here).
    case pending
    /// The latest member list from a `presenceSnapshot`.
    case members([PresenceMember])
    /// The server rejected the join (e.g. presence not enabled) or a later
    /// frame for the room (e.g. `.rateLimited`), or the client refused a
    /// `state` it cannot encode or a frame over the server's 64 KiB limit
    /// (`.badRequest`). After a successful join the
    /// membership stands: a later delta or snapshot publishes `.members` again.
    case rejected(RtDbError)
}

/// Latest-value cell behind `PresenceHandle.current` — the non-generic
/// sibling of `LatestSnapshotBox` (a synchronous read needs a non-actor
/// home; the room entry writes, the handle reads).
/// @unchecked Sendable: `snapshot` is only ever touched while holding `lock`.
final class LatestPresenceBox: @unchecked Sendable {
    private let lock = NSLock()
    private var snapshot: PresenceSnapshot

    init(_ snapshot: PresenceSnapshot) {
        self.snapshot = snapshot
    }

    var value: PresenceSnapshot {
        lock.withLock { snapshot }
    }

    func store(_ snapshot: PresenceSnapshot) {
        lock.withLock { self.snapshot = snapshot }
    }
}

/// A presence-room handle returned by `RtDbClient.presence(room:state:)`.
/// `current` is the room's latest snapshot; `stream` yields each subsequent
/// snapshot (a detected `presenceDelta` seq gap briefly re-publishes
/// `.pending` while the client re-joins to resync) and finishes when the room
/// is left or the client becomes terminal. Stopping iteration stops LISTENING
/// only — the room membership survives until `leavePresence(room:)` (rust:
/// `Presence` is a watch receiver; dropping it does not leave the room).
public struct PresenceHandle: Sendable {
    private let box: LatestPresenceBox
    private let storedStream: AsyncStream<PresenceSnapshot>
    private let onLeave: @Sendable () async -> Void

    init(
        box: LatestPresenceBox,
        stream: AsyncStream<PresenceSnapshot>,
        onLeave: @escaping @Sendable () async -> Void = {}
    ) {
        self.box = box
        storedStream = stream
        self.onLeave = onLeave
    }

    /// Release this join only: its stream finishes, and the room is left when
    /// no other join holds it. Calling it again does nothing. Every
    /// `presence` call makes its own join, so a caller that joins again after
    /// `.rejected` without leaving holds two.
    /// `leavePresence(room:)` releases the room by name, whoever joined it.
    public func leave() async {
        await onLeave()
    }

    /// The latest snapshot without waiting.
    public var current: PresenceSnapshot {
        box.value
    }

    /// Every snapshot from here on; finishes when the room is left or the
    /// client becomes terminal. Single-consumer.
    public var stream: AsyncStream<PresenceSnapshot> {
        storedStream
    }
}

/// One presence listener's delivery target, held by the room entry and
/// written from the actor (the presence sibling of `SubscriptionSink`).
struct PresenceSink: Sendable {
    let id = UUID()
    let box: LatestPresenceBox
    let continuation: AsyncStream<PresenceSnapshot>.Continuation

    func deliver(_ snapshot: PresenceSnapshot) {
        box.store(snapshot)
        continuation.yield(snapshot)
    }

    /// Yield `error` on the stream without replacing the latest snapshot.
    func report(_ error: RtDbError) {
        continuation.yield(.rejected(error))
    }

    func finish() {
        continuation.finish()
    }
}

extension RtDbClient {
    /// One presence room, shared by every caller that joined it (rust
    /// `PresenceRoomState`): the latest join/update `state` (so a reconnect
    /// replays with the freshest value), the latest snapshot for late-joiner
    /// seeding, and the live handles' sinks. Rooms are unique per client —
    /// one connection joins a room once.
    struct PresenceRoom {
        let room: String
        var state: JSONValue?
        /// When `state` runs out (scheduler milliseconds), if set with a ttl.
        var expiresAt: UInt64?
        var latest: PresenceSnapshot
        var sinks: [PresenceSink]
        /// The last applied `presenceDelta`'s per-room `seq` (nil until the
        /// first delta after a snapshot — snapshots carry no `seq`). A delta
        /// whose `seq` is not `lastSeq + 1` means a frame was missed: the
        /// fold resets the room's member view and re-sends the join frame to
        /// force a fresh full snapshot rather than applying a delta to a
        /// stale baseline.
        var lastSeq: UInt64?
        /// The joins (by sink id) not yet released through their handles.
        var claims: Set<UUID> = []
        /// A `presenceErr` came before any snapshot. The join may still have
        /// been accepted, so the room can be left but is not replayed.
        var refused = false
    }

    /// Join presence room `room`, optionally with initial `state` — the Swift
    /// mirror of rust's `presence`. The first `presenceSnapshot` (the server
    /// sends one on join listing current members) resolves `.pending` →
    /// `.members`. Multiple joins to the same room share ONE wire membership
    /// (dedup by room name); each call returns a fresh handle seeded with the
    /// room's current snapshot. While disconnected the join is registered and
    /// replayed on the next successful auth — the same gate as `subscribe`.
    /// Stopping the returned handle's stream stops listening but does NOT
    /// leave the room; call `leavePresence(room:)` for that, mirroring the TS
    /// client where the returned unsubscribe only removes the listener. A
    /// `state` that cannot be encoded (a non-finite number), or a join over
    /// the 64 KiB frame limit, is not joined: the returned handle is
    /// `.rejected` and its stream finishes. Joining a room whose join may have
    /// been refused sends a new join that the earlier handles share; without
    /// `state` it keeps the published one. The server cuts the room name an
    /// error echoes to its cap, so a join refused for an oversize name is
    /// rejected on this room, by its start.
    public func presence(room: String, state: JSONValue? = nil) async -> PresenceHandle {
        let (stream, continuation) = AsyncStream<PresenceSnapshot>.makeStream(
            of: PresenceSnapshot.self, bufferingPolicy: .bufferingNewest(16)
        )
        let sink = PresenceSink(box: LatestPresenceBox(.pending), continuation: continuation)
        // A room name must fit the leave frame too, which is longer than the join.
        if let error = Self.presenceRefusal(.presence(room: room, state: state))
            ?? Self.presenceRefusal(.leavePresence(room: room)) {
            sink.deliver(.rejected(error))
            sink.finish()
            return PresenceHandle(box: sink.box, stream: stream)
        }
        continuation.onTermination = { [weak self] _ in
            Task { await self?.dropPresenceListener(room: room, sinkId: sink.id) }
        }
        var seeded: PresenceSnapshot = .pending
        let isNew = presenceRooms[room] == nil
        let rejoin = restartRefusedRoom(room)
        if var entry = presenceRooms[room] {
            // Refresh the cached join state so a reconnect replays with the
            // latest value (mirrors the TS client's joinedRooms.set on join).
            if let state {
                entry.state = state
                entry.expiresAt = nil
            }
            seeded = entry.latest
            entry.sinks.append(sink)
            entry.claims.insert(sink.id)
            presenceRooms[room] = entry
        } else {
            presenceRooms[room] = PresenceRoom(
                room: room, state: state, latest: .pending, sinks: [sink], lastSeq: nil, claims: [sink.id]
            )
            presenceOrder.append(room)
        }
        // Join frame, deduped per session (rust's Cmd::PresenceJoin arm): a
        // join racing the session-start replay must not double-send, and a
        // replay that already joined skips. Best-effort — a failed send means
        // the session is dying; the entry stays registered and the next
        // session's replay covers it.
        if !sentPresenceRooms.contains(room) {
            if let transport = liveTransport() {
                sentPresenceRooms.insert(room)
                await sendReservedJoin(room: room, on: transport)
            } else if isNew || rejoin {
                queueRegistration(Self.roomKey(room))
            }
        } else if rejoin {
            // The room stays marked as sent, so a leave made while this join
            // waits still goes out, behind it.
            await sendJoin(room: room)
        }
        // Watch-channel parity: a late joiner's `current` (and stream) start
        // at the room's LATEST snapshot — never re-deliver `.pending`.
        if case .pending = seeded {} else {
            sink.deliver(seeded)
        }
        return PresenceHandle(box: sink.box, stream: stream) { [weak self] in
            await self?.releasePresenceClaim(room: room, sinkId: sink.id)
        }
    }

    /// Clear a refusal mark ahead of a new join, which earlier claims share.
    private func restartRefusedRoom(_ room: String) -> Bool {
        guard var entry = presenceRooms[room], entry.refused else { return false }
        entry.refused = false
        entry.latest = .pending
        presenceRooms[room] = entry
        for sink in entry.sinks {
            sink.deliver(.pending)
        }
        return true
    }

    private func releasePresenceClaim(room: String, sinkId: UUID) async {
        guard var entry = presenceRooms[room] else { return }
        let claimed = entry.claims.remove(sinkId) != nil
        for sink in entry.sinks where sink.id == sinkId {
            sink.finish()
        }
        entry.sinks.removeAll { $0.id == sinkId }
        presenceRooms[room] = entry
        if claimed, entry.claims.isEmpty {
            await leavePresence(room: room)
        }
    }

    /// Broadcast updated `state` for this connection in `room` — the server
    /// fans out a fresh `presenceSnapshot` to every member. Also updates the
    /// cached join state so a reconnect re-joins with the latest value.
    /// No-op if this client has not joined `room` (mirrors the live server,
    /// which would not relay an update from a non-member).
    ///
    /// `ttlMs` (ENH-015 presence-ttl) tells the server to clear this
    /// connection's `state` to null `ttlMs` after the last refresh (the
    /// member stays in the room); nil means no expiry. Pass a value for a
    /// heartbeat-style refresh, nil for a plain update. While disconnected
    /// the frame is not sent — the cached state above rides the next join
    /// replay, which re-joins with the freshest value. A `state` that cannot
    /// be encoded, or whose frame is over 64 KiB, is dropped, keeping the
    /// previous one; the handles' streams yield `.rejected` and `current` is
    /// unchanged. A `ttlMs` of zero is refused the same way before anything is
    /// cached, as the server refuses it on every call, and the cached state and
    /// its expiry stay as they were.
    public func updatePresence(room: String, state: JSONValue, ttlMs: UInt64? = nil) async {
        guard var entry = presenceRooms[room] else { return }
        let update = ClientMessage.presenceState(room: room, state: state, ttlMs: ttlMs)
        // Both are reported without replacing `latest`: the membership still
        // stands, and deltas fold only onto a `.members` view.
        let refused: RtDbError? =
            ttlMs == 0
                ? RtDbError(code: .badRequest, message: "ttl must be positive")
                : Self.presenceRefusal(update)
        if let error = refused {
            for sink in entry.sinks {
                sink.report(error)
            }
            return
        }
        entry.state = state
        // Clamped so the sum cannot overflow.
        entry.expiresAt = ttlMs.map { scheduler.now() + min($0, 1 << 53) }
        presenceRooms[room] = entry
        // Relay only while joined on this session (rust's Cmd::PresenceUpdate
        // arm checks `sent_rooms`).
        if sentPresenceRooms.contains(room) {
            await sendControl("presenceState", update)
        }
    }

    /// Leave presence room `room`: drops the local membership (finishing
    /// every handle's stream — rust drops the room's watch sender) so the
    /// next reconnect does not replay the join, and sends
    /// `{type:"leavePresence"}` if this session had joined the room. Local
    /// state is cleared regardless of auth state, so a buffered pre-auth
    /// join does not replay after the caller has already left.
    public func leavePresence(room: String) async {
        if let entry = presenceRooms.removeValue(forKey: room) {
            for sink in entry.sinks {
                sink.finish()
            }
        }
        presenceOrder.removeAll { $0 == room }
        confirmedPresenceRooms.remove(room)
        // Only send leavePresence if this room was joined on this session
        // (rust's Cmd::PresenceLeave arm): a leave issued while disconnected
        // must not fire on the next session — the room was never joined there.
        if sentPresenceRooms.remove(room) != nil {
            await sendControl("leavePresence", .leavePresence(room: room))
        }
    }

    /// Checked before a state is cached: a refused one that reaches the
    /// replay reads as a dead socket on every session.
    private static func presenceRefusal(_ message: ClientMessage) -> RtDbError? {
        do {
            try checkedFrame(message)
            return nil
        } catch {
            return error as? RtDbError
        }
    }

    /// One handle's stream terminated: remove only that listener (rust: a
    /// dropped watch receiver). The room membership itself survives.
    private func dropPresenceListener(room: String, sinkId: UUID) {
        guard var entry = presenceRooms[room] else { return }
        entry.sinks.removeAll { $0.id == sinkId }
        presenceRooms[room] = entry
    }

    /// Re-send a room's stored join frame after a detected `presenceDelta`
    /// seq gap: the server treats `presence` as an idempotent re-join that
    /// resets the connection's caught-up flag, so the next broadcast is a
    /// full `presenceSnapshot` the fold can resync from. Best-effort,
    /// mirroring the join path — a failed send means the session is dying
    /// and the next session's replay covers it.
    func resendPresenceJoin(room: String) async {
        // A leave may have landed before this task ran, and a join sent after
        // it leaves a ghost member. No suspension between check and send.
        guard sentPresenceRooms.contains(room) else { return }
        await sendJoin(room: room)
    }

    // A join frame carries no ttl, so a cached state that has one is joined
    // as null and set again: losing the second frame leaves null, not a stuck
    // state.

    /// The join of a room, from its cached state.
    private func joinFrame(room: String) -> ClientMessage? {
        guard var entry = presenceRooms[room] else { return nil }
        guard let expiresAt = entry.expiresAt else {
            return .presence(room: room, state: entry.state)
        }
        if expiresAt <= scheduler.now() {
            entry.state = nil
            entry.expiresAt = nil
            presenceRooms[room] = entry
        }
        return .presence(room: room, state: nil)
    }

    /// A queued ttl state has waited for the window, so its time left is read
    /// as it goes out. One that ran out still goes, as null: the server holds
    /// the state from before it. nil when the room is gone.
    func retimed(_ message: ClientMessage) -> ClientMessage? {
        guard case let .presenceState(room, _, ttlMs) = message, ttlMs != nil else { return message }
        guard let entry = presenceRooms[room] else { return nil }
        if let live = ttlFrame(room: room) { return live }
        let state = entry.expiresAt == nil ? entry.state ?? .null : .null
        return .presenceState(room: room, state: state, ttlMs: nil)
    }

    /// What follows a join: the cached state with the time it has left.
    private func ttlFrame(room: String) -> ClientMessage? {
        let now = scheduler.now()
        guard let entry = presenceRooms[room], let expiresAt = entry.expiresAt,
              let state = entry.state, expiresAt > now
        else { return nil }
        return .presenceState(room: room, state: state, ttlMs: expiresAt - now)
    }

    /// `sendJoin` for a join whose slot `liveTransport` already took.
    private func sendReservedJoin(room: String, on transport: CountedTransport) async {
        guard let join = joinFrame(room: room) else { return }
        // Only a join built from a state with a ttl owes a second frame.
        let owed = presenceRooms[room]?.expiresAt != nil
        await sendReservedBestEffort("presence", join, on: transport)
        if owed { await sendTtl(room: room) }
    }

    private func sendJoin(room: String) async {
        guard let join = joinFrame(room: room) else { return }
        let owed = presenceRooms[room]?.expiresAt != nil
        await sendControl("presence", join)
        if owed { await sendTtl(room: room) }
    }

    private func sendTtl(room: String) async {
        guard sentPresenceRooms.contains(room), let update = ttlFrame(room: room) else { return }
        await sendControl("presenceState", update)
    }

    /// The next joined room, in join order, without a join frame on this
    /// session (the server lost this connection's presence on disconnect), with
    /// its latest cached state; it is marked sent.
    func nextPresenceFrame() -> ClientMessage? {
        for room in presenceOrder {
            guard presenceRooms[room]?.refused == false,
                  sentPresenceRooms.insert(room).inserted
            else { continue }
            let join = joinFrame(room: room)
            if let update = ttlFrame(room: room) {
                // Order 0 puts it next, behind the join.
                deferredFrames.insert((0, update), at: 0)
            }
            return join
        }
        return nil
    }

    /// Route a `presenceSnapshot`/`presenceDelta`/`presenceErr` frame to its
    /// room's sinks.
    func onPresence(_ message: ServerMessage) {
        switch message {
        case let .presenceSnapshot(room, members):
            // Per-room fan-out (rust PresenceSnapshot arm): anyone holding a
            // handle for this room observes the new member list. A snapshot
            // for a room this client has not joined is dropped, exactly like
            // the by_id guard on queryUpdate. A snapshot carries no `seq`, so
            // it also re-arms the delta stream: the next delta may arrive at
            // any seq.
            guard var presenceRoom = presenceRooms[room] else { return }
            presenceRoom.latest = .members(members)
            presenceRoom.refused = false
            presenceRoom.lastSeq = nil
            presenceRooms[room] = presenceRoom
            confirmedPresenceRooms.insert(room)
            for sink in presenceRoom.sinks {
                sink.deliver(.members(members))
            }
        case let .presenceDelta(room, seq, joined, left, stateChanged):
            applyPresenceDelta(
                room: room, seq: seq, joined: joined, left: left, stateChanged: stateChanged
            )
        case let .presenceErr(echoed, error):
            for room in presenceErrRooms(echoed, error) {
                guard let presenceRoom = presenceRooms[room] else { continue }
                // After the join a refusal concerns one frame: replacing `latest`
                // would stop the delta fold, which only applies to `.members`.
                if confirmedPresenceRooms.contains(room) {
                    for sink in presenceRoom.sinks {
                        sink.report(error)
                    }
                } else {
                    refusePresenceRoom(presenceRoom, error)
                }
            }
        default:
            preconditionFailure("onPresence called with a non-presence message")
        }
    }

    /// The rooms a `presenceErr` that echoes `echoed` answers. The server cuts
    /// an oversize room name to its cap, so a join refused for its name is
    /// echoed under a shorter one. A frame for a room that is not joined, or a
    /// name refusal for one that is, answers every joined room without a
    /// snapshot on this session whose name is longer and starts with the echo;
    /// with none, it answers the room it names. Every other frame answers only
    /// that room.
    private func presenceErrRooms(_ echoed: String, _ error: RtDbError) -> [String] {
        let named = presenceRooms[echoed] != nil
        let nameRefusal = error.code == .badRequest && error.message == "invalid room name"
        if !echoed.isEmpty, !named || nameRefusal {
            let echo = Array(echoed.utf8)
            let longer = presenceOrder.filter { room in
                guard presenceRooms[room] != nil, !confirmedPresenceRooms.contains(room) else {
                    return false
                }
                return room.utf8.count > echo.count && room.utf8.starts(with: echo)
            }
            if !longer.isEmpty {
                return longer
            }
        }
        return named ? [echoed] : []
    }

    /// The error may answer the join (presence not enabled) or an update sent
    /// behind it, so a later snapshot clears the mark.
    private func refusePresenceRoom(_ presenceRoom: PresenceRoom, _ error: RtDbError) {
        var refused = presenceRoom
        refused.refused = true
        refused.latest = .rejected(error)
        presenceRooms[presenceRoom.room] = refused
        for sink in refused.sinks {
            sink.deliver(.rejected(error))
        }
    }

    /// Fold one `presenceDelta` into its room's last known member list and
    /// re-publish the full list — the handle API stays "you get the member
    /// list"; deltas are a transport detail. No baseline yet (a pre-snapshot
    /// delta) or an unjoined room: ignored. A `seq` gap resets the view to
    /// `.pending` (a state every consumer already handles from join) and
    /// re-sends the join frame — the server's idempotent join resets the
    /// connection's caught-up flag, so the next broadcast is a full snapshot
    /// to resync from; applying a delta to a stale baseline would corrupt
    /// the member list. Stale duplicates (`seq` ≤ last) are already
    /// reflected and dropped.
    private func applyPresenceDelta(
        room: String, seq: UInt64, joined: [PresenceMember], left: [String],
        stateChanged: [PresenceMember]
    ) {
        guard var presenceRoom = presenceRooms[room], case var .members(members) = presenceRoom.latest else { return }
        if let last = presenceRoom.lastSeq {
            if seq <= last {
                return
            }
            if seq > last + 1 {
                presenceRoom.latest = .pending
                presenceRoom.lastSeq = nil
                presenceRooms[room] = presenceRoom
                for sink in presenceRoom.sinks {
                    sink.deliver(.pending)
                }
                Task { await self.resendPresenceJoin(room: room) }
                return
            }
        }
        for member in joined {
            members.removeAll { $0.connectionId == member.connectionId }
            members.append(member)
        }
        for id in left {
            members.removeAll { $0.connectionId == id }
        }
        for member in stateChanged {
            members.removeAll { $0.connectionId == member.connectionId }
            members.append(member)
        }
        presenceRoom.latest = .members(members)
        presenceRoom.lastSeq = seq
        presenceRooms[room] = presenceRoom
        for sink in presenceRoom.sinks {
            sink.deliver(.members(members))
        }
    }
}
