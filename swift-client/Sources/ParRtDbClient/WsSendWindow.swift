import Foundation

/// Send budget: at most this many frames in any `replayWindowMs` before a frame
/// has to wait. The server closes a connection that sends more than 200 frames
/// per 10 s (`server/src/ws.rs` `RATE_LIMIT_MAX`). The window is a second longer
/// than the server's so that a first burst delayed on the network cannot overlap
/// the next one there.
let replayFramesPerWindow = 150
let replayWindowMs: UInt64 = 11000

/// One session's transport, counting every frame sent through it. A call takes
/// its slot with `reserve` before it sends; pings never wait, only count.
/// @unchecked Sendable: `sentAt` and `inFlight` are only touched while holding
/// `lock`.
final class CountedTransport: WebSocketTransport, @unchecked Sendable {
    private let inner: any WebSocketTransport
    private let scheduler: any WScheduler
    private let lock = NSLock()
    private var sentAt: [UInt64] = []
    private var inFlight = 0

    init(_ inner: any WebSocketTransport, scheduler: any WScheduler) {
        self.inner = inner
        self.scheduler = scheduler
    }

    /// Milliseconds until the window has room for another frame; 0 when it has.
    func replayDelay() -> UInt64 {
        let now = scheduler.now()
        return lock.withLock { delay(now) }
    }

    /// Take a slot for a frame that will go out through `sendReserved`; false
    /// when the window is full.
    func reserve() -> Bool {
        let now = scheduler.now()
        return lock.withLock {
            guard delay(now) == 0 else { return false }
            inFlight += 1
            return true
        }
    }

    /// Call with `lock` held.
    private func delay(_ now: UInt64) -> UInt64 {
        trim(now)
        let oldest = sentAt.count + inFlight - replayFramesPerWindow
        guard oldest >= 0 else { return 0 }
        guard oldest < sentAt.count else { return replayWindowMs }
        return sentAt[oldest] + replayWindowMs - now
    }

    /// Forget frames older than the window. A wall clock stepped backwards
    /// must not hold the window shut for longer than one window. Call with
    /// `lock` held.
    private func trim(_ now: UInt64) {
        sentAt = sentAt.map { min($0, now) }.filter { now - $0 < replayWindowMs }
    }

    func connect(to url: URL) async throws {
        try await inner.connect(to: url)
    }

    func send(_ text: String) async throws {
        lock.withLock { inFlight += 1 }
        try await sendReserved(text)
    }

    /// Stamped when the send ends, so a slow one holds its slot for longer.
    func sendReserved(_ text: String) async throws {
        defer {
            let now = scheduler.now()
            lock.withLock {
                trim(now)
                inFlight -= 1
                sentAt.append(now)
            }
        }
        try await inner.send(text)
    }

    func receive() async throws -> String {
        try await inner.receive()
    }

    func close(code: UInt16) async {
        await inner.close(code: code)
    }
}

// MARK: - Waiting frames

extension RtDbClient {
    /// The session's transport with a slot taken, for a frame that may go out
    /// now; nil when it has to queue. A full window starts the drain, which
    /// sends what is queued, in call order, as slots free up.
    func liveTransport() -> CountedTransport? {
        guard let transport = currentTransport, state == .connected, !replaying else { return nil }
        guard transport.reserve() else {
            startDrain(on: transport)
            return nil
        }
        return transport
    }

    /// The queued registration or control frame made before `call`, the oldest
    /// first; nil when none is. What predates the session has no order and goes
    /// first.
    func nextSessionFrame(before call: UInt64) -> ClientMessage? {
        let subscription = subscriptionOrder.lazy
            .compactMap { self.subscriptionsByKey[$0]?.queryId }
            .first { !self.sentQueryIds.contains($0) }
        let room = presenceOrder.first(where: isUnsentRoom)
        let feed = feedStates.keys.filter { !sentFeedIds.contains($0) }
            .min { order($0) < order($1) }
        let candidates: [(UInt64, () -> ClientMessage?)] = [
            subscription.map { id in (order(id), { self.nextSubscribeFrame() }) },
            room.map { name in (order(Self.roomKey(name)), { self.nextPresenceFrame() }) },
            feed.map { id in (order(id), { self.nextFeedFrame(id) }) },
            deferredFrames.first.map { head in (head.order, {
                // A ttl state that ran out while it waited is skipped.
                self.retimed(self.deferredFrames.removeFirst().message) ?? self.nextSessionFrame(before: call)
            }) }
        ].compactMap(\.self)
        guard let oldest = candidates.min(by: { $0.0 < $1.0 }), oldest.0 < call else { return nil }
        return oldest.1()
    }

    func isUnsentRoom(_ room: String) -> Bool {
        !sentPresenceRooms.contains(room) && presenceRooms[room]?.refused == false
    }

    private func order(_ key: String) -> UInt64 {
        frameOrder[key] ?? 0
    }

    static func roomKey(_ room: String) -> String {
        "room " + room
    }

    /// Remember where a registration that has to wait stands in call order.
    func queueRegistration(_ key: String) {
        callOrder += 1
        frameOrder[key] = callOrder
    }
}
