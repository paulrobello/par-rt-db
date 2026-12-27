import Foundation

/// Replay budget: at most this many frames in any `replayWindowMs`. The server
/// closes a connection that sends more than 200 frames per 10 s
/// (`server/src/ws.rs` `RATE_LIMIT_MAX`); the difference leaves room for pings
/// and live frames. The window is a second longer than the server's so that a
/// first burst delayed on the network cannot overlap the next one there.
let replayFramesPerWindow = 150
let replayWindowMs: UInt64 = 11000

/// One session's transport, recording every frame sent through it so the
/// replay can pace itself. Only the replay waits; pings and live frames are
/// counted and go out at once.
/// @unchecked Sendable: `sentAt` is only touched while holding `lock`.
final class CountedTransport: WebSocketTransport, @unchecked Sendable {
    private let inner: any WebSocketTransport
    private let scheduler: any WScheduler
    private let lock = NSLock()
    private var sentAt: [UInt64] = []

    init(_ inner: any WebSocketTransport, scheduler: any WScheduler) {
        self.inner = inner
        self.scheduler = scheduler
    }

    /// Milliseconds until the window has room for another frame; 0 when it has.
    func replayDelay() -> UInt64 {
        let now = scheduler.now()
        return lock.withLock {
            trim(now)
            guard sentAt.count >= replayFramesPerWindow else { return 0 }
            return sentAt[sentAt.count - replayFramesPerWindow] + replayWindowMs - now
        }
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
        defer {
            let now = scheduler.now()
            lock.withLock {
                trim(now)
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
