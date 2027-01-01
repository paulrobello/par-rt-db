import Foundation
@testable import ParRtDbClient
import Testing

/// A presence state that cannot be encoded (a non-finite number) is refused
/// locally: it never reaches the wire or the replay cache, and never reads as
/// a dead transport.
struct PresenceEncodingTests {
    private struct PollTimeout: Error { let what: String }

    private let authOkFrame = #"{"type":"authOk","user":{"kind":"machine","email":null,"name":null}}"#
    private let bad = JSONValue.object(["x": .double(.nan)])
    private let good = JSONValue.object(["mode": .string("good")])

    private struct Harness: Sendable {
        let fake: FakeTransport
        let scheduler: ManualScheduler
        let client: RtDbClient
    }

    private func makeHarness() -> Harness {
        let fake = FakeTransport()
        let scheduler = ManualScheduler()
        var config = RtDbClientConfig()
        config.heartbeatMs = 0
        let client = RtDbClient(
            url: "ws://rtdb.test", db: "app", getToken: { "tok" }, config: config,
            transportFactory: { _ in fake }, scheduler: scheduler, random: { 0.0 }
        )
        return Harness(fake: fake, scheduler: scheduler, client: client)
    }

    private func authenticate(_ harness: Harness) async throws {
        await harness.fake.release(authOkFrame)
        try await waitUntil("connected") { await harness.client.status().state == .connected }
    }

    private func connectedHarness() async throws -> Harness {
        let harness = makeHarness()
        await harness.client.connect()
        try await authenticate(harness)
        return harness
    }

    private func reconnect(_ harness: Harness) async throws {
        try await waitUntil("receive suspended") { await harness.fake.waiterCount == 1 }
        await harness.fake.enqueueClose(nil)
        try await redial(harness)
    }

    private func redial(_ harness: Harness) async throws {
        try await waitUntil("reconnecting") { await harness.client.status().state == .reconnecting }
        // The backoff sleep registers after the state flips, so keep advancing.
        try await waitUntil("second dial") {
            harness.scheduler.advance(250)
            return await harness.fake.connectedUrls.count == 2
        }
        try await authenticate(harness)
    }

    private func waitUntil(_ what: String, _ condition: @Sendable () async -> Bool) async throws {
        let deadline = Date().addingTimeInterval(5)
        while await !condition() {
            if Date() > deadline {
                throw PollTimeout(what: what)
            }
            try await Task.sleep(nanoseconds: 5_000_000)
        }
    }

    private func frames(_ type: String, _ harness: Harness) async -> [String] {
        await harness.fake.sent.filter { $0.contains(#""type":"\#(type)""#) }
    }

    private func isRejected(_ snapshot: PresenceSnapshot) -> Bool {
        if case let .rejected(error) = snapshot {
            return error.code == .badRequest
        }
        return false
    }

    private func snapshotFrame(_ cids: [String]) -> String {
        let list = cids.map { #"{"connectionId":"\#($0)","user":{"kind":"machine"},"state":{}}"# }
        return #"{"type":"presenceSnapshot","room":"r","members":[\#(list.joined(separator: ","))]}"#
    }

    private func members(_ cids: [String]) -> PresenceSnapshot {
        .members(cids.map {
            PresenceMember(connectionId: $0, user: AuthedUser(kind: .machine), state: .object([:]))
        })
    }

    private func deltaFrame(seq: Int, joined cid: String) -> String {
        let member = #"{"connectionId":"\#(cid)","user":{"kind":"machine"},"state":{}}"#
        return #"{"type":"presenceDelta","room":"r","seq":\#(seq),"joined":[\#(member)]}"#
    }

    @Test(.timeLimit(.minutes(1)))
    func unencodableJoinDoesNotBlockOtherRoomsReplay() async throws {
        let harness = makeHarness()
        let refused = await harness.client.presence(room: "bad", state: bad)
        _ = await harness.client.presence(room: "good", state: good)
        await harness.client.connect()
        try await authenticate(harness)
        try await waitUntil("good room replayed") {
            await frames("presence", harness).contains { $0.contains(#""room":"good""#) }
        }
        #expect(await frames("auth", harness).count == 1)
        #expect(await frames("presence", harness).count == 1)
        #expect(isRejected(refused.current))
        var seen: [PresenceSnapshot] = []
        for await snapshot in refused.stream {
            seen.append(snapshot)
        }
        #expect(seen.count == 1)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func unencodableSecondJoinLeavesTheRoomAlone() async throws {
        let harness = try await connectedHarness()
        let first = await harness.client.presence(room: "r", state: good)
        await harness.fake.release(snapshotFrame(["c1"]))
        try await waitUntil("snapshot") { first.current == members(["c1"]) }
        let second = await harness.client.presence(room: "r", state: bad)
        #expect(isRejected(second.current))
        #expect(first.current == members(["c1"]))
        try await reconnect(harness)
        try await waitUntil("replayed join") { await frames("presence", harness).count == 2 }
        #expect(await frames("presence", harness).last?.contains(#""mode":"good""#) == true)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func unencodableUpdateIsRejectedAndNotSent() async throws {
        let harness = try await connectedHarness()
        let handle = await harness.client.presence(room: "r", state: good)
        await harness.fake.release(snapshotFrame(["c1"]))
        var snapshots = handle.stream.makeAsyncIterator()
        try await waitUntil("snapshot") { handle.current == members(["c1"]) }
        let joined = await snapshots.next()
        #expect(joined == members(["c1"]))
        await harness.client.updatePresence(room: "r", state: bad)
        let refused = await snapshots.next()
        #expect(refused.map(isRejected) == true)
        #expect(handle.current == members(["c1"]))
        #expect(await frames("presenceState", harness).isEmpty)
        // The membership is unaffected: the next delta still folds.
        await harness.fake.release(deltaFrame(seq: 1, joined: "c2"))
        try await waitUntil("delta folds") { handle.current == members(["c1", "c2"]) }
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func unencodableUpdateKeepsTheLastGoodStateForReplay() async throws {
        let harness = try await connectedHarness()
        _ = await harness.client.presence(room: "r", state: good)
        await harness.client.updatePresence(room: "r", state: bad)
        try await reconnect(harness)
        try await waitUntil("replayed join") { await frames("presence", harness).count == 2 }
        #expect(await frames("presence", harness).last?.contains(#""mode":"good""#) == true)
        await harness.client.close()
    }

    /// The server refuses a ttl that is not positive on every call, and one
    /// that reached the cache would be replayed as a dropped state.
    @Test(.timeLimit(.minutes(1)))
    func zeroTtlUpdateIsRejectedAndNotSent() async throws {
        let harness = try await connectedHarness()
        let handle = await harness.client.presence(room: "r", state: good)
        await harness.fake.release(snapshotFrame(["c1"]))
        try await waitUntil("snapshot") { handle.current == members(["c1"]) }
        var snapshots = handle.stream.makeAsyncIterator()
        _ = await snapshots.next()
        let typing = JSONValue.object(["mode": .string("typing")])
        await harness.client.updatePresence(room: "r", state: typing, ttlMs: 5000)
        try await waitUntil("update sent") { await frames("presenceState", harness).count == 1 }
        await harness.client.updatePresence(
            room: "r", state: JSONValue.object(["mode": .string("stale")]), ttlMs: 0
        )
        guard case let .rejected(error)? = await snapshots.next() else {
            Issue.record("the refusal was not reported on the stream")
            return
        }
        #expect(error == RtDbError(code: .badRequest, message: "ttl must be positive"))
        #expect(handle.current == members(["c1"]))
        // Nothing was sent, and the cache is as it was: the re-join carries the
        // typing state with the time left of its ttl.
        try await reconnect(harness)
        try await waitUntil("replayed join") { await frames("presence", harness).count == 2 }
        let join = await frames("presence", harness).last
        #expect(join?.contains("mode") == false)
        try await waitUntil("replayed state") { await frames("presenceState", harness).count == 2 }
        let replayed = await frames("presenceState", harness)
        #expect(replayed.last?.contains(#""mode":"typing""#) == true)
        #expect(replayed.last?.contains("ttlMs") == true)
        #expect(replayed.contains { $0.contains("stale") } == false)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func unencodableUpdateDoesNotBreakTheGapResend() async throws {
        let harness = try await connectedHarness()
        let handle = await harness.client.presence(room: "r", state: good)
        await harness.fake.release(snapshotFrame(["c1"]))
        try await waitUntil("snapshot") { handle.current == members(["c1"]) }
        await harness.client.updatePresence(room: "r", state: bad)
        await harness.fake.release(snapshotFrame(["c1"]))
        await harness.fake.release(deltaFrame(seq: 1, joined: "c2"))
        await harness.fake.release(deltaFrame(seq: 3, joined: "c3"))
        try await waitUntil("re-join sent") { await frames("presence", harness).count == 2 }
        #expect(await frames("presence", harness).last?.contains(#""mode":"good""#) == true)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func failedPresenceReplaySendStillReconnects() async throws {
        let harness = makeHarness()
        _ = await harness.client.presence(room: "r", state: good)
        await harness.fake.failNextSend(containing: #""type":"presence""#)
        await harness.client.connect()
        await harness.fake.release(authOkFrame)
        try await redial(harness)
        try await waitUntil("replayed on the new session") { await frames("presence", harness).count == 1 }
        await harness.client.close()
    }
}
