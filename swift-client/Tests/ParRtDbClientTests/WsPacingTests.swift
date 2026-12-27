import Foundation
@testable import ParRtDbClient
import Testing

// Live frames share the replay's budget under the server's 200 frames per 10 s.
// The auth frame takes one of the 150 slots.

extension WsClientTests {
    /// A connected client whose window holds 149 subscribe frames and is full.
    private func fullWindow(
        heartbeatMs: UInt64 = 0
    ) async throws -> (Task14Harness, [Subscription<[JSONValue]>]) {
        var config = RtDbClientConfig()
        config.heartbeatMs = heartbeatMs
        let harness = try await connectedClient(config: config)
        var subscriptions: [Subscription<[JSONValue]>] = []
        for number in 1 ..< replayFramesPerWindow {
            try await subscriptions.append(harness.client.subscribe(TableQuery("t\(number)").build()))
        }
        return (harness, subscriptions)
    }

    private func count(_ type: String, _ harness: Task14Harness) async -> Int {
        await frames(ofType: type, in: harness.fake.sent).count
    }

    @Test(.timeLimit(.minutes(1)))
    func liveFramesWaitForTheWindowInCallOrderWhilePingsGoOut() async throws {
        let (harness, subscriptions) = try await fullWindow(heartbeatMs: 8000)
        let mutation = Task { try await harness.client.mutate(insertTxn(.int(1))) }
        try await waitUntil("the call to queue") { await harness.client.queuedMutationCountForTesting() == 1 }
        let later: Subscription<[JSONValue]> = try await harness.client.subscribe(TableQuery("later").build())
        #expect(await count("mutate", harness) == 0)
        #expect(await count("subscribe", harness) == replayFramesPerWindow - 1)

        harness.scheduler.advance(8000)
        try await waitUntil("a ping") { await count("ping", harness) == 1 }
        // inbound frames are still handled while calls wait
        await harness.fake.release(#"{"type":"queryUpdate","queryId":"sub-1","result":[]}"#)
        try await waitUntil("the update") { subscriptions[0].current == .value([]) }
        await harness.fake.release(#"{"type":"pong"}"#)

        harness.scheduler.advance(replayWindowMs - 8000)
        try await waitUntil("what waited") { await count("subscribe", harness) == replayFramesPerWindow }
        let sent = await harness.fake.sent
        let mutateAt = sent.firstIndex { $0.contains(#""type":"mutate""#) }
        let subscribeAt = sent.lastIndex { $0.contains(#""type":"subscribe""#) }
        #expect(mutateAt != nil && subscribeAt != nil && (mutateAt ?? 0) < (subscribeAt ?? 0))
        await harness.client.close()
        _ = await mutation.result
        _ = later
    }

    @Test(.timeLimit(.minutes(1)))
    func aCancelledWaitingCallIsNeverSentAndAReleaseStillArrives() async throws {
        let (harness, subscriptions) = try await fullWindow()
        let mutation = Task { try await harness.client.mutate(insertTxn(.int(1))) }
        try await waitUntil("the call to queue") { await harness.client.queuedMutationCountForTesting() == 1 }
        mutation.cancel()
        _ = await mutation.result
        #expect(await harness.client.queuedMutationCountForTesting() == 0)
        await subscriptions[0].cancel()
        #expect(await count("unsubscribe", harness) == 0)
        harness.scheduler.advance(replayWindowMs)
        try await waitUntil("the unsubscribe") { await count("unsubscribe", harness) == 1 }
        #expect(await count("mutate", harness) == 0)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func closeRejectsAWaitingCall() async throws {
        let (harness, subscriptions) = try await fullWindow()
        let mutation = Task { try await harness.client.mutate(insertTxn(.int(1))) }
        try await waitUntil("the call to queue") { await harness.client.queuedMutationCountForTesting() == 1 }
        await harness.client.close()
        await #expect(throws: RtDbError.self) { _ = try await mutation.value }
        #expect(await count("mutate", harness) == 0)
        _ = subscriptions
    }

    /// A call still waiting was never sent, so it rides the next session.
    @Test(.timeLimit(.minutes(1)))
    func aWaitingCallSurvivesADroppedConnectionUnsent() async throws {
        let (harness, subscriptions) = try await fullWindow()
        let mutation = Task { try await harness.client.mutate(insertTxn(.int(1))) }
        try await waitUntil("the call to queue") { await harness.client.queuedMutationCountForTesting() == 1 }
        await harness.fake.enqueueClose(nil)
        try await waitUntil("a backoff") { await harness.client.status().state == .reconnecting }
        #expect(await count("mutate", harness) == 0)
        try await waitUntil("the backoff sleep") { harness.scheduler.sleepRequests.contains { $0 < 1000 } }
        harness.scheduler.advance(1000)
        await harness.fake.release(authOkFrame)
        try await waitUntil("the new session") { await harness.client.status().state == .connected }
        harness.scheduler.advance(replayWindowMs)
        try await waitUntil("the call") { await count("mutate", harness) == 1 }
        await harness.client.close()
        _ = await mutation.result
        _ = subscriptions
    }

    // MARK: Presence claims

    private func presenceErr(_ code: String) -> String {
        #"{"type":"presenceErr","room":"doc:1","error":{"code":"\#(code)","message":"no"}}"#
    }

    @Test(.timeLimit(.minutes(1)))
    func anEarlyPresenceErrKeepsTheMembership() async throws {
        let harness = try await connectedClient()
        let handle = await harness.client.presence(room: "doc:1")
        await harness.fake.release(presenceErr("BAD_REQUEST"))
        try await waitUntil("the error") {
            if case .rejected = handle.current { true } else { false }
        }
        await harness.fake.release(#"{"type":"presenceSnapshot","room":"doc:1","members":[]}"#)
        try await waitUntil("the members") { handle.current == .members([]) }
        await handle.leave()
        #expect(await count("leavePresence", harness) == 1)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func aRefusedJoinDoesNotReleaseALaterOne() async throws {
        let harness = try await connectedClient()
        let refused = await harness.client.presence(room: "doc:1")
        await harness.fake.release(presenceErr("FORBIDDEN"))
        try await waitUntil("the error") {
            if case .rejected = refused.current { true } else { false }
        }
        let later = await harness.client.presence(room: "doc:1")
        #expect(await count("presence", harness) == 2)
        await refused.leave()
        #expect(await count("leavePresence", harness) == 0)
        let ended = Task { for await _ in refused.stream {} }
        await ended.value
        // a second holder keeps the room until it leaves too
        let second = await harness.client.presence(room: "doc:1")
        await later.leave()
        #expect(await count("leavePresence", harness) == 0)
        await second.leave()
        #expect(await count("leavePresence", harness) == 1)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func aRefusedRoomIsNotReplayedUntilJoinedAgain() async throws {
        let harness = try await connectedClient()
        let handle = await harness.client.presence(room: "doc:1")
        await harness.fake.release(presenceErr("FORBIDDEN"))
        try await waitUntil("the error") {
            if case .rejected = handle.current { true } else { false }
        }
        await harness.fake.enqueueClose(nil)
        try await waitUntil("the backoff sleep") { harness.scheduler.sleepRequests.contains { $0 < 1000 } }
        harness.scheduler.advance(1000)
        await harness.fake.release(authOkFrame)
        try await waitUntil("the new session") { await harness.client.status().state == .connected }
        try await Task.sleep(nanoseconds: 50_000_000)
        #expect(await count("presence", harness) == 1)
        _ = await harness.client.presence(room: "doc:1")
        try await waitUntil("a fresh join") { await count("presence", harness) == 2 }
        await harness.client.close()
    }
}

// MARK: A marked room joined again

extension WsClientTests {
    private func refuse(_ handle: PresenceHandle, _ harness: Task14Harness) async throws {
        await harness.fake
            .release(#"{"type":"presenceErr","room":"doc:1","error":{"code":"BAD_REQUEST","message":"no"}}"#)
        try await waitUntil("the error") {
            if case .rejected = handle.current { true } else { false }
        }
    }

    private func sentFrames(_ type: String, _ harness: Task14Harness) async -> [String] {
        await frames(ofType: type, in: harness.fake.sent)
    }

    @Test(.timeLimit(.minutes(1)), arguments: [true, false])
    func aRejoinKeepsEarlierClaims(earlierFirst: Bool) async throws {
        let harness = try await connectedClient()
        let earlier = await harness.client.presence(room: "doc:1")
        try await refuse(earlier, harness)
        let later = await harness.client.presence(room: "doc:1")
        #expect(earlier.current == .pending)
        await harness.fake.release(#"{"type":"presenceSnapshot","room":"doc:1","members":[]}"#)
        try await waitUntil("both") { earlier.current == .members([]) && later.current == .members([]) }
        let (first, last) = earlierFirst ? (earlier, later) : (later, earlier)
        await first.leave()
        await first.leave()
        #expect(await sentFrames("leavePresence", harness).isEmpty)
        await last.leave()
        await last.leave()
        #expect(await sentFrames("leavePresence", harness).count == 1)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func aRejoinWithoutStateKeepsThePublishedState() async throws {
        let harness = try await connectedClient()
        let handle = await harness.client.presence(room: "doc:1", state: .string("a"))
        try await refuse(handle, harness)
        _ = await harness.client.presence(room: "doc:1")
        #expect(await sentFrames("presence", harness).last?.contains(#""state":"a""#) == true)
        try await refuse(handle, harness)
        _ = await harness.client.presence(room: "doc:1", state: .string("b"))
        #expect(await sentFrames("presence", harness).last?.contains(#""state":"b""#) == true)
        await harness.client.close()
    }

    /// The first join reached the server, so the leave must go out although the
    /// second join is still waiting for the window.
    @Test(.timeLimit(.minutes(1)))
    func leavingWhileARejoinWaitsStillLeaves() async throws {
        let harness = try await connectedClient()
        let earlier = await harness.client.presence(room: "doc:1")
        var subscriptions: [Subscription<[JSONValue]>] = []
        for number in 1 ..< replayFramesPerWindow - 1 {
            try await subscriptions.append(harness.client.subscribe(TableQuery("t\(number)").build()))
        }
        try await refuse(earlier, harness)
        let later = await harness.client.presence(room: "doc:1")
        #expect(await sentFrames("presence", harness).count == 1)
        await later.leave()
        await earlier.leave()
        harness.scheduler.advance(replayWindowMs)
        try await waitUntil("the leave") { await sentFrames("leavePresence", harness).count == 1 }
        let sent = await harness.fake.sent
        let joinedAt = sent.lastIndex { $0.contains(#""type":"presence""#) }
        let leftAt = sent.lastIndex { $0.contains(#""type":"leavePresence""#) }
        #expect(joinedAt != nil && leftAt != nil && (joinedAt ?? 0) < (leftAt ?? 0))
        await harness.client.close()
        _ = subscriptions
    }
}
