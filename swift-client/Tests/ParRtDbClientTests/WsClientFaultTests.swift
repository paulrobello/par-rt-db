import Foundation
@testable import ParRtDbClient
import Testing

// Reconnect, refusal, ordering and pacing tests; the shared doubles and
// helpers live in WsClientTests.swift.

// MARK: - Backoff reset

extension WsClientTests {
    /// Complete the handshake for session number `session`, hold it up for
    /// `uptimeMs`, drop it, and return the backoff that follows.
    private func dropSession(
        _ session: Int, after uptimeMs: UInt64,
        client: RtDbClient, fake: FakeTransport, scheduler: ManualScheduler
    ) async throws -> UInt64 {
        try await waitUntil("auth frame \(session)") {
            await frames(ofType: "auth", in: fake.sent).count == session
        }
        await fake.release(authOkFrame)
        try await waitUntil("connected \(session)") { await client.status().state == .connected }
        scheduler.advance(uptimeMs)
        let before = scheduler.sleepRequests.count
        await fake.enqueueClose(nil)
        try await waitUntil("backoff \(session)") { scheduler.sleepRequests.count > before }
        let backoff = try #require(scheduler.sleepRequests.last)
        try await waitUntil("redial \(session)") {
            if await frames(ofType: "auth", in: fake.sent).count > session {
                return true
            }
            scheduler.advance(backoff)
            return false
        }
        return backoff
    }

    @Test(.timeLimit(.minutes(1)))
    func backoffResetsOnlyAfterAStableSession() async throws {
        let fake = FakeTransport()
        let scheduler = ManualScheduler()
        var config = RtDbClientConfig()
        config.heartbeatMs = 0
        let client = makeClient(fake: fake, scheduler: scheduler, config: config)
        await client.connect()
        var delays: [UInt64] = []
        for (index, uptime) in [UInt64(0), 0, 0, 4999, 0, 5000].enumerated() {
            try await delays.append(dropSession(
                index + 1, after: uptime, client: client, fake: fake, scheduler: scheduler
            ))
        }
        #expect(delays == [250, 500, 1000, 2000, 4000, 250])
        await client.close()
    }
}

// MARK: - presenceErr after the join

extension WsClientTests {
    @Test(.timeLimit(.minutes(1)))
    func presenceErrAfterTheSnapshotKeepsTheMemberList() async throws {
        let harness = try await connectedClient()
        let handle = await harness.client.presence(room: "doc:1")
        var snapshots = handle.stream.makeAsyncIterator()
        try await waitUntil("presence frame") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 1
        }
        let user = #"{"kind":"machine","email":null,"name":null}"#
        await harness.fake.release(
            #"{"type":"presenceSnapshot","room":"doc:1","members":[{"connectionId":"a","user":\#(user),"state":null}]}"#
        )
        await harness.fake.release(
            #"{"type":"presenceErr","room":"doc:1","error":{"code":"RATE_LIMITED","message":"slow down"}}"#
        )
        let first = await snapshots.next()
        guard case .members? = first else {
            Issue.record("expected the snapshot first, got \(String(describing: first))")
            return
        }
        let refused = await snapshots.next()
        #expect(refused == .rejected(RtDbError(code: .rateLimited, message: "slow down")))
        guard case .members = handle.current else {
            Issue.record("the error replaced the member list: \(handle.current)")
            return
        }
        await harness.fake.release(
            #"{"type":"presenceDelta","room":"doc:1","seq":1,"#
                + #""joined":[{"connectionId":"b","user":\#(user),"state":null}],"#
                + #""left":[],"stateChanged":[]}"#
        )
        try await waitUntil("folded delta") {
            if case let .members(members) = handle.current {
                return members.map(\.connectionId) == ["a", "b"]
            }
            return false
        }
        await harness.client.close()
    }

    /// The previous session's member list must not make a refused re-join
    /// look like an error on an established membership.
    @Test(.timeLimit(.minutes(1)))
    func presenceErrOnARejoinReplacesTheStaleMemberList() async throws {
        let harness = try await connectedClient()
        let handle = await harness.client.presence(room: "doc:1")
        try await waitUntil("presence frame") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 1
        }
        await harness.fake.release(#"{"type":"presenceSnapshot","room":"doc:1","members":[]}"#)
        try await waitUntil("snapshot") { handle.current == .members([]) }
        await harness.fake.enqueueClose(nil)
        try await waitUntil("redial") {
            if await frames(ofType: "auth", in: harness.fake.sent).count == 2 {
                return true
            }
            harness.scheduler.advance(250)
            return false
        }
        await harness.fake.release(authOkFrame)
        try await waitUntil("rejoin frame") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 2
        }
        await harness.fake.release(
            #"{"type":"presenceErr","room":"doc:1","error":{"code":"FORBIDDEN","message":"presence not enabled"}}"#
        )
        let expected = RtDbError(code: .forbidden, message: "presence not enabled")
        try await waitUntil("rejected snapshot") { handle.current == .rejected(expected) }
        await harness.client.close()
    }

    /// The server cuts the room name a `presenceErr` echoes to its cap, so a
    /// join refused for an oversize name is echoed under a shorter one.
    @Test(.timeLimit(.minutes(1)))
    func presenceErrWithACutRoomNameRejectsTheLongerJoin() async throws {
        let harness = try await connectedClient()
        let echo = String(repeating: "r", count: 256)
        let oversize = String(repeating: "r", count: 300)
        // The shorter room joins first, so routing by exact name would reject it instead.
        let control = await harness.client.presence(room: echo)
        var controlSnapshots = control.stream.makeAsyncIterator()
        let handle = await harness.client.presence(room: oversize)
        _ = await harness.client.presence(room: "after")
        try await waitUntil("join frames") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 3
        }
        await harness.fake.release(
            #"{"type":"presenceErr","room":"\#(echo)","error":{"code":"BAD_REQUEST","message":"invalid room name"}}"#
        )
        let expected = RtDbError(code: .badRequest, message: "invalid room name")
        try await waitUntil("rejected snapshot") { handle.current == .rejected(expected) }
        if case .rejected = control.current {
            Issue.record("the shorter room was rejected too")
        }
        // The shorter room keeps its listeners: its snapshot still reaches them.
        await harness.fake.release(#"{"type":"presenceSnapshot","room":"\#(echo)","members":[]}"#)
        let controlList = await controlSnapshots.next()
        #expect(controlList == .members([]))
        await harness.fake.enqueueClose(nil)
        try await waitUntil("redial") {
            if await frames(ofType: "auth", in: harness.fake.sent).count == 2 {
                return true
            }
            harness.scheduler.advance(250)
            return false
        }
        await harness.fake.release(authOkFrame)
        // The refused room is not replayed: the shorter room is, and the last
        // room joined marks the end of the replay.
        try await waitUntil("replayed joins") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 5
        }
        let replayed = await frames(ofType: "presence", in: harness.fake.sent).suffix(2)
        #expect(replayed.first?.contains("room\":\"\(echo)\"") == true)
        #expect(replayed.last?.contains("room\":\"after\"") == true)
        await harness.client.close()
    }
}

// MARK: - Oversize frames

extension WsClientTests {
    private var oversizeText: String {
        String(repeating: "x", count: 70000)
    }

    /// Run `call`, expecting it to fail promptly instead of waiting for a reply.
    private func refusal(_ call: @escaping @Sendable () async throws -> Void) async throws -> RtDbError? {
        let failure = ErrorBox()
        let task = Task {
            do {
                try await call()
            } catch {
                failure.set(error)
            }
        }
        try await waitUntil("the call to be refused") { failure.value != nil }
        task.cancel()
        return failure.value as? RtDbError
    }

    @Test(.timeLimit(.minutes(1)))
    func oversizeCallsAreRefusedBeforeSendingOrQueueing() async throws {
        let harness = try await connectedClient()
        let client = harness.client
        let big = try insertTxn(.string(oversizeText))
        #expect(try await refusal { _ = try await client.mutate(big) }?.code == .badRequest)
        #expect(try await refusal { _ = try await client.schedule(big, when: .afterMs(ms: 1)) }?.code == .badRequest)
        let text = oversizeText
        #expect(try await refusal { try await client.signalWorkflow("w", name: text) }?.code == .badRequest)
        #expect(await frames(ofType: "mutate", in: harness.fake.sent).isEmpty)
        #expect(await frames(ofType: "schedule", in: harness.fake.sent).isEmpty)
        #expect(await frames(ofType: "signalWorkflow", in: harness.fake.sent).isEmpty)
        await client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func oversizeMutationNeverEntersTheOfflineQueue() async throws {
        var config = RtDbClientConfig()
        config.offlineQueue = true
        config.heartbeatMs = 0
        let client = makeClient(fake: FakeTransport(), scheduler: ManualScheduler(), config: config)
        let big = try insertTxn(.string(oversizeText))
        #expect(try await refusal { _ = try await client.mutate(big) }?.code == .badRequest)
        #expect(await client.getOfflineQueueStatus().depth == 0)
        await client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func oversizeSubscribePresenceAndFeedAreRefusedLocally() async throws {
        let harness = try await connectedClient()
        let client = harness.client
        let text = oversizeText
        let query = try TableQuery(text).build()
        #expect(try await refusal {
            _ = try await client.subscribe(query, as: [JSONValue].self)
        }?.code == .badRequest)

        let handle = await client.presence(room: "doc:1", state: .string(text))
        guard case let .rejected(error) = handle.current else {
            Issue.record("oversize join was not rejected: \(handle.current)")
            return
        }
        #expect(error.code == .badRequest)

        let feed = await client.watchChanges(tables: [text])
        #expect(try await refusal { for try await _ in feed {} }?.code == .badRequest)

        #expect(await frames(ofType: "subscribe", in: harness.fake.sent).isEmpty)
        #expect(await frames(ofType: "presence", in: harness.fake.sent).isEmpty)
        #expect(await frames(ofType: "feedSubscribe", in: harness.fake.sent).isEmpty)
        #expect(await client.subscriptionsByKey.isEmpty)
        #expect(await client.presenceRooms.isEmpty)
        #expect(await client.feedStates.isEmpty)
        await client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func oversizeAuthFrameIsTerminalWithoutDialing() async throws {
        let fake = FakeTransport()
        let text = oversizeText
        let client = makeClient(fake: fake, scheduler: ManualScheduler(), getToken: { text })
        await client.connect()
        try await waitUntil("closed") { await client.status().state == .closed }
        #expect(await fake.sent.isEmpty)
        #expect(await fake.connectedUrls.isEmpty)
    }
}

// MARK: - Call order during the post-auth replay

/// Suspends the first send of a `marker` frame until `open()`; every other
/// send goes straight through.
private actor FirstSendGate: WebSocketTransport {
    private(set) var sent: [String] = []
    private(set) var blocked = false
    private var gate: CheckedContinuation<Void, Never>?
    private let marker: String
    private let inner = FakeTransport()

    init(_ type: String) {
        marker = #""type":"\#(type)""#
    }

    func connect(to _: URL) async throws {}
    func send(_ text: String) async throws {
        if !blocked, text.contains(marker) {
            blocked = true
            await withCheckedContinuation { gate = $0 }
        }
        sent.append(text)
    }

    func receive() async throws -> String {
        try await inner.receive()
    }

    func close(code _: UInt16) async {}
    func open() {
        gate?.resume()
        gate = nil
    }

    func release(_ frame: String) async {
        await inner.release(frame)
    }
}

extension WsClientTests {
    private func gatedClient(_ transport: FirstSendGate) -> RtDbClient {
        var config = RtDbClientConfig()
        config.heartbeatMs = 0
        return RtDbClient(
            url: "ws://rtdb.test", db: "app", getToken: { "tok" }, config: config,
            transportFactory: { _ in transport }, scheduler: ManualScheduler(), random: { 0 }
        )
    }

    @Test(.timeLimit(.minutes(1)))
    func mutationMadeDuringTheFlushDoesNotOvertakeQueuedOnes() async throws {
        let transport = FirstSendGate("mutate")
        let client = gatedClient(transport)
        let txn = try insertTxn(.int(1))
        var calls: [Task<[StepResult], Error>] = []
        for number in 1 ... 3 {
            calls.append(Task { try await client.mutate(txn, idempotencyKey: "k\(number)") })
            try await waitUntil("queued \(number)") {
                await client.queuedMutationCountForTesting() == number
            }
        }
        await client.connect()
        await transport.release(authOkFrame)
        try await waitUntil("first send blocked") { await transport.blocked }
        calls.append(Task { try await client.mutate(txn, idempotencyKey: "k4") })
        // Give the late call every chance to reach the wire while the first
        // send is still suspended.
        try await Task.sleep(nanoseconds: 50_000_000)
        await transport.open()
        try await waitUntil("four mutations") { await frames(ofType: "mutate", in: transport.sent).count == 4 }
        let keys = await frames(ofType: "mutate", in: transport.sent).map { frame in
            (1 ... 4).first { frame.contains(#""idempotencyKey":"k\#($0)""#) } ?? 0
        }
        #expect(keys == [1, 2, 3, 4])
        await client.close()
        for call in calls {
            _ = await call.result
        }
    }

    /// The replay must keep going until every queue is empty, including one it
    /// had already passed.
    @Test(.timeLimit(.minutes(1)))
    func mutationMadeWhileSchedulesFlushIsStillSent() async throws {
        let transport = FirstSendGate("schedule")
        let client = gatedClient(transport)
        let txn = try insertTxn(.int(1))
        let schedule = Task { try await client.schedule(txn, when: .afterMs(ms: 1)) }
        await client.connect()
        await transport.release(authOkFrame)
        try await waitUntil("schedule blocked") { await transport.blocked }
        let mutation = Task { try await client.mutate(txn) }
        try await Task.sleep(nanoseconds: 50_000_000)
        await transport.open()
        try await waitUntil("mutation sent") { await frames(ofType: "mutate", in: transport.sent).count == 1 }
        await client.close()
        _ = await schedule.result
        _ = await mutation.result
    }
}

// MARK: - Replay pacing

extension WsClientTests {
    /// A client holding `count` subscriptions that has just authenticated.
    private func replayingClient(
        count: Int, heartbeatMs: UInt64
    ) async throws -> (Task14Harness, [Subscription<[JSONValue]>]) {
        let fake = FakeTransport()
        let scheduler = ManualScheduler()
        var config = RtDbClientConfig()
        config.heartbeatMs = heartbeatMs
        let client = makeClient(fake: fake, scheduler: scheduler, config: config)
        var subscriptions: [Subscription<[JSONValue]>] = []
        for number in 1 ... count {
            try await subscriptions.append(client.subscribe(TableQuery("t\(number)").build()))
        }
        await client.connect()
        await fake.release(authOkFrame)
        return (Task14Harness(fake: fake, client: client, scheduler: scheduler), subscriptions)
    }

    /// The server closes the socket on the 201st frame in 10 s. The auth frame
    /// takes one of the client's 150 slots.
    @Test(.timeLimit(.minutes(1)))
    func replayIsPacedBelowTheServerRateLimit() async throws {
        let (harness, subscriptions) = try await replayingClient(count: 250, heartbeatMs: 0)
        try await waitUntil("a pace wait") { harness.scheduler.sleepRequests.contains(replayWindowMs) }
        #expect(await frames(ofType: "subscribe", in: harness.fake.sent).count == replayFramesPerWindow - 1)
        harness.scheduler.advance(replayWindowMs - 1)
        try await Task.sleep(nanoseconds: 20_000_000)
        #expect(await frames(ofType: "subscribe", in: harness.fake.sent).count == replayFramesPerWindow - 1)
        harness.scheduler.advance(1)
        try await waitUntil("every subscription") {
            await frames(ofType: "subscribe", in: harness.fake.sent).count == 250
        }
        #expect(await Set(frames(ofType: "subscribe", in: harness.fake.sent)).count == 250)
        #expect(await harness.client.status().state == .connected)
        await harness.client.close()
        _ = subscriptions
    }

    @Test(.timeLimit(.minutes(1)))
    func heartbeatAndCancelsKeepWorkingDuringAPaceWait() async throws {
        let (harness, subscriptions) = try await replayingClient(count: 200, heartbeatMs: 8000)
        try await waitUntil("a pace wait and a heartbeat sleep") {
            let sleeps = harness.scheduler.sleepRequests
            return sleeps.contains(replayWindowMs) && sleeps.contains(8000)
        }
        harness.scheduler.advance(8000)
        try await waitUntil("ping") { await frames(ofType: "ping", in: harness.fake.sent).count == 1 }
        // Not yet on the wire: neither the subscribe nor an unsubscribe goes out.
        await subscriptions[199].cancel()
        await harness.fake.release(#"{"type":"pong"}"#)
        harness.scheduler.advance(replayWindowMs - 8000)
        try await waitUntil("the rest of the replay") {
            await frames(ofType: "subscribe", in: harness.fake.sent).count == 199
        }
        #expect(await frames(ofType: "unsubscribe", in: harness.fake.sent).isEmpty)
        await harness.client.close()
    }

    /// Calls about state the replay has already sent wait their turn in it.
    @Test(.timeLimit(.minutes(1)))
    func liveCallsMadeDuringAPaceWaitGoOutAfterIt() async throws {
        let (harness, subscriptions) = try await replayingClient(count: 200, heartbeatMs: 0)
        try await waitUntil("a pace wait") { harness.scheduler.sleepRequests.contains(replayWindowMs) }
        await subscriptions[0].cancel()
        let late = try await harness.client.subscribe(TableQuery("late").build(), as: [JSONValue].self)
        #expect(await frames(ofType: "unsubscribe", in: harness.fake.sent).isEmpty)
        harness.scheduler.advance(replayWindowMs)
        // 200 from before the connect plus the late one.
        try await waitUntil("the deferred calls") {
            let sent = await harness.fake.sent
            return frames(ofType: "subscribe", in: sent).count == 201
                && frames(ofType: "unsubscribe", in: sent).count == 1
        }
        await harness.client.close()
        _ = late
    }
}

// MARK: - Presence resync and refused updates

extension WsClientTests {
    /// The gap resync runs in its own task, so a leave can land before it.
    @Test(.timeLimit(.minutes(1)))
    func presenceResyncAfterALeaveDoesNotRejoin() async throws {
        let harness = try await connectedClient()
        _ = await harness.client.presence(room: "doc:1")
        try await waitUntil("presence frame") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 1
        }
        await harness.client.leavePresence(room: "doc:1")
        await harness.client.resendPresenceJoin(room: "doc:1")
        #expect(await frames(ofType: "presence", in: harness.fake.sent).count == 1)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func refusedPresenceUpdateKeepsTheMemberList() async throws {
        let harness = try await connectedClient()
        let handle = await harness.client.presence(room: "doc:1")
        var snapshots = handle.stream.makeAsyncIterator()
        try await waitUntil("presence frame") {
            await frames(ofType: "presence", in: harness.fake.sent).count == 1
        }
        await harness.fake.release(#"{"type":"presenceSnapshot","room":"doc:1","members":[]}"#)
        let first = await snapshots.next()
        #expect(first == .members([]))
        await harness.client.updatePresence(room: "doc:1", state: .string(oversizeText))
        guard case let .rejected(error)? = await snapshots.next() else {
            Issue.record("the refusal was not reported on the stream")
            return
        }
        #expect(error.code == .badRequest)
        #expect(handle.current == .members([]))
        await harness.client.close()
    }
}

// MARK: - Transient subscribeErr

extension WsClientTests {
    private func retryingClient() async throws -> Task14Harness {
        let fake = FakeTransport()
        let scheduler = ManualScheduler()
        var config = RtDbClientConfig()
        config.heartbeatMs = 0
        let client = makeClient(fake: fake, scheduler: scheduler, config: config)
        await client.connect()
        await fake.release(authOkFrame)
        try await waitUntil("connected") { await client.status().state == .connected }
        return Task14Harness(fake: fake, client: client, scheduler: scheduler)
    }

    private func refuse(_ queryId: String, _ code: String, on fake: FakeTransport) async {
        await fake.release(
            #"{"type":"subscribeErr","queryId":"\#(queryId)","error":{"code":"\#(code)","message":"x"}}"#
        )
    }

    @Test(.timeLimit(.minutes(1)))
    func transientSubscribeErrIsRetried() async throws {
        let harness = try await retryingClient()
        let sub = try await harness.client.subscribe(
            TableQuery("t").collect().build(), as: [Task14Doc].self
        )
        try await waitUntil("subscribe frame") {
            await frames(ofType: "subscribe", in: harness.fake.sent).count == 1
        }
        for (index, code) in ["RATE_LIMITED", "INTERNAL", "OVERLOADED"].enumerated() {
            await refuse("sub-1", code, on: harness.fake)
            try await waitUntil("resend after \(code)") {
                if await frames(ofType: "subscribe", in: harness.fake.sent).count == index + 2 {
                    return true
                }
                harness.scheduler.advance(1000)
                return false
            }
        }
        #expect(sub.current == .pending)
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)))
    func cancelDuringTheBackoffStopsTheRetry() async throws {
        let harness = try await retryingClient()
        let sub = try await harness.client.subscribe(
            TableQuery("a").collect().build(), as: [Task14Doc].self
        )
        try await waitUntil("subscribe frame") {
            await frames(ofType: "subscribe", in: harness.fake.sent).count == 1
        }
        let sleeps = harness.scheduler.sleepRequests.count
        await refuse("sub-1", "RATE_LIMITED", on: harness.fake)
        try await waitUntil("backoff") { harness.scheduler.sleepRequests.count > sleeps }
        await sub.cancel()
        harness.scheduler.advance(60000)
        // A later frame marks that nothing else went out for the first shape.
        let marker = try await harness.client.subscribe(
            TableQuery("b").collect().build(), as: [Task14Doc].self
        )
        try await waitUntil("marker") {
            await frames(ofType: "subscribe", in: harness.fake.sent).count >= 2
        }
        #expect(await frames(ofType: "subscribe", in: harness.fake.sent).count == 2)
        await marker.cancel()
        await harness.client.close()
    }
}

// MARK: - Undecodable replies

extension WsClientTests {
    @Test(.timeLimit(.minutes(1)))
    func anUndecodableSubscribeErrEndsTheSubscription() async throws {
        // One unknown code, then one extra field.
        for error in [
            #"{"code":"BRAND_NEW_CODE","message":"why"}"#,
            #"{"code":"RATE_LIMITED","message":"why","newField":1},"newField":1"#
        ] {
            let harness = try await connectedClient()
            let sub = try await harness.client.subscribe(
                TableQuery("t").collect().build(), as: [Task14Doc].self
            )
            try await waitUntil("subscribe frame") {
                await frames(ofType: "subscribe", in: harness.fake.sent).count == 1
            }
            await harness.fake.release(#"{"type":"subscribeErr","queryId":"sub-1","error":\#(error)}"#)
            try await waitUntil("failed snapshot") {
                if case let .failed(failure) = sub.current { return failure.code == .internal }
                return false
            }
            await harness.client.close()
        }
    }
}

extension WsClientTests {
    @Test(.timeLimit(.minutes(1)))
    func anUndecodableReplyFailsItsPendingMutate() async throws {
        let harness = try await connectedClient()
        let txn = try MutationBuilder().insert("t", ["n": .int(1)]).build()
        let cases = [
            (
                #"{"type":"mutateOk","mutId":"mut-1","results":"none"}"#,
                "may have been applied"
            ),
            (
                #"{"type":"mutateErr","mutId":"mut-2","error":{"code":"BRAND_NEW_CODE","message":"why"}}"#,
                "BRAND_NEW_CODE: why"
            )
        ]
        for (index, (reply, expected)) in cases.enumerated() {
            let call = Task { try await harness.client.mutate(txn) }
            try await waitUntil("mutate frame \(index + 1)") {
                await frames(ofType: "mutate", in: harness.fake.sent).count == index + 1
            }
            await harness.fake.release(reply)
            do {
                _ = try await call.value
                Issue.record("an undecodable reply should fail the mutate call")
            } catch let error as RtDbError {
                #expect(error.code == .internal)
                #expect(error.message.contains(expected))
            }
        }
        await harness.client.close()
    }
}
