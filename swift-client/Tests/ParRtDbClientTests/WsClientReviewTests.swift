import Foundation
@testable import ParRtDbClient
import Testing

/// A server rejection and the code the refused call must carry.
struct RefusalCase: Sendable {
    let frame: String?
    let close: UInt16
    let expected: ErrorCode
}

extension WsClientTests {
    @Test(.timeLimit(.minutes(1)), arguments: [
        RefusalCase(frame: "FORBIDDEN", close: 4401, expected: .forbidden),
        RefusalCase(frame: nil, close: 4401, expected: .unauthorized),
        RefusalCase(frame: nil, close: 4000, expected: .internal)
    ])
    func refusedSentCallNamesTheRejectionCode(row: RefusalCase) async throws {
        let harness = try await connectedClient()
        let txn = try MutationBuilder().delete("t", "a").build()
        let call = Task { try await harness.client.mutate(txn) }
        try await waitUntil("mutate frame") {
            await frames(ofType: "mutate", in: harness.fake.sent).isEmpty == false
        }
        if let frame = row.frame {
            await harness.fake.release(#"{"type":"authErr","error":{"code":"\#(frame)","message":"no"}}"#)
        }
        await harness.fake.enqueueClose(row.close)
        do {
            _ = try await call.value
            Issue.record("the refused call should throw")
        } catch let error as RtDbError {
            #expect(error.code == row.expected)
        }
        await harness.client.close()
    }

    @Test(.timeLimit(.minutes(1)), arguments: [true, false])
    func optimisticSecondOverlayAddsToTheFirst(endByError: Bool) async throws {
        let (harness, sub) = try await optimisticHarness()
        var tasks: [Task<Void, Never>] = []
        for num in 2 ... 3 {
            let txn = try MutationBuilder().insert("t", ["n": .int(Int64(num))]).build()
            tasks.append(Task { _ = try? await harness.client.mutate(txn) })
            try await waitUntil("overlay \(num)") {
                if case let .value(docs) = sub.current {
                    return docs.map(\.num) == Array(1 ... num)
                }
                return false
            }
        }
        await harness.fake.release(
            endByError
                ? #"{"type":"mutateErr","mutId":"mut-1","error":{"code":"INTERNAL","message":"boom"}}"#
                : #"{"type":"queryUpdate","queryId":"sub-1","result":[{"_id":"a","n":1}]}"#
        )
        try await waitUntil("server value") { sub.current == .value([Task14Doc(id: "a", num: 1)]) }
        await harness.client.close()
        for task in tasks {
            await task.value
        }
    }

    /// The presence frames a re-join sends `wait` ms after a state update.
    private func rejoinFrames(ttlMs: UInt64?, wait: UInt64, gap: Bool) async throws -> [String] {
        let harness = try await connectedClient()
        _ = await harness.client.presence(room: "r", state: .string("start"))
        await harness.fake.release(#"{"type":"presenceSnapshot","room":"r","members":[]}"#)
        await harness.client.updatePresence(room: "r", state: .string("typing"), ttlMs: ttlMs)
        try await waitUntil("state frame") {
            await frames(ofType: "presenceState", in: harness.fake.sent).count == 1
        }
        let before = await harness.fake.sent.count
        harness.scheduler.advance(wait)
        if gap {
            for seq in [1, 3] {
                await harness.fake.release(
                    #"{"type":"presenceDelta","room":"r","seq":\#(seq),"joined":[],"left":[],"stateChanged":[]}"#
                )
            }
        } else {
            await harness.fake.enqueueClose(1001)
            // The state turns .reconnecting before the backoff sleep parks.
            try await waitUntil("backoff") { harness.scheduler.parkedSleeps.contains { $0 <= 1000 } }
            harness.scheduler.advance(1000)
            try await waitUntil("redial") {
                await frames(ofType: "auth", in: harness.fake.sent).count == 2
            }
            await harness.fake.release(authOkFrame)
        }
        try await waitUntil("re-join") {
            await harness.fake.sent.dropFirst(before).contains { $0.contains(#""type":"presence""#) }
        }
        // Leaving drops a state frame that is still queued, so wait for it first.
        if let ttlMs, ttlMs > wait {
            try await waitUntil("state again") {
                await harness.fake.sent.dropFirst(before).contains { $0.contains(#""type":"presenceState""#) }
            }
        }
        // A later frame marks the end of the re-join.
        await harness.client.leavePresence(room: "r")
        try await waitUntil("leave") {
            await frames(ofType: "leavePresence", in: harness.fake.sent).isEmpty == false
        }
        let sent = await harness.fake.sent.dropFirst(before)
            .filter { $0.contains(#""type":"presence"#) }
        await harness.client.close()
        return Array(sent)
    }

    @Test(.timeLimit(.minutes(1)), arguments: [true, false])
    func rejoinKeepsWhatIsLeftOfATtl(gap: Bool) async throws {
        let sent = try await rejoinFrames(ttlMs: 600_000, wait: 4000, gap: gap)
        #expect(sent.count == 2)
        #expect(sent.first?.contains("typing") == false)
        #expect(sent.last?.contains(#""type":"presenceState""#) == true)
        #expect(sent.last?.contains("typing") == true)
    }

    @Test(.timeLimit(.minutes(1)))
    func aStateThatRanOutWhileQueuedGoesAsNull() async throws {
        var config = RtDbClientConfig()
        config.heartbeatMs = 0
        let harness = try await connectedClient(config: config)
        _ = await harness.client.presence(room: "r", state: .string("start"))
        // The auth and join frames hold two slots; the subscribes take the rest.
        var subscriptions: [Subscription<[JSONValue]>] = []
        for number in 1 ..< replayFramesPerWindow - 1 {
            try await subscriptions.append(harness.client.subscribe(TableQuery("t\(number)").build()))
        }
        await harness.client.updatePresence(room: "r", state: .string("typing"), ttlMs: 2000)
        #expect(await frames(ofType: "presenceState", in: harness.fake.sent).isEmpty)
        try await waitUntil("the window wait") { harness.scheduler.parkedSleeps.contains(replayWindowMs) }
        harness.scheduler.advance(replayWindowMs)
        try await waitUntil("the state") {
            await frames(ofType: "presenceState", in: harness.fake.sent).isEmpty == false
        }
        let sent = await harness.fake.sent.filter { $0.contains(#""type":"presenceState""#) }
        #expect(sent.count == 1)
        #expect(sent.first?.contains(#""state":null"#) == true)
        #expect(sent.first?.contains("ttlMs") == false)
        await harness.client.close()
        _ = subscriptions // held until here, so that their slots stay taken
    }

    @Test(.timeLimit(.minutes(1)))
    func rejoinDropsAnExpiredStateAndKeepsOneWithoutTtl() async throws {
        let expired = try await rejoinFrames(ttlMs: 2000, wait: 4000, gap: false)
        #expect(expired.count == 1)
        #expect(expired.first?.contains("typing") == false)
        let kept = try await rejoinFrames(ttlMs: nil, wait: 4000, gap: false)
        #expect(kept.count == 1)
        #expect(kept.first?.contains("typing") == true)
    }
}
