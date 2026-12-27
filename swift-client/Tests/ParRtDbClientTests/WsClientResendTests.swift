import Foundation
@testable import ParRtDbClient
import Testing

// A send that fails may still have delivered its frame, so only a call the
// server can deduplicate may be sent again.

/// Records the first `marker` frame as delivered and then throws; a factory
/// hands the same instance to every session.
private actor DeliversThenFails: WebSocketTransport {
    private(set) var sent: [String] = []
    private var failed = false
    private let marker: String
    private let inner = FakeTransport()

    init(_ type: String) {
        marker = #""type":"\#(type)""#
    }

    var delivered: Int {
        sent.count { $0.contains(marker) }
    }

    func connect(to _: URL) async throws {}
    func send(_ text: String) async throws {
        sent.append(text)
        if !failed, text.contains(marker) {
            failed = true
            throw TransportCloseError(code: nil)
        }
    }

    func receive() async throws -> String {
        try await inner.receive()
    }

    func close(code _: UInt16) async {}
    func drop() async {
        await inner.enqueueClose(nil)
    }

    func release(_ frame: String) async {
        await inner.release(frame)
    }
}

extension WsClientTests {
    /// Issue `call` (before auth when `queued`), let its first send fail,
    /// reconnect, and return how often the frame was delivered and the error.
    private func failFirstSend(
        of type: String, queued: Bool,
        _ call: @escaping @Sendable (RtDbClient) async throws -> Void
    ) async throws -> (delivered: Int, error: RtDbError?) {
        let transport = DeliversThenFails(type)
        let scheduler = ManualScheduler()
        var config = RtDbClientConfig()
        config.heartbeatMs = 0
        let client = RtDbClient(
            url: "ws://rtdb.test", db: "app", getToken: { "tok" }, config: config,
            transportFactory: { _ in transport }, scheduler: scheduler, random: { 0 }
        )
        let failure = ErrorBox()
        let run = { @Sendable in
            do {
                try await call(client)
            } catch {
                failure.set(error)
            }
        }
        var task: Task<Void, Never>?
        if queued {
            task = Task { await run() }
            // Not observable for every family; let the call register.
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        await client.connect()
        await transport.release(authOkFrame)
        // A queued call fails right after authOk, too briefly to poll for.
        if !queued {
            try await waitUntil("connected") { await client.status().state == .connected }
            task = Task { await run() }
        }
        try await waitUntil("first delivery") { await transport.delivered == 1 }
        // A failed replay send ends the session itself; a live one does not.
        if !queued {
            await transport.drop()
        }
        try await waitUntil("second session") {
            if await transport.sent.count(where: { $0.contains(#""type":"auth""#) }) == 2 {
                return true
            }
            scheduler.advance(250)
            return false
        }
        await transport.release(authOkFrame)
        try await Task.sleep(nanoseconds: 50_000_000)
        let delivered = await transport.delivered
        let error = failure.value as? RtDbError
        await client.close()
        await task?.value
        return (delivered, error)
    }

    @Test(.timeLimit(.minutes(1)), arguments: [false, true])
    func keylessCallsAreNotResentAfterAFailedSend(queued: Bool) async throws {
        let txn = try insertTxn(.int(1))
        let lost = RtDbError(code: .internal, message: "connection closed before acknowledgment")

        let mutation = try await failFirstSend(of: "mutate", queued: queued) { _ = try await $0.mutate(txn) }
        #expect(mutation.delivered == 1)
        #expect(mutation.error == lost)

        let schedule = try await failFirstSend(of: "schedule", queued: queued) {
            _ = try await $0.schedule(txn, when: .afterMs(ms: 1))
        }
        #expect(schedule.delivered == 1)
        #expect(schedule.error == lost)

        let workflow = try await failFirstSend(of: "signalWorkflow", queued: queued) {
            try await $0.signalWorkflow("w", name: "go")
        }
        #expect(workflow.delivered == 1)
        #expect(workflow.error == lost)
    }

    @Test(.timeLimit(.minutes(1)), arguments: [false, true])
    func keyedMutationIsStillResentAfterAFailedSend(queued: Bool) async throws {
        let txn = try insertTxn(.int(1))
        let outcome = try await failFirstSend(of: "mutate", queued: queued) {
            _ = try await $0.mutate(txn, idempotencyKey: "k")
        }
        #expect(outcome.delivered == 2)
        #expect(outcome.error == nil)
    }
}
