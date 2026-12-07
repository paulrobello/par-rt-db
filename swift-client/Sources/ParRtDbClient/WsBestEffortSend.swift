import Foundation
import os

private let wsLogger = Logger(subsystem: "ParRtDbClient", category: "ws")

extension RtDbClient {
    /// Sends a frame whose failure the caller cannot act on (heartbeat, ack,
    /// unsubscribe, presence relay): a failed send means the session is dying
    /// and the next session's replay covers it. The error is logged at debug
    /// level instead of surfacing, which keeps ordinary disconnect noise out of
    /// default logs.
    func sendBestEffort(
        _ kind: String,
        _ message: ClientMessage,
        on transport: any WebSocketTransport
    ) async {
        do {
            try await transport.send(Self.frame(message))
        } catch {
            let detail = String(describing: error)
            wsLogger.debug("best-effort \(kind, privacy: .public) send failed: \(detail, privacy: .public)")
        }
    }
}
