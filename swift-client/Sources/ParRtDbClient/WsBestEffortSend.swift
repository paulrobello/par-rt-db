import Foundation
import os

private let wsLogger = Logger(subsystem: "ParRtDbClient", category: "ws")

extension RtDbClient {
    /// Send a frame about something this session already sent. During the
    /// replay it waits its turn there; a newer presence update or feed ack
    /// replaces the one still waiting.
    func sendControl(_ kind: String, _ message: ClientMessage) async {
        guard let transport = currentTransport, state == .connected else { return }
        guard replaying else {
            await sendBestEffort(kind, message, on: transport)
            return
        }
        switch message {
        case let .presenceState(room, _, _):
            deferredFrames.removeAll {
                if case let .presenceState(other, _, _) = $0 { other == room } else { false }
            }
        case let .feedAck(feedId, _):
            deferredFrames.removeAll {
                if case let .feedAck(other, _) = $0 { other == feedId } else { false }
            }
        default:
            break
        }
        deferredFrames.append(message)
    }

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
