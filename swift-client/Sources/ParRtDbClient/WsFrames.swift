import Foundation

/// The server's inbound frame cap (`server/src/ws.rs` `MAX_FRAME_BYTES`). A
/// larger frame closes the socket, and a replayed one would close every session
/// after it (rust `check_frame_size`).
let maxFrameBytes = 64 * 1024

extension RtDbClient {
    static func frame(_ message: ClientMessage) throws -> String {
        let data = try JSONEncoder().encode(message)
        guard let text = String(data: data, encoding: .utf8) else {
            throw RtDbError(code: .internal, message: "encoded frame is not UTF-8")
        }
        return text
    }

    /// The encoded frame, or `.badRequest` when it cannot be encoded or the
    /// server would not accept it. Callers check before registering or
    /// queueing anything: either failure would repeat on every replay.
    @discardableResult
    static func checkedFrame(_ message: ClientMessage) throws -> String {
        let text: String
        do {
            text = try frame(message)
        } catch {
            throw RtDbError(code: .badRequest, message: "request cannot be encoded: \(error)")
        }
        guard text.utf8.count <= maxFrameBytes else {
            throw RtDbError(
                code: .badRequest,
                message: "frame too large: \(text.utf8.count) bytes exceeds the limit of \(maxFrameBytes)"
            )
        }
        return text
    }
}
