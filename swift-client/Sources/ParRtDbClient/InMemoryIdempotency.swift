import Foundation

/// The value an idempotency key is bound to: the transaction's wire JSON with
/// integral doubles written as integers, so `1` and `1.0` compare equal
/// (server `idempotency_fingerprint`). `JSONValue` equality ignores key order.
func idempotencyFingerprint(_ txn: Transaction) throws -> JSONValue {
    let data = try JSONEncoder().encode(txn)
    return try canonicalizeNumbers(JSONDecoder().decode(JSONValue.self, from: data))
}

private func canonicalizeNumbers(_ value: JSONValue) -> JSONValue {
    switch value {
    case let .double(double)
        where double.rounded() == double && abs(double) < 9_007_199_254_740_992:
        .int(Int64(double))
    case let .array(items): .array(items.map(canonicalizeNumbers))
    case let .object(object): .object(object.mapValues(canonicalizeNumbers))
    default: value
    }
}
