import Foundation
@testable import ParRtDbClient
import Testing

extension InMemoryTests {
    /// Client with the int64 `events` schema (ts int64 + by_ts), seeded with
    /// one row per decimal-string ts value.
    func int64EventsEngine(_ tsValues: [String]) throws -> InMemoryRtDbClient {
        let client = deterministicClient()
        try client.pushSchema(SchemaBuilder()
            .table("events") {
                $0.field("ts", .int64)
                    .field("kind", .string)
                    .index("by_ts", on: ["ts"])
            }
            .build())
        _ = try client.mutate(Transaction(steps: tsValues.enumerated().map { index, ts in
            .insert(table: "events", doc: ["ts": .string(ts), "kind": .string("k\(index)")])
        }))
        return client
    }

    /// RT-105: grouped keys over an int64 index column are decimal STRINGS on
    /// the wire (the server projects the group column through `::text`), in
    /// both the legacy `{key,value}` and wire-v2 `{keys,values}` shapes.
    @Test func aggregateInt64GroupKeysAreDecimalStrings() throws {
        let client = try int64EventsEngine(["7", "42", "9007199254740993"])
        let legacy = try client.query(Query(
            table: "events", index: "by_ts",
            aggregate: AggregateSpec(op: .count, groupBy: true)
        ))
        let expectedLegacy: JSONValue = .array([
            .object(["key": .string("7"), "value": .int(1)]),
            .object(["key": .string("42"), "value": .int(1)]),
            .object(["key": .string("9007199254740993"), "value": .int(1)])
        ])
        #expect(legacy == expectedLegacy)
        let wireV2 = try client.query(Query(
            table: "events", index: "by_ts",
            aggregate: AggregateSpec(
                aggregates: ["n": .count],
                groupBy: .fields(["ts"])
            )
        ))
        let expectedWireV2: JSONValue = .array([
            .object(["keys": .array([.string("7")]), "values": .object(["n": .int(1)])]),
            .object(["keys": .array([.string("42")]), "values": .object(["n": .int(1)])]),
            .object(["keys": .array([.string("9007199254740993")]), "values": .object(["n": .int(1)])])
        ])
        #expect(wireV2 == expectedWireV2)
    }
}
