import Foundation
@testable import ParRtDbClient
import Testing

// RT-014 guard tests — distinct over an int64 index projects the decimal-
// string wire convention ordered lexicographically (corpus
// `distinct-int64-string-convention`), and a number-field sum/avg whose
// double result overflows is badRequest "value out of range" (the server's
// Postgres 22003 mapping; corpus `error-aggregate-avg-number-overflow`).

private func makeClient() -> InMemoryRtDbClient {
    let clock = MonotonicMs(1_700_000_000_000)
    return InMemoryRtDbClient(options: InMemoryRtDbClientOptions(
        now: { clock.next() },
        random: { 0 }
    ))
}

private func makeEventsSchema() -> SchemaDef {
    SchemaBuilder()
        .table("events") {
            $0.field("ts", .int64)
                .field("kind", .string)
                .index("by_ts", on: ["ts"])
        }
        .build()
}

private func makeItemsSchema() -> SchemaDef {
    SchemaBuilder()
        .table("items") {
            $0.field("title", .string)
                .field("n", .number)
                .index("by_n", on: ["n"])
        }
        .build()
}

private func expectOutOfRange(_ body: () throws -> Void) {
    do {
        try body()
        Issue.record("expected BAD_REQUEST 'value out of range'")
    } catch let error as RtDbError {
        #expect(error.code == .badRequest, "got \(error.code): \(error.message)")
        #expect(error.message.contains("out of range"), "got: \(error.message)")
    } catch {
        Issue.record("unexpected error \(error)")
    }
}

struct RT014TerminalGuardTests {
    /// Mirrors corpus `distinct-int64-string-convention`: distinct over an
    /// int64 index returns decimal strings, ordered lexicographically (the
    /// server's ORDER BY runs over the jsonb string projection). The 3/20
    /// pair separates the lexicographic domain from int64-numeric
    /// ("20" < "3" as strings).
    @Test func int64DistinctIsDecimalStringsOrderedLexicographically() throws {
        let client = makeClient()
        try client.pushSchema(makeEventsSchema())
        _ = try client.mutate(Transaction(steps: [
            .insert(table: "events", doc: ["ts": .string("1"), "kind": .string("a")]),
            .insert(table: "events", doc: ["ts": .string("9223372036854775807"), "kind": .string("b")]),
            .insert(table: "events", doc: ["ts": .string("1"), "kind": .string("dup")]),
            .insert(table: "events", doc: ["ts": .string("3"), "kind": .string("c")]),
            .insert(table: "events", doc: ["ts": .string("20"), "kind": .string("d")]),
            .insert(table: "events", doc: ["ts": .string("9007199254740993"), "kind": .string("e")])
        ]))
        #expect(
            try client.query(Query(table: "events", index: "by_ts", distinct: true))
                == .array([
                    .string("1"), .string("20"), .string("3"),
                    .string("9007199254740993"), .string("9223372036854775807")
                ])
        )
    }

    /// Positive guard: distinct over a NUMBER (not int64) index still
    /// returns bare numbers.
    @Test func distinctOverNumberFieldStaysNumbers() throws {
        let client = makeClient()
        try client.pushSchema(makeItemsSchema())
        _ = try client.mutate(Transaction(steps: [
            .insert(table: "items", doc: ["title": .string("a"), "n": .int(3)]),
            .insert(table: "items", doc: ["title": .string("b"), "n": .int(1)]),
            .insert(table: "items", doc: ["title": .string("c"), "n": .int(2)])
        ]))
        #expect(
            try client.query(Query(table: "items", index: "by_n", distinct: true))
                == .array([.int(1), .int(2), .int(3)])
        )
    }

    /// Mirrors corpus `error-aggregate-avg-number-overflow`: a number-field
    /// sum/avg whose mathematical result is not a finite double is the
    /// server's Postgres 22003 mapping — badRequest "value out of range".
    /// max/min are unaffected.
    @Test func aggregateNumberOverflowIsOutOfRange() throws {
        let client = makeClient()
        try client.pushSchema(makeItemsSchema())
        _ = try client.mutate(Transaction(steps: [
            .insert(table: "items", doc: ["title": .string("a"), "n": .double(1e300)]),
            .insert(table: "items", doc: ["title": .string("b"), "n": .double(1e308)]),
            .insert(table: "items", doc: ["title": .string("c"), "n": .double(1e308)])
        ]))
        expectOutOfRange {
            _ = try client.query(
                Query(table: "items", index: "by_n", aggregate: AggregateSpec(op: .sum))
            )
        }
        expectOutOfRange {
            _ = try client.query(
                Query(table: "items", index: "by_n", aggregate: AggregateSpec(op: .avg))
            )
        }
        let max = try client.query(
            Query(table: "items", index: "by_n", aggregate: AggregateSpec(op: .max))
        )
        #expect(max.doubleValue == 1e308)
    }
}
