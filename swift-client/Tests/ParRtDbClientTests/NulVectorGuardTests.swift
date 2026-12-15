import Foundation
@testable import ParRtDbClient
import Testing

// RT-012 guard tests — the NUL (U+0000) and float4-range vector gates,
// mirroring the six wire-corpus cases (error-nul-*, error-vector-component-
// out-of-range): doc string, doc nested key, filter value, index eq value,
// search text, and a vector component beyond f32::MAX, plus the accept side
// (a component at 3.0e38 is fine).

private func makeClient() -> InMemoryRtDbClient {
    let clock = MonotonicMs(1_700_000_000_000)
    return InMemoryRtDbClient(options: InMemoryRtDbClientOptions(
        now: { clock.next() },
        random: { 0 }
    ))
}

/// The schema shared by the six corpus cases: a string field, an optional any
/// field, and an optional 3-dimensional vector field, with a btree and a
/// search index on the string.
private func makeSchema() throws -> SchemaDef {
    try SchemaBuilder()
        .table("d") {
            $0.field("s", .string)
                .field("e", .optional(.any))
                .field("v", .optional(.vector(3)))
                .index("by_s", on: ["s"])
                .searchIndex("fts", on: ["s"])
        }
        .build()
}

private func expectSchemaViolation(_ body: () throws -> Void) {
    do {
        try body()
        Issue.record("expected SCHEMA_VIOLATION")
    } catch let error as RtDbError {
        #expect(error.code == .schemaViolation, "got \(error.code): \(error.message)")
        #expect(error.message.contains("NUL"), "got: \(error.message)")
    } catch {
        Issue.record("unexpected error \(error)")
    }
}

private func expectBadRequestWithNUL(_ body: () throws -> Void) {
    do {
        try body()
        Issue.record("expected BAD_REQUEST")
    } catch let error as RtDbError {
        #expect(error.code == .badRequest, "got \(error.code): \(error.message)")
        #expect(error.message.contains("NUL"), "got: \(error.message)")
    } catch {
        Issue.record("unexpected error \(error)")
    }
}

struct NulVectorGuardTests {
    private func client() throws -> InMemoryRtDbClient {
        let db = makeClient()
        try db.pushSchema(makeSchema())
        return db
    }

    @Test func insertRejectsNULInDocString() throws {
        let db = try client()
        expectSchemaViolation {
            try db.mutate(Transaction(steps: [
                .insert(table: "d", doc: ["s": .string("a\u{0000}b")])
            ]))
        }
    }

    @Test func insertRejectsNULInNestedKey() throws {
        let db = try client()
        expectSchemaViolation {
            try db.mutate(Transaction(steps: [
                .insert(table: "d", doc: ["s": .string("ok"), "e": .object(["k\u{0000}": .int(1)])])
            ]))
        }
    }

    @Test func insertRejectsVectorComponentOutOfRange() throws {
        let db = try client()
        do {
            try db.mutate(Transaction(steps: [
                .insert(table: "d", doc: [
                    "s": .string("ok"),
                    "v": .array([.int(1), .int(2), .double(1e308)])
                ])
            ]))
            Issue.record("expected SCHEMA_VIOLATION")
        } catch let error as RtDbError {
            #expect(error.code == .schemaViolation, "got \(error.code): \(error.message)")
            #expect(error.message.contains("invalid value"), "got: \(error.message)")
        }
    }

    @Test func insertAcceptsVectorAt3e38() throws {
        let db = try client()
        let results = try db.mutate(Transaction(steps: [
            .insert(table: "d", doc: [
                "s": .string("ok"),
                "v": .array([.int(1), .int(2), .double(3.0e38)])
            ])
        ]))
        if case .insert = results[0] {
        } else {
            Issue.record("expected insert result")
        }
    }

    @Test func filterValueRejectsNUL() throws {
        let db = try client()
        expectBadRequestWithNUL {
            try db.query(Query(table: "d", filter: .eq(field: "s", value: .string("a\u{0000}"))))
        }
    }

    @Test func indexEqValueRejectsNUL() throws {
        let db = try client()
        expectBadRequestWithNUL {
            try db.query(Query(table: "d", index: "by_s", eq: [.string("\u{0000}")]))
        }
    }

    @Test func searchQueryTextRejectsNUL() throws {
        let db = try client()
        expectBadRequestWithNUL {
            try db.query(Query(table: "d", search: SearchQuery(index: "fts", query: "\u{0000}")))
        }
    }
}
