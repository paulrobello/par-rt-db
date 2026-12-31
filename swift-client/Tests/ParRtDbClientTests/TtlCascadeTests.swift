import Foundation
@testable import ParRtDbClient
import Testing

/// A restrict anywhere below an expired parent keeps the parent and every row
/// its cascade reached before it (server reaper.rs).
struct TtlCascadeTests {
    func schema() throws -> SchemaDef {
        try SchemaBuilder()
            .table("parent") {
                $0.field("at", .number).index("by_at", on: ["at"]).ttl("at")
            }
            .table("aItems") {
                $0.field("parent", .id("parent").onDelete(.cascade)).index("by_parent", on: ["parent"])
            }
            .table("zLocks") {
                $0.field("parent", .optional(.id("parent").onDelete(.restrict)))
                    .field("item", .optional(.id("aItems").onDelete(.restrict)))
                    .index("by_parent", on: ["parent"])
                    .index("by_item", on: ["item"])
            }
            .build()
    }

    @Test
    func aRestrictedExpiryDeletesNothing() throws {
        let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
        try client.pushSchema(schema())
        func insert(_ table: String, _ doc: [String: JSONValue]) throws -> String {
            guard case let .insert(id) = try client.mutate(Transaction(steps: [.insert(table: table, doc: doc)]))[0]
            else { throw RtDbError(code: .internal, message: "expected an insert result") }
            return id
        }
        func count(_ table: String) throws -> Int {
            guard case let .array(rows) = try client.query(Query(table: table)) else { return -1 }
            return rows.count
        }
        let held = try insert("parent", ["at": .int(1)])
        _ = try insert("aItems", ["parent": .string(held)])
        _ = try insert("zLocks", ["parent": .string(held)])
        let deep = try insert("parent", ["at": .int(2)])
        let deepItem = try insert("aItems", ["parent": .string(deep)])
        _ = try insert("aItems", ["parent": .string(deep)])
        _ = try insert("zLocks", ["item": .string(deepItem)])
        let control = try insert("parent", ["at": .int(3)])
        _ = try insert("aItems", ["parent": .string(control)])

        #expect(try client.tick(nowMs: 2000) == 1)
        #expect(try count("parent") == 2)
        #expect(try count("aItems") == 3)
        #expect(try count("zLocks") == 2)
    }
}

extension TtlCascadeTests {
    @Test
    func anExpiredSoftDeletedRowIsCollected() throws {
        let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
        try client.pushSchema(
            SchemaBuilder()
                .table("docs") { $0.field("at", .number).index("by_at", on: ["at"]).ttl("at").softDelete() }
                .build()
        )
        guard case let .insert(id) = try client.mutate(Transaction(steps: [
            .insert(table: "docs", doc: ["at": .int(1)])
        ]))[0] else { throw RtDbError(code: .internal, message: "expected an insert result") }
        _ = try client.mutate(Transaction(steps: [.delete(table: "docs", id: id)]))
        #expect(try client.tick(nowMs: 2000) == 1)
    }
}

extension TtlCascadeTests {
    /// An over-budget cascade keeps what it removed and converges.
    @Test
    func anOversizeExpiryConverges() throws {
        let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
        try client.pushSchema(schema())
        guard case let .insert(parent) = try client.mutate(Transaction(steps: [
            .insert(table: "parent", doc: ["at": .int(5000)])
        ]))[0] else { throw RtDbError(code: .internal, message: "expected an insert result") }
        let total = InMemoryLimits.maxCascadeRows + 5
        for start in stride(from: 0, to: total, by: 500) {
            _ = try client.mutate(Transaction(steps: (start ..< min(start + 500, total)).map { _ in
                .insert(table: "aItems", doc: ["parent": .string(parent)])
            }))
        }
        _ = try client.mutate(Transaction(steps: [.patch(table: "parent", id: parent, fields: ["at": .int(1)])]))
        #expect(try client.tick(nowMs: 2000) == 0)
        #expect(try rows(client, "aItems") < total)
        #expect(try rows(client, "parent") == 1)
        #expect(try client.tick(nowMs: 2001) == 1)
        #expect(try rows(client, "aItems") == 0)
    }

    private func rows(_ client: InMemoryRtDbClient, _ table: String) throws -> Int {
        guard case let .array(rows) = try client.query(Query(table: table)) else { return -1 }
        return rows.count
    }
}

extension TtlCascadeTests {
    @Test
    func anInt64DefaultSaturatesAndExpires() throws {
        func client(_ duration: Int64) throws -> InMemoryRtDbClient {
            let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
            try client.pushSchema(
                SchemaBuilder()
                    .table("s") {
                        $0.field("at", .int64).index("by_at", on: ["at"]).ttl("at", defaultDurationMs: duration)
                    }
                    .build()
            )
            _ = try client.mutate(Transaction(steps: [.insert(table: "s", doc: [:])]))
            return client
        }
        #expect(try client(500).tick(nowMs: 2000) == 1)
        #expect(try client(Int64.max).tick(nowMs: 2000) == 0)
    }

    @Test
    func aHeldDeletedRowBlocksDroppingSoftDelete() throws {
        func schema(_ soft: Bool) throws -> SchemaDef {
            try SchemaBuilder()
                .table("s") { table in
                    let typed = table.field("n", .number)
                    return soft ? typed.softDelete() : typed
                }
                .build()
        }
        let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
        try client.pushSchema(schema(true))
        guard case let .insert(id) = try client.mutate(Transaction(steps: [
            .insert(table: "s", doc: ["n": .int(1)])
        ]))[0] else { throw RtDbError(code: .internal, message: "expected an insert result") }
        try client.pushSchema(schema(false))
        try client.pushSchema(schema(true))
        _ = try client.mutate(Transaction(steps: [.delete(table: "s", id: id)]))
        #expect(throws: RtDbError.self) { try client.pushSchema(schema(false)) }
    }
}

extension TtlCascadeTests {
    @Test
    func aHugeScheduleDelaySaturates() throws {
        let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
        try client.pushSchema(SchemaBuilder().table("s") { $0.field("n", .number) }.build())
        _ = try client.schedule(
            Transaction(steps: [.insert(table: "s", doc: ["n": .int(1)])]),
            when: .afterMs(ms: Int64.max)
        )
        _ = try client.tick(nowMs: 2000)
        guard case let .array(rows) = try client.query(Query(table: "s")) else {
            throw RtDbError(code: .internal, message: "expected rows")
        }
        #expect(rows.isEmpty)
        #expect(client.listSchedules().map(\.dueAt) == [Int64.max])
    }
}

extension TtlCascadeTests {
    /// The cascade walk keeps its stack on the heap: a chain under the row
    /// budget never overflows the thread stack.
    @Test
    func deletingTheRootOfALongChainRemovesEveryLevel() throws {
        let client = InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1000 }))
        try client.pushSchema(
            SchemaBuilder()
                .table("nodes") {
                    $0.field("parent", .optional(.id("nodes").onDelete(.cascade))).index("by_parent", on: ["parent"])
                }
                .build()
        )
        var ids: [String] = []
        let total = 9900
        for start in stride(from: 0, to: total, by: 500) {
            let results = try client.mutate(Transaction(steps: (start ..< min(start + 500, total)).map { _ in
                .insert(table: "nodes", doc: [:])
            }))
            for result in results {
                if case let .insert(id) = result { ids.append(id) }
            }
        }
        #expect(ids.count == total)
        for start in stride(from: 1, to: total, by: 500) {
            _ = try client.mutate(Transaction(steps: (start ..< min(start + 500, total)).map { index in
                .patch(table: "nodes", id: ids[index], fields: ["parent": .string(ids[index - 1])])
            }))
        }

        _ = try client.mutate(Transaction(steps: [.delete(table: "nodes", id: ids[0])]))

        #expect(try rows(client, "nodes") == 0)
    }
}
