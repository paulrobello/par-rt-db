import Foundation
@testable import ParRtDbClient
import Testing

private let pinnedNow: Int64 = 1_700_000_000_000

/// Server parity of the in-memory engine; a suite of its own keeps
/// `InMemoryTests` under the type-length limit.
struct InMemoryRound2Tests {
    private func deterministicClient() -> InMemoryRtDbClient {
        InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { pinnedNow }, random: { 0 }))
    }

    private func itemsSchema() -> SchemaDef {
        SchemaBuilder()
            .table("items") {
                $0.field("title", .string)
                    .field("n", .number)
            }
            .build()
    }

    private func array(_ value: JSONValue) throws -> [JSONValue] {
        guard case let .array(items) = value else {
            throw RtDbError(code: .internal, message: "not an array")
        }
        return items
    }

    // MARK: setDefault on the auto-increment field

    @Test func setDefaultOnTheCounterAdvancesIt() throws {
        let client = deterministicClient()
        let schema = SchemaBuilder()
            .table("docs") {
                $0.field("name", .string)
                    .field("no", .int64)
                    .autoIncrementField("no")
            }
            .build()
        try client.pushSchema(SchemaBuilder().table("docs") { $0.field("name", .string) }.build())
        _ = try client.mutate(Transaction(steps: [.insert(table: "docs", doc: ["name": .string("a")])]))
        try client.pushSchema(schema)
        _ = try client.migrate(MigrateRequest(directives: [
            .setDefault(table: "docs", field: "no", value: .string("40"))
        ]))
        _ = try client.mutate(Transaction(steps: [.insert(table: "docs", doc: ["name": .string("b")])]))
        let docs = try array(client.query(Query(table: "docs")))
        #expect(docs.contains { $0.objectValue?["no"] == .string("41") })
    }

    // MARK: authorize against field types

    @Test func pushRefusesAnAuthorizeRuleThatDoesNotFit() {
        let schema = SchemaBuilder()
            .table("docs") {
                $0.field("n", .number)
                    .authorize(.eq(field: "n", value: .string("x")))
            }
            .build()
        #expect(throws: RtDbError.self) { try deterministicClient().pushSchema(schema) }
    }

    // MARK: failed interval fire

    @Test func failedIntervalFireCountsMissedWindows() throws {
        let client = deterministicClient()
        try client.pushSchema(itemsSchema())
        let missing = String(repeating: "0", count: 32)
        _ = try client.schedule(
            Transaction(steps: [.patch(table: "items", id: missing, fields: ["n": .int(1)])]),
            when: .interval(everyMs: 100)
        )
        _ = try client.tick(nowMs: pinnedNow + 1100)
        let info = try #require(client.listSchedules().first)
        #expect(info.status == .error)
        #expect(info.missedCount == 9)
    }

    // MARK: signal payload depth

    @Test func signalPayloadDepthIsCappedAt100Levels() {
        func nested(_ depth: Int) -> JSONValue {
            (0 ..< depth).reduce(.int(1)) { inner, _ in .array([inner]) }
        }
        #expect(throws: Never.self) { try checkSignalPayloadDepth(nested(100)) }
        #expect(throws: RtDbError.self) { try checkSignalPayloadDepth(nested(101)) }
    }

    // MARK: vectorSearch system fields

    @Test func vectorSearchHitsCarrySystemFields() throws {
        let client = deterministicClient()
        let schema = SchemaBuilder()
            .table("docs") {
                $0.field("name", .string)
                    .field("v", .vector(2))
                    .vectorIndex("ve", on: "v", dimensions: 2)
            }
            .build()
        try client.pushSchema(schema)
        _ = try client.mutate(Transaction(steps: [
            .insert(table: "docs", doc: ["name": .string("a"), "v": .array([.int(1), .int(0)])])
        ]))
        let base = TableQuery("docs").vectorSearch("ve", [1, 0], limit: 5)
        let hits = try array(client.query(base.build()))
        let page = try client.query(base.paginate(numItems: 5).build())
        let paged = try array(page.objectValue?["docs"] ?? .null)
        for hit in [hits.first, paged.first] {
            #expect(hit?.objectValue?["_id"] != nil)
            #expect(hit?.objectValue?["_creationTime"] == .int(pinnedNow))
            #expect(hit?.objectValue?["_version"] == .int(1))
        }
    }

    // MARK: hybridSearch vector length and limit

    @Test func hybridSearchRefusesAWrongLengthAndALimitAboveTheMaximum() throws {
        let client = deterministicClient()
        let schema = SchemaBuilder()
            .table("docs") {
                $0.field("name", .string)
                    .field("v", .vector(2))
                    .searchIndex("by_name", on: ["name"])
                    .vectorIndex("ve", on: "v", dimensions: 2)
            }
            .build()
        try client.pushSchema(schema)
        for (vector, limit) in [([1.0], 5), ([1.0, 0.0], 4097)] {
            let query = try TableQuery("docs").hybridSearch("a", vector, limit: limit).build()
            do {
                _ = try client.query(query)
                Issue.record("expected BAD_REQUEST")
            } catch let error as RtDbError {
                #expect(error.code == .badRequest)
            }
        }
    }
}
