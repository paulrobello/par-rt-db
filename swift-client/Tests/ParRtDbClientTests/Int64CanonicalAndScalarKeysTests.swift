import Foundation
@testable import ParRtDbClient
import Testing

// RT-052 (canonical int64 spelling) and RT-066 (unknown keys on scalar field
// types), mirroring ts-client/tests/int64-canonical-and-scalar-keys.test.ts.
// Cross-engine agreement is pinned by the `error-insert-int64-*`,
// `int64-canonical-spellings-accepted` and `error-push-scalar-unknown-key-*`
// semantics-corpus cases.

private func client() -> InMemoryRtDbClient {
    InMemoryRtDbClient(options: InMemoryRtDbClientOptions(now: { 1_700_000_000_000 }, random: { 0 }))
}

private func countersSchema() -> SchemaDef {
    SchemaBuilder()
        .table("counters") {
            $0.field("name", .string)
                .field("total", .int64)
                .index("by_name", on: ["name"])
                .index("by_total", on: ["total"])
        }
        .build()
}

private let canonical = ["0", "5", "-5", "9223372036854775807", "-9223372036854775808"]
private let nonCanonical = [
    "+5", "+0", "005", "00", "-0", "-00", "-05", " 5", "5 ", "", "-", "+",
    "9223372036854775808", "-9223372036854775809", "1.0"
]

private func decodeField(_ json: String) -> FieldType? {
    try? JSONDecoder().decode(FieldType.self, from: Data(json.utf8))
}

private let scalarTags = ["string", "number", "boolean", "null", "int64", "bytes", "any"]

struct Int64CanonicalAndScalarKeysTests {
    // MARK: RT-052

    @Test func isInt64StringAcceptsOnlyCanonicalSpelling() {
        for value in canonical {
            #expect(isInt64String(.string(value)), "expected \(value) accepted")
        }
        for value in nonCanonical {
            #expect(!isInt64String(.string(value)), "expected \(value) rejected")
        }
        #expect(!isInt64String(.int(5)))
        #expect(!isInt64String(.null))
    }

    @Test func insertRejectsNonCanonicalSpellings() throws {
        for bad in nonCanonical {
            let engine = client()
            try engine.pushSchema(countersSchema())
            do {
                _ = try engine.mutate(Transaction(steps: [
                    .insert(table: "counters", doc: ["name": .string("a"), "total": .string(bad)])
                ]))
                Issue.record("insert of \(bad.debugDescription) should be SCHEMA_VIOLATION")
            } catch let error as RtDbError {
                #expect(error.code == .schemaViolation, "\(bad.debugDescription): \(error.code)")
            }
        }
    }

    @Test func insertAcceptsCanonicalSpellingsUnchanged() throws {
        let engine = client()
        try engine.pushSchema(countersSchema())
        for (index, good) in canonical.enumerated() {
            _ = try engine.mutate(Transaction(steps: [
                .insert(table: "counters", doc: ["name": .string("n\(index)"), "total": .string(good)])
            ]))
        }
        let rows = try engine.query(Query(table: "counters", index: "by_name", order: .asc))
        guard case let .array(items) = rows else {
            Issue.record("expected an array result")
            return
        }
        #expect(items.compactMap { $0.objectValue?["total"] } == canonical.map(JSONValue.string))
    }

    @Test func patchAndReplaceRejectNonCanonicalSpellings() throws {
        let engine = client()
        try engine.pushSchema(countersSchema())
        let inserted = try engine.mutate(Transaction(steps: [
            .insert(table: "counters", doc: ["name": .string("a"), "total": .string("1")])
        ]))
        guard case let .insert(id) = inserted[0] else {
            Issue.record("expected insert result")
            return
        }
        for bad in ["+5", "005", "-0", " 5"] {
            for step in [
                Step.patch(table: "counters", id: id, fields: ["total": .string(bad)]),
                Step.replace(table: "counters", id: id, doc: ["name": .string("a"), "total": .string(bad)])
            ] {
                do {
                    _ = try engine.mutate(Transaction(steps: [step]))
                    Issue.record("\(bad.debugDescription) should be SCHEMA_VIOLATION")
                } catch let error as RtDbError {
                    #expect(error.code == .schemaViolation, "\(bad.debugDescription): \(error.code)")
                }
            }
        }
    }

    @Test func eqBindRejectsNonCanonicalSpellings() throws {
        let engine = client()
        try engine.pushSchema(countersSchema())
        for bad in ["+5", "005", "-0"] {
            do {
                _ = try engine.query(Query(table: "counters", index: "by_total", eq: [.string(bad)]))
                Issue.record("eq \(bad.debugDescription) should be BAD_REQUEST")
            } catch let error as RtDbError {
                #expect(error.code == .badRequest, "\(bad.debugDescription): \(error.code)")
            }
        }
        _ = try engine.query(Query(table: "counters", index: "by_total", eq: [.string("5")]))
    }

    // MARK: RT-066

    @Test func scalarFieldTypesRejectAnyExtraKey() {
        for tag in scalarTags {
            #expect(decodeField(#"{"type":"\#(tag)"}"#) != nil, "bare \(tag) must decode")
            #expect(
                decodeField(#"{"type":"\#(tag)","optional":true}"#) == nil,
                "\(tag) with an extra key must be rejected"
            )
        }
    }

    @Test func scalarUnknownKeyIsCheckedInsideCompoundShapes() {
        for tag in scalarTags {
            let bad = #"{"type":"\#(tag)","bogus":1}"#
            let wrapped = [
                #"{"type":"optional","inner":\#(bad)}"#,
                #"{"type":"array","element":\#(bad)}"#,
                #"{"type":"record","value":\#(bad)}"#,
                #"{"type":"union","variants":[\#(bad)]}"#,
                #"{"type":"object","fields":{"x":\#(bad)}}"#
            ]
            for json in wrapped {
                #expect(decodeField(json) == nil, "\(json) must be rejected")
            }
        }
    }

    @Test func compoundShapesKeepTheirOwnKeys() {
        let good = [
            #"{"type":"optional","inner":{"type":"int64"}}"#,
            #"{"type":"array","element":{"type":"string"}}"#,
            #"{"type":"record","value":{"type":"any"}}"#,
            #"{"type":"vector","dimensions":3}"#,
            #"{"type":"id","table":"things","onDelete":"cascade"}"#,
            #"{"type":"literal","value":"x"}"#
        ]
        for json in good {
            #expect(decodeField(json) != nil, "\(json) must decode")
        }
    }

    @Test func schemaWithScalarUnknownKeyFailsToParse() {
        let json = #"""
        {"tables":{"things":{"fields":{"name":{"type":"string"},
        "total":{"type":"int64","optional":true}},"indexes":[]}}}
        """#
        #expect(throws: DecodingError.self) {
            _ = try JSONDecoder().decode(SchemaDef.self, from: Data(json.utf8))
        }
    }

    @Test func changeTypeTargetWithExtraKeyFailsToParse() {
        let json = #"""
        {"directives":[{"op":"changeType","table":"items","field":"n",
        "to":{"type":"int64","optional":true},"cast":"toInt64"}],"dryRun":false}
        """#
        #expect(throws: DecodingError.self) {
            _ = try JSONDecoder().decode(MigrateRequest.self, from: Data(json.utf8))
        }
        let ok = #"""
        {"directives":[{"op":"changeType","table":"items","field":"n",
        "to":{"type":"int64"},"cast":"toInt64"}],"dryRun":false}
        """#
        #expect((try? JSONDecoder().decode(MigrateRequest.self, from: Data(ok.utf8))) != nil)
    }
}

@Test func int64InListMayMixStringsAndNumbers() throws {
    let schema = countersSchema()
    let db = client()
    try db.pushSchema(schema)
    let table = try #require(schema.tables["counters"])
    let mixed: [JSONValue] = [.string("1"), .int(0)]
    try validateFilter(.inValues(field: "total", values: mixed), table)
    #expect(throws: RtDbError.self) {
        try validateFilter(.inValues(field: "total", values: [.string("x"), .int(0)]), table)
    }
    #expect(throws: RtDbError.self) {
        try validateFilter(.inValues(field: "name", values: mixed), table)
    }
}

private struct UntypedCase {
    let stored: JSONValue
    let value: JSONValue
    let same: Bool

    init(_ stored: JSONValue, _ value: JSONValue, _ same: Bool) {
        self.stored = stored
        self.value = value
        self.same = same
    }
}

@Test func untypedNumbersCompareAsStored() {
    let cases = [
        UntypedCase(.int(9_007_199_254_740_992), .int(9_007_199_254_740_993), false),
        UntypedCase(.int(9_007_199_254_740_993), .int(9_007_199_254_740_993), true),
        UntypedCase(.double(9_007_199_254_740_992), .int(9_007_199_254_740_993), true),
        UntypedCase(.double(1e17), .int(100_000_000_000_000_000), true),
        UntypedCase(.double(1e17), .int(100_000_000_000_000_001), false),
        UntypedCase(.int(5), .double(5.0), true)
    ]
    let fields: FieldMap = ["f": .any]
    for item in cases {
        let doc = ["f": item.stored]
        #expect(evalFilterExpr(.eq(field: "f", value: item.value), doc, fields) == item.same)
        #expect(evalFilterExpr(.neq(field: "f", value: item.value), doc, fields) != item.same)
        #expect(evalFilterExpr(.inValues(field: "f", values: [item.value]), doc, fields) == item.same)
    }
}
