import Foundation

// MARK: - Value predicates

/// ASCII scalar digit check (0-9) — the regex `[0-9]` in validate.ts's
/// predicates, as a scalar compare.
func isASCIIDigit(_ character: Character) -> Bool {
    guard let ascii = character.asciiValue else { return false }
    return (48 ... 57).contains(ascii)
}

/// ASCII lowercase hex digit check (0-9a-f) — validate.ts `isHexId`'s class.
func isASCIILowerHex(_ character: Character) -> Bool {
    guard let ascii = character.asciiValue else { return false }
    return (48 ... 57).contains(ascii) || (97 ... 102).contains(ascii)
}

/// ASCII alphanumeric check — the `[A-Za-z0-9]` class of the FTS tokenizer
/// and the base64 alphabet.
func isASCIIAlphaNumeric(_ character: Character) -> Bool {
    guard let ascii = character.asciiValue else { return false }
    return (48 ... 57).contains(ascii) || (65 ... 90).contains(ascii) || (97 ... 122).contains(ascii)
}

// Mirrors ts-client/src/in_memory/validate.ts — value/filter validation for
// the in-memory engine: structural validation + evaluation of the query DSL's
// `FilterExpr` (server `query::compile_filter_node` / `field_lhs_and_bind` /
// `jsonb_lhs_and_bind`, including the SEC-126 value-kind checks), and the
// eq-bind typing of index values (`indexColumnType` / `coerceIndexValue`,
// server `eq_bind_for`).

/// Mirrors validate.ts `isHexId` — a 32-char lowercase hex document id.
public func isHexId(_ value: JSONValue) -> Bool {
    guard case let .string(string) = value, string.count == 32 else { return false }
    return string.allSatisfy(isASCIILowerHex)
}

/// Mirrors validate.ts `isInt64String` (server `is_valid_int64`, RT-052) — the
/// canonical decimal spelling of an i64: `^(0|-?[1-9][0-9]*)$` within the i64
/// range. `+5`, `005`, `-0`, padded or signed zeros and whitespace-padded
/// strings are rejected so every value has exactly one wire form.
public func isInt64String(_ value: JSONValue) -> Bool {
    guard case let .string(string) = value else { return false }
    var digits = Substring(string)
    if digits.hasPrefix("-") {
        digits = digits.dropFirst()
    }
    guard let first = digits.first, digits.allSatisfy(isASCIIDigit) else { return false }
    if first == "0" {
        return string == "0"
    }
    return Int64(string) != nil
}

/// Mirrors validate.ts `isBase64String` — base64 alphabet with 0-2 trailing
/// `=` and a length that is a multiple of 4.
public func isBase64String(_ value: JSONValue) -> Bool {
    guard case let .string(string) = value, string.count % 4 == 0 else { return false }
    var padding = 0
    for character in string.reversed() {
        if character == "=", padding < 2 {
            padding += 1
            continue
        }
        if padding > 0 {
            return false
        } // '=' is only trailing
        guard isASCIIAlphaNumeric(character) || character == "+" || character == "/" else {
            return false
        }
    }
    return true
}

/// Mirrors validate.ts `FieldMap` — a table's declared field map, keyed by
/// field name. Pass an empty map for type-less filter evaluation.
public typealias FieldMap = [String: FieldType]

// MARK: - Indexable column typing

/// Indexed-column storage type, mirroring server `indexed_column_type` and
/// validate.ts `PgType`.
public enum PgType: Equatable, Sendable {
    case text
    case number
    case boolean
    case int64
}

/// Mirrors validate.ts `IndexedType` — the storage kind plus nullability.
public struct IndexedType: Equatable, Sendable {
    public let pg: PgType
    public let nullable: Bool
}

// swiftlint:disable cyclomatic_complexity
/// The wire tag of a field type — used only in "not indexable" error messages.
func fieldTypeTag(_ ty: FieldType) -> String {
    switch ty {
    case .string: "string"
    case .number: "number"
    case .boolean: "boolean"
    case .null: "null"
    case .id: "id"
    case .literal: "literal"
    case .optional: "optional"
    case .union: "union"
    case .array: "array"
    case .object: "object"
    case .int64: "int64"
    case .bytes: "bytes"
    case .any: "any"
    case .record: "record"
    case .vector: "vector"
    }
}

// swiftlint:enable cyclomatic_complexity

// swiftlint:disable cyclomatic_complexity
/// Indexable column type — a port of server `schema::indexed_column_type`
/// (validate.ts `indexColumnType`). SCHEMA_VIOLATION for a non-indexable type.
public func indexColumnType(_ ty: FieldType) throws -> IndexedType {
    switch ty {
    case .string, .id:
        return IndexedType(pg: .text, nullable: false)
    case .number:
        return IndexedType(pg: .number, nullable: false)
    case .int64:
        return IndexedType(pg: .int64, nullable: false)
    case .boolean:
        return IndexedType(pg: .boolean, nullable: false)
    case let .literal(value):
        if case .string = value {
            return IndexedType(pg: .text, nullable: false)
        }
        throw RtDbError(
            code: .schemaViolation, message: "field type '\(fieldTypeTag(ty))' is not indexable"
        )
    case let .union(variants):
        // The server requires a NON-empty all-string-literal union
        // (`is_string_literal_union` rejects `variants.is_empty()`); an empty
        // `allSatisfy` is vacuously true, so guard the count.
        let allStringLiterals = !variants.isEmpty && variants.allSatisfy { variant in
            if case let .literal(value) = variant, case .string = value {
                return true
            }
            return false
        }
        if allStringLiterals {
            return IndexedType(pg: .text, nullable: false)
        }
        throw RtDbError(
            code: .schemaViolation, message: "field type '\(fieldTypeTag(ty))' is not indexable"
        )
    case let .optional(inner):
        let resolved = try indexColumnType(inner)
        return IndexedType(pg: resolved.pg, nullable: true)
    default:
        throw RtDbError(
            code: .schemaViolation, message: "field type '\(fieldTypeTag(ty))' is not indexable"
        )
    }
}

// swiftlint:enable cyclomatic_complexity

/// JS `typeof value === "number"` — the engine treats `.int` and `.double` as
/// one number domain (JS has a single number type; the split exists only in
/// Swift's JSONValue).
func isJSONNumber(_ value: JSONValue) -> Bool {
    if case .int = value {
        return true
    }
    if case .double = value {
        return true
    }
    return false
}

// swiftlint:disable cyclomatic_complexity
/// JS `===` on JSON values: numbers compare by value across the `.int` /
/// `.double` split (5 === 5.0 in JS), everything else by case + payload.
func jsonEq(_ lhs: JSONValue, _ rhs: JSONValue) -> Bool {
    switch (lhs, rhs) {
    case let (.int(first), .int(second)): first == second
    case let (.int(first), .double(second)): Double(first) == second
    case let (.double(first), .int(second)): first == Double(second)
    case let (.double(first), .double(second)): first == second
    case let (.string(first), .string(second)): first == second
    case let (.bool(first), .bool(second)): first == second
    case (.null, .null): true
    case let (.array(first), .array(second)):
        first.count == second.count && zip(first, second).allSatisfy(jsonEq)
    case let (.object(first), .object(second)):
        first.count == second.count && first.allSatisfy { key, value in
            if let other = second[key] {
                return jsonEq(value, other)
            }
            return false
        }
    default: false
    }
}

// swiftlint:enable cyclomatic_complexity

/// Type-checks an eq/range bind value, mirroring server `eq_bind_for`
/// (validate.ts `coerceIndexValue`), and returns it in the stored form: an
/// int64 bind becomes its canonical decimal string.
public func coerceIndexValue(
    _ table: TableDef, _ fieldName: String, _ value: JSONValue
) throws -> JSONValue {
    guard let fieldTy = table.fields[fieldName] else {
        throw RtDbError(code: .internal, message: "index references unknown field '\(fieldName)'")
    }
    let pg = try indexColumnType(fieldTy).pg
    switch pg {
    case .text:
        if case let .string(str) = value {
            // Postgres text cannot carry U+0000; reject at the bind seam
            // (adversarial round 1 RT-012).
            if str.contains("\u{0000}") {
                throw RtDbError(
                    code: .badRequest,
                    message: "eq value contains NUL (U+0000), which Postgres text/jsonb cannot store"
                )
            }
            return value
        }
        throw RtDbError(code: .badRequest, message: "eq value must be a string")
    case .number:
        guard isJSONNumber(value) else {
            throw RtDbError(code: .badRequest, message: "eq value must be a number")
        }
        return value
    case .int64:
        guard let canonical = canonicalInt64Bind(value) else {
            throw RtDbError(code: .badRequest, message: "eq value must be an int64 string or integer number")
        }
        return .string(canonical)
    case .boolean:
        guard case .bool = value else {
            throw RtDbError(code: .badRequest, message: "eq value must be a boolean")
        }
        return value
    }
}

/// The canonical decimal string of an int64 bind, nil when `value` is none.
/// RT-002: an integral JSON number is accepted alongside the string, mirroring
/// `eq_bind_for`.
private func canonicalInt64Bind(_ value: JSONValue) -> String? {
    if case let .string(text) = value, isInt64String(value) {
        return text
    }
    if case let .int(number) = value {
        return String(number)
    }
    if case let .double(number) = value, number == number.rounded(), abs(number) <= 9_007_199_254_740_992 {
        return String(Int64(number))
    }
    return nil
}

// MARK: - Filter validation

// swiftlint:disable cyclomatic_complexity function_body_length
/// Structural validation of a `FilterExpr` against a table's declared fields,
/// mirroring server `query::compile_filter_node` / `field_lhs_and_bind`
/// (validate.ts `validateFilter`). Throws BAD_REQUEST for an unknown field, an
/// empty `and`/`or`, an empty `in`, a non-scalar leaf value, — SEC-126 — a
/// value whose JSON kind does not match the field's declared type, or — SEC-007
/// — `and`/`or`/`not` nesting past `maxFilterDepth` or an `in` list longer than
/// `maxInValues`. Call once before evaluating per row.
///
/// `allowRelativeTime` admits the `olderThan` leaf — the mirror of the server
/// `validate_filter_expr_fields` 4th param. Only the by-query step filters
/// (`scanByQuery`) pass `true`; every read-path caller keeps the default
/// `false`, rejecting the op there.
public func validateFilter(
    _ node: FilterExpr, _ table: TableDef, allowRelativeTime: Bool = false
) throws {
    try validateFilterAt(node, table, allowRelativeTime: allowRelativeTime, depth: 1)
    if countFilterValues(node) > maxFilterBinds {
        throw RtDbError(code: .badRequest, message: "filter: at most \(maxFilterBinds) values in total")
    }
}

/// Cap on the values one filter holds in total. Mirrors server
/// `MAX_FILTER_BINDS`.
let maxFilterBinds = 60000

/// The values the server would bind for `node`.
private func countFilterValues(_ node: FilterExpr) -> Int {
    switch node {
    case let .and(exprs), let .or(exprs):
        exprs.reduce(0) { $0 + countFilterValues($1) }
    case let .not(expr):
        countFilterValues(expr)
    case let .inValues(_, values):
        values.count
    case .exists:
        0
    default:
        1
    }
}

/// SEC-007: hard ceiling on `and`/`or`/`not` nesting in a filter expression.
/// Mirrors server `filter::MAX_FILTER_DEPTH`.
let maxFilterDepth = 32

/// SEC-007: hard ceiling on `in` list length. Mirrors server
/// `filter::MAX_IN_VALUES`.
let maxInValues = 1000

private func validateFilterAt(
    _ node: FilterExpr, _ table: TableDef, allowRelativeTime: Bool, depth: Int
) throws {
    if depth > maxFilterDepth {
        throw RtDbError(
            code: .badRequest, message: "filter nesting exceeds \(maxFilterDepth) levels"
        )
    }
    switch node {
    case let .and(exprs), let .or(exprs):
        if exprs.isEmpty {
            let op = if case .and = node {
                "and"
            } else {
                "or"
            }
            throw RtDbError(code: .badRequest, message: "\(op) filter requires at least one expr")
        }
        for expr in exprs {
            try validateFilterAt(expr, table, allowRelativeTime: allowRelativeTime, depth: depth + 1)
        }
    case let .olderThan(field, ms):
        // Server `validate_filter_expr_fields`'s OlderThan arm, in its order:
        // context, ms, declared field, numeric field type — all BAD_REQUEST
        // here (the server's compile_filter chokepoint maps its schema error
        // to bad_request for txn/query filters).
        if !allowRelativeTime {
            throw RtDbError(
                code: .badRequest,
                message: "olderThan filter is only allowed in patchByQuery/deleteByQuery filters"
            )
        }
        if ms < 0 {
            throw RtDbError(code: .badRequest, message: "olderThan ms must be >= 0")
        }
        guard let fieldType = table.fields[field] else {
            throw RtDbError(
                code: .badRequest, message: "filter references undeclared field '\(field)'"
            )
        }
        let inner: FieldType = if case let .optional(wrapped) = fieldType {
            wrapped
        } else {
            fieldType
        }
        guard inner == .number || inner == .int64 else {
            throw RtDbError(
                code: .badRequest,
                message: "field '\(field)' must be a number or int64 field for olderThan"
            )
        }
    case let .inValues(field, values):
        if values.isEmpty {
            throw RtDbError(code: .badRequest, message: "in filter requires at least one value")
        }
        if values.count > maxInValues {
            throw RtDbError(code: .badRequest, message: "in: at most \(maxInValues) values")
        }
        for value in values {
            try checkLeafValue(field, value, table)
        }
        guard let first = values.first else { break }
        let firstKind = inValueKind(first)
        // An int64 list may mix both spellings: the server converts each value first.
        let mixable = isInt64Field(table.fields[field])
        for value in values.dropFirst() where !mixable && inValueKind(value) != firstKind {
            throw RtDbError(
                code: .badRequest, message: "in filter values must all be the same type"
            )
        }
    case let .not(expr):
        try validateFilterAt(expr, table, allowRelativeTime: allowRelativeTime, depth: depth + 1)
    case let .contains(field, value):
        guard let ty = table.fields[field] else {
            throw RtDbError(code: .badRequest, message: "filter references unknown field '\(field)'")
        }
        let inner: FieldType = if case let .optional(wrapped) = ty {
            wrapped
        } else {
            ty
        }
        let compatible: Bool = if case let .array(element) = inner {
            (try? indexColumnType(element).pg) == .text
        } else {
            false
        }
        guard compatible else {
            throw RtDbError(
                code: .badRequest,
                message: "field '\(field)' must be an array-of-strings (or array-of-id) field for contains"
            )
        }
        try checkLeafValue(field, value, table)
    case let .exists(field):
        guard table.fields[field] != nil else {
            throw RtDbError(
                code: .badRequest, message: "filter references unknown field '\(field)'"
            )
        }
    case let .eq(field, value), let .neq(field, value):
        try checkLeafValue(field, value, table)
    case let .gt(field, value), let .gte(field, value), let .lt(field, value), let .lte(field, value):
        try checkOrderingLeaf(field, value, table)
    }
}

// swiftlint:enable cyclomatic_complexity function_body_length

/// `checkLeafValue` for gt/gte/lt/lte, which also need an orderable column of
/// the value's kind.
private func checkOrderingLeaf(_ field: String, _ value: JSONValue, _ table: TableDef) throws {
    guard let ty = table.fields[field], let column = try? indexColumnType(ty) else {
        throw RtDbError(
            code: .badRequest,
            message: "field '\(field)' must be a scalar indexable type for comparison"
        )
    }
    try checkLeafValue(field, value, table)
    // A string literal or a union of them is a text column, which only a
    // string can be ordered against.
    if column.pg == .text, value.stringValue == nil {
        throw RtDbError(
            code: .badRequest,
            message: "filter on field '\(field)' value kind does not match declared field type"
        )
    }
}

private func checkLeafValue(_ field: String, _ value: JSONValue, _ table: TableDef) throws {
    guard table.fields[field] != nil else {
        throw RtDbError(code: .badRequest, message: "filter references unknown field '\(field)'")
    }
    switch value {
    case .string, .bool: break
    case .int, .double: break
    default:
        throw RtDbError(
            code: .badRequest, message: "filter value must be a string, number, or boolean"
        )
    }
    // SEC-126: reject a value whose JSON kind contradicts the declared field
    // type BEFORE evaluation (server `field_lhs_and_bind`). Indexed fields type
    // the value through the same eq-bind conversion as `query.eq` binds; other
    // declared fields get the jsonb kind check.
    let indexed = (table.indexes ?? []).contains { $0.fields.contains(field) }
    if indexed {
        _ = try coerceIndexValue(table, field, value)
    } else if let fieldTy = table.fields[field] {
        try validateJsonbComparisonValue(field, fieldTy, value)
    }
}

/// Mirrors server `validate_jsonb_comparison_value` (SEC-126): passes when
/// `value`'s JSON kind can be ordered against a declared-but-not-indexed field
/// of type `ty`; the `optional` wrapper is unwrapped first. RT-002 closed the
/// old asymmetry: an int64 field takes the exact decimal-string wire form OR
/// an integral JSON number on both paths (the server binds exact
/// `::int8`/i64 — the old float8 cast rounded past 2^53). A non-numeric
/// string or fractional number stays rejected (the server rejects them at
/// bind time).
private func validateJsonbComparisonValue(
    _ field: String, _ ty: FieldType, _ value: JSONValue
) throws {
    let inner: FieldType = if case let .optional(wrapped) = ty {
        wrapped
    } else {
        ty
    }
    // Postgres text cannot carry U+0000; reject at the bind seam (RT-012).
    // The int64 arm compares on the exact-i64 path and already rejects
    // unparseable strings through its kind check, so it skips this gate
    // like the server's jsonb_lhs_and_bind.
    if fieldTypeTag(inner) != "int64", case let .string(str) = value,
       str.contains("\u{0000}") {
        throw RtDbError(
            code: .badRequest,
            message: "filter value contains NUL (U+0000), which Postgres text/jsonb cannot store"
        )
    }
    if !jsonbKindMatches(inner, value) {
        throw RtDbError(
            code: .badRequest,
            message: "filter on field '\(field)' value kind does not match declared field type"
        )
    }
}

/// The SEC-126 scalar-kind check behind `validateJsonbComparisonValue`.
private func jsonbKindMatches(_ inner: FieldType, _ value: JSONValue) -> Bool {
    switch inner {
    case .string, .id, .bytes:
        if case .string = value {
            true
        } else {
            false
        }
    case .number:
        isJSONNumber(value)
    case .int64:
        isInt64String(value) || isIntegralJSONNumber(value)
    case .boolean:
        if case .bool = value {
            true
        } else {
            false
        }
    default:
        // Any / Literal / Union / Array / Object / Record / Vector / Null:
        // no reliable static check; accept any scalar.
        switch value {
        case .string, .bool, .int, .double: true
        default: false
        }
    }
}

private func inValueKind(_ value: JSONValue) -> String {
    switch value {
    case .string: "string"
    case .int, .double: "number"
    case .bool: "boolean"
    default: "other"
    }
}

// MARK: - Filter evaluation

// swiftlint:disable cyclomatic_complexity
/// Evaluate a `FilterExpr` predicate against a stored doc, mirroring server
/// `query::jsonb_lhs_and_bind` (validate.ts `evalFilterExpr`): the filter
/// value's kind picks the comparison domain — string compares the doc field's
/// `->>` text, number as `float8`, boolean as `boolean` — EXCEPT on a declared
/// `int64` field, where a string value compares numerically so decimal strings
/// order `-605 < -1 < 15`, not lexicographically (ENH-027). A null/absent
/// field never matches (SQL NULL exclusion). Assumes `validateFilter` passed.
///
/// `olderThan` needs the execution clock: pass `now` (the by-query scan does,
/// reading the engine clock once per scan — server `older_than_lhs_and_bind`
/// derives the cutoff at compile == execution time). Without `now` the leaf
/// evaluates `false` — the fail-closed answer of the server's `filter_matches`
/// OlderThan arm for the surfaces that never admit it (authorize predicates,
/// case whens, read filters).
public func evalFilterExpr(
    _ node: FilterExpr, _ doc: [String: JSONValue], _ fields: FieldMap, now: Int64? = nil
) -> Bool {
    switch node {
    case let .and(exprs):
        return exprs.allSatisfy { evalFilterExpr($0, doc, fields, now: now) }
    case let .or(exprs):
        return exprs.contains { evalFilterExpr($0, doc, fields, now: now) }
    case let .inValues(field, values):
        return values.contains { compareLeaf(.eq, field, $0, doc, fields) }
    case let .not(expr):
        return !evalFilterExpr(expr, doc, fields, now: now)
    case let .contains(field, value):
        guard case let .array(array) = doc[field] else { return false }
        return array.contains { jsonEq($0, value) }
    case let .exists(field):
        guard let value = doc[field] else { return false }
        return value != .null
    case let .olderThan(field, ms):
        return olderThanMatches(field, ms, doc, fields, now)
    case let .eq(field, value):
        return compareLeaf(.eq, field, value, doc, fields)
    case let .neq(field, value):
        return compareLeaf(.neq, field, value, doc, fields)
    case let .gt(field, value):
        return compareLeaf(.gt, field, value, doc, fields)
    case let .gte(field, value):
        return compareLeaf(.gte, field, value, doc, fields)
    case let .lt(field, value):
        return compareLeaf(.lt, field, value, doc, fields)
    case let .lte(field, value):
        return compareLeaf(.lte, field, value, doc, fields)
    }
}

// swiftlint:enable cyclomatic_complexity

/// Mirrors server `older_than_lhs_and_bind`: the field's stored value is
/// strictly below `now − ms`. An `int64` field compares exactly in i64 (the
/// decimal-string wire form parsed — the typed bigint column path); a
/// `number` field compares as `float8` (`docToNumber`, the jsonb-extraction
/// cast). A null, absent, or non-numeric value never matches (SQL NULL
/// exclusion against the strict `<`). `now == nil` is the fail-closed
/// `filter_matches` answer for surfaces that never admit the op.
private func olderThanMatches(
    _ field: String, _ ms: Int64, _ doc: [String: JSONValue], _ fields: FieldMap, _ now: Int64?
) -> Bool {
    guard let now, let docVal = doc[field], docVal != .null else { return false }
    if isInt64Field(fields[field]) {
        guard let lhs = i64DocValue(docVal) else { return false }
        return lhs < now - ms
    }
    guard let lhs = docToNumber(docVal) else { return false }
    return lhs < Double(now - ms)
}

/// The i64 reading of a stored int64-field value: the canonical decimal
/// string (parsed exactly, `parseI64`), or a JSON integer directly. nil on
/// anything else — an unparseable value never matches.
private func i64DocValue(_ docVal: JSONValue) -> Int64? {
    switch docVal {
    case let .string(string): parseI64(string)
    case let .int(int): int
    default: nil
    }
}

/// The exact i64 reading of a filter value: a parseable decimal string, a
/// JSON integer, or an integral JSON double (nil on fractional/overflow —
/// the server rejects those at bind time).
private func i64FilterValue(_ value: JSONValue) -> Int64? {
    switch value {
    case let .string(string):
        return parseI64(string)
    case let .int(int):
        return int
    case let .double(double):
        let rounded = double.rounded()
        return rounded == double ? Int64(exactly: rounded) : nil
    default:
        return nil
    }
}

/// Whether a JSON value is an integral number (a JSON integer or a
/// whole-valued double).
private func isIntegralJSONNumber(_ value: JSONValue) -> Bool {
    switch value {
    case .int: true
    case let .double(double): double == double.rounded()
    default: false
    }
}

/// The six leaf comparison operators (validate.ts `FilterLeafOp`).
enum FilterLeafOp {
    case eq, neq, gt, gte, lt, lte
}

private func compareLeaf(
    _ op: FilterLeafOp,
    _ field: String,
    _ filterValue: JSONValue,
    _ doc: [String: JSONValue],
    _ fields: FieldMap
) -> Bool {
    guard let docVal = doc[field], docVal != .null else {
        return false
    }
    // A field with no fixed scalar kind compares by JSON kind, as the server's
    // jsonb comparison does.
    if op == .eq || op == .neq, !hasScalarKind(fields[field]) {
        return untypedEq(docVal, filterValue) == (op == .eq)
    }
    if isInt64Field(fields[field]) {
        // RT-002: the server binds int64 filter comparisons (decimal string
        // OR integral number) as exact int8/i64 on both paths. Parse both
        // sides exactly as i64; an unparseable value never matches.
        guard let lhs = i64DocValue(docVal), let rhs = i64FilterValue(filterValue) else {
            return false
        }
        return compareValues(op, lhs, rhs)
    }
    if case let .string(stringValue) = filterValue {
        return compareValues(op, docToText(docVal), stringValue)
    }
    if isJSONNumber(filterValue) {
        guard let lhs = docToNumber(docVal), let rhs = filterValue.doubleValue else { return false }
        return compareValues(op, lhs, rhs)
    }
    if case let .bool(docBool) = docVal, case let .bool(filterBool) = filterValue {
        return compareValues(op, docBool, filterBool)
    }
    return false
}

/// Equality on a field with no fixed scalar kind: two numbers that are both
/// integers in stored form compare exactly, any other pair as `jsonEq`.
private func untypedEq(_ lhs: JSONValue, _ rhs: JSONValue) -> Bool {
    if let left = storedIntegerText(lhs), let right = storedIntegerText(rhs) {
        return left == right
    }
    return jsonEq(lhs, rhs)
}

private func storedIntegerText(_ value: JSONValue) -> String? {
    switch value {
    case let .int(int): String(int)
    case let .double(double): largeIntegerText(double)
    default: nil
    }
}

private func hasScalarKind(_ ty: FieldType?) -> Bool {
    guard var ty else { return true }
    if case let .optional(inner) = ty {
        ty = inner
    }
    switch ty {
    case .string, .id, .bytes, .number, .int64, .boolean: return true
    default: return false
    }
}

/// Whether a declared field type is `int64` (an `optional<int64>` unwraps to
/// it — mirrors the server's `eq_bind_for` Optional unwrap).
private func isInt64Field(_ ty: FieldType?) -> Bool {
    guard let ty else { return false }
    if case .int64 = ty {
        return true
    }
    if case let .optional(inner) = ty, case .int64 = inner {
        return true
    }
    return false
}

/// Exact `i64::from_str` mirror: an optional `+`/`-` sign then one or more
/// ASCII digits, within the i64 range (validate.ts `parseI64`).
func parseI64(_ text: String) -> Int64? {
    var digits = Substring(text)
    if digits.hasPrefix("-") || digits.hasPrefix("+") {
        digits = digits.dropFirst()
    }
    guard !digits.isEmpty, digits.allSatisfy(isASCIIDigit) else { return nil }
    return Int64(text)
}

/// Mirrors Postgres `doc->>'field'`: the JSON text of the value
/// (validate.ts `docToText`).
func docToText(_ docVal: JSONValue) -> String {
    switch docVal {
    case let .string(string): return string
    case let .int(int): return String(int)
    case let .double(double): return jsNumberString(double)
    case let .bool(bool): return bool ? "true" : "false"
    case .null: return "null"
    case .array, .object:
        let data = (try? JSONEncoder().encode(docVal)) ?? Data()
        return String(data: data, encoding: .utf8) ?? "null"
    }
}

/// Mirrors Postgres `(doc->>'field')::float8`: a number, or a numeric string
/// (validate.ts `docToNumber`). A trimmed empty string is not numeric.
func docToNumber(_ docVal: JSONValue) -> Double? {
    switch docVal {
    case let .int(int): return Double(int)
    case let .double(double): return double.isFinite ? double : nil
    case let .string(string):
        let trimmed = string.trimmingCharacters(in: .whitespaces)
        guard !trimmed.isEmpty, let number = Double(trimmed) else { return nil }
        return number.isFinite ? number : nil
    default: return nil
    }
}

/// The server's text for a number with a fraction: plain shortest decimal down
/// to 0.00001, an unpadded exponent below it.
private func fractionText(_ double: Double) -> String {
    let text = String(double)
    guard let mark = text.range(of: "e-"), let exponent = Int(text[mark.upperBound...]) else {
        return text
    }
    let mantissa = text[..<mark.lowerBound]
    guard abs(double) >= 1e-5 else { return "\(mantissa)e-\(exponent)" }
    let zeros = String(repeating: "0", count: exponent - 1)
    return (double < 0 ? "-0." : "0.") + zeros + mantissa.filter(\.isNumber)
}

/// Numbers with a fraction follow the server; integral doubles print without a
/// fraction (`5.0` is `"5"`, matching `String(5)` in JS and `JSON.stringify`).
func jsNumberString(_ double: Double) -> String {
    if double.isFinite, double != double.rounded() {
        return fractionText(double)
    }
    if double.isFinite, double == double.rounded(), abs(double) < 1e15, let int = Int64(exactly: double) {
        return String(int)
    }
    return String(double)
}

private func compareValues(_ op: FilterLeafOp, _ lhs: String, _ rhs: String) -> Bool {
    switch op {
    case .eq: lhs == rhs
    case .neq: lhs != rhs
    case .gt: lhs > rhs
    case .gte: lhs >= rhs
    case .lt: lhs < rhs
    case .lte: lhs <= rhs
    }
}

private func compareValues(_ op: FilterLeafOp, _ lhs: Double, _ rhs: Double) -> Bool {
    switch op {
    case .eq: lhs == rhs
    case .neq: lhs != rhs
    case .gt: lhs > rhs
    case .gte: lhs >= rhs
    case .lt: lhs < rhs
    case .lte: lhs <= rhs
    }
}

private func compareValues(_ op: FilterLeafOp, _ lhs: Bool, _ rhs: Bool) -> Bool {
    switch op {
    case .eq: lhs == rhs
    case .neq: lhs != rhs
    case .gt: lhs == true && rhs == false
    case .gte: !(lhs == false && rhs == true)
    case .lt: lhs == false && rhs == true
    case .lte: !(lhs == true && rhs == false)
    }
}

private func compareValues(_ op: FilterLeafOp, _ lhs: Int64, _ rhs: Int64) -> Bool {
    switch op {
    case .eq: lhs == rhs
    case .neq: lhs != rhs
    case .gt: lhs > rhs
    case .gte: lhs >= rhs
    case .lt: lhs < rhs
    case .lte: lhs <= rhs
    }
}

// MARK: - Field constraints

/// A JSONValue's numeric content as a Double — the mirror of serde's
/// `as_f64()` (an int carries exact small-integer content, a double its
/// bits; anything else is nil, matching as_f64's None).
private func jsonAsF64(_ value: JSONValue) -> Double? {
    switch value {
    case let .int(int): Double(int)
    case let .double(double): double
    default: nil
    }
}

// swiftlint:disable cyclomatic_complexity function_body_length
/// Write-path constraint check for one present field value — a port of server
/// `schema::value::check_constraints_for_field`. Null never violates; bounds
/// compare inclusively (exact i64 compare on int64 decimal strings);
/// `pattern` is an unanchored regex search. Violations are SCHEMA_VIOLATION
/// naming the field and constraint.
///
/// Known divergence from the server's `regex` crate: the Swift port compiles
/// patterns with `NSRegularExpression` (ICU), whose accepted grammar differs
/// at the edges — ICU accepts lookaround the crate rejects, and a few crate
/// constructs (e.g. possessive quantifiers) fail here. Where the two engines
/// disagree the server's verdict governs in integration; this in-memory port
/// is best-effort consistent, like the TS `RegExp` port.
func checkConstraintsForField(_ table: TableDef, _ field: String, _ value: JSONValue) throws {
    guard let fc = table.constraints?[field] else { return }
    if case .null = value {
        return
    }
    func violate(_ label: String) -> RtDbError {
        RtDbError(
            code: .schemaViolation,
            message: "field '\(field)' violates its '\(label)' constraint"
        )
    }
    let base = table.fields[field].map(stripOptional)
    switch base {
    case .number:
        // Server: as_f64().unwrap_or(NAN) — a non-number never compares
        // (NaN < min is false), so a nil here means "no bound check".
        guard let amount = jsonAsF64(value) else { return }
        if let min = fc.min, amount < min {
            throw violate("min")
        }
        if let max = fc.max, amount > max {
            throw violate("max")
        }
    case .int64:
        // Server parses the decimal-string wire form to i64 and compares
        // exactly (bounds are integer-valued by push validation).
        guard isInt64String(value), case let .string(text) = value, let parsed = Int64(text) else { return }
        let bound: (Double) -> Int64 = { raw in
            if raw >= Double(Int64.max) {
                return Int64.max
            }
            if raw <= Double(Int64.min) {
                return Int64.min
            }
            return Int64(raw)
        }
        if let min = fc.min.map(bound), parsed < min {
            throw violate("min")
        }
        if let max = fc.max.map(bound), parsed > max {
            throw violate("max")
        }
    case .string:
        // Server: as_str().unwrap_or_default() — but a non-string value can
        // never reach here (validateValue runs first in validateDoc), so a
        // guard is behavior-identical.
        guard case let .string(text) = value else { return }
        // Lengths count Unicode scalar values (server `chars().count()`),
        // NOT grapheme clusters — hence unicodeScalars, not String.count.
        let length = text.unicodeScalars.count
        if let lo = fc.minLength, length < lo {
            throw violate("minLength")
        }
        if let hi = fc.maxLength, length > hi {
            throw violate("maxLength")
        }
        if let pattern = fc.pattern {
            // Server: Regex::new(pattern).is_ok_and(|re| re.is_match(s)) —
            // a pattern that fails to compile is a violation, matching the
            // push-time gate that rejects it before any write.
            let matches: Bool
            if let regex = try? NSRegularExpression(pattern: endAnchored(pattern)) {
                let range = NSRange(text.startIndex..., in: text)
                matches = regex.firstMatch(in: text, range: range) != nil
            } else {
                matches = false
            }
            if !matches {
                throw violate("pattern")
            }
        }
    default:
        break
    }
}

// swiftlint:enable cyclomatic_complexity function_body_length

/// Rewrites each anchoring `$` to `\z`: ICU's `$` also matches before a final
/// line terminator, the server's does not. Escaped `$`, character classes and
/// multiline-mode patterns are left alone.
private func endAnchored(_ pattern: String) -> String {
    if pattern.range(of: #"\(\?[a-zA-Z]*m"#, options: .regularExpression) != nil {
        return pattern
    }
    var out = ""
    var depth = 0
    var escaped = false
    var classHead = false
    for char in pattern {
        if escaped {
            escaped = false
            classHead = false
            out.append(char)
            continue
        }
        // A `]` first in a class (after an optional `^`) is a literal.
        if classHead, char == "^" || char == "]" {
            classHead = char == "^"
            out.append(char)
            continue
        }
        classHead = false
        switch char {
        case "\\":
            escaped = true
        case "[":
            depth += 1
            classHead = true
        case "]" where depth > 0:
            depth -= 1
        case "$" where depth == 0:
            out += "\\z"
            continue
        default:
            break
        }
        out.append(char)
    }
    return out
}
