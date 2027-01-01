import Foundation

// MARK: - Destructive-change detection

// Mirrors ts-client/src/in_memory/migrate.ts — the schema-migration engine
// for the in-memory engine: destructive-change detection, `onDelete` push
// validation, and the migration-directive interpreter (mirrors
// rust-client/src/in_memory/migrate.rs; one function per directive kind).

/// Returns the values a finite literal-union (or lone literal) accepts,
/// mirroring server `schema::literal_set` (migrate.ts `literalSet`): a lone
/// `literal` yields its single value; a `union` yields its variants' literal
/// values only when EVERY variant is a literal (and the union is non-empty).
/// Returns nil for any type that is not a finite set and cannot widen.
func literalSet(_ ty: FieldType) -> [JSONValue]? {
    switch ty {
    case let .literal(value):
        return [value]
    case let .union(variants):
        guard !variants.isEmpty else { return nil }
        var values: [JSONValue] = []
        for variant in variants {
            guard case let .literal(value) = variant else { return nil }
            values.append(value)
        }
        return values
    default:
        return nil
    }
}

/// True iff every value accepted by `old` is also accepted by `next` — a port
/// of server `schema::is_widening_of` (migrate.ts `isWideningOf`). Two
/// widenings are recognized: finite literal sets (a superset growth) and
/// object-shape widening — adding `optional` fields to a nested object shape
/// inside `array<object>` elements (or a directly-nested `object` field),
/// see `isObjectShapeWidening`.
func isWideningOf(_ old: FieldType, _ next: FieldType) -> Bool {
    var literalWidening = false
    if let oldValues = literalSet(old), let newValues = literalSet(next) {
        literalWidening = oldValues.allSatisfy { value in
            newValues.contains { jsonEq($0, value) }
        }
    }
    return literalWidening || isObjectShapeWidening(old, next)
}

/// The object-shape half of `isWideningOf` — a port of server
/// `schema::is_object_shape_widening`: `array` recurses into the element (one
/// layer — enough for `array<object>`), `object` accepts only when every field
/// present in `old` is still present in `next` and itself unchanged or a safe
/// widening, and every field only in `next` is `optional` (so objects stored
/// before the push still validate). Anything else is not an object-shape
/// widening.
func isObjectShapeWidening(_ old: FieldType, _ next: FieldType) -> Bool {
    switch (old, next) {
    case let (.array(oldElement), .array(newElement)):
        return isObjectShapeWidening(oldElement, newElement)
    case let (.object(oldFields), .object(newFields)):
        let existingUnchangedOrWidened = oldFields.allSatisfy { name, oldTy in
            guard let newTy = newFields[name] else { return false }
            return stripOnDelete(newTy) == stripOnDelete(oldTy) || isWideningOf(oldTy, newTy)
        }
        let addedFieldsOptional = newFields.allSatisfy { name, newTy in
            oldFields[name] != nil
                || {
                    if case .optional = newTy {
                        true
                    } else {
                        false
                    }
                }()
        }
        return existingUnchangedOrWidened && addedFieldsOptional
    default:
        return false
    }
}

// swiftlint:disable cyclomatic_complexity function_body_length
/// Rejects destructive schema changes — a port of server
/// `ddl::detect_destructive_changes` (migrate.ts `detectDestructiveChanges`).
/// A second push may only ADD tables, fields, and indexes; removing or
/// retyping any existing table/field/index is a BAD_REQUEST with the server's
/// message. Field types compare after stripping `onDelete` actions (FM-33:
/// adding or changing an action is additive), and a field-type change is
/// accepted when it is a safe widening.
public func detectDestructiveChanges(_ oldSchema: SchemaDef, _ newSchema: SchemaDef) throws {
    for (tableName, oldTable) in oldSchema.tables {
        guard let newTable = newSchema.tables[tableName] else {
            throw RtDbError(code: .badRequest, message: "removed table '\(tableName)'")
        }
        for (fieldName, oldFieldType) in oldTable.fields {
            guard let newFieldType = newTable.fields[fieldName] else {
                throw RtDbError(
                    code: .badRequest, message: "removed field '\(tableName).\(fieldName)'"
                )
            }
            let changed = stripOnDelete(newFieldType) != stripOnDelete(oldFieldType)
            if changed, !isWideningOf(oldFieldType, newFieldType) {
                throw RtDbError(
                    code: .badRequest, message: "changed type of field '\(tableName).\(fieldName)'"
                )
            }
        }
        for oldIndex in oldTable.indexes ?? [] {
            guard let newIndex = (newTable.indexes ?? []).first(where: { $0.name == oldIndex.name })
            else {
                throw RtDbError(code: .badRequest, message: "removed index '\(oldIndex.name)'")
            }
            if newIndex.fields != oldIndex.fields {
                throw RtDbError(
                    code: .badRequest, message: "changed fields of index '\(oldIndex.name)'"
                )
            }
            if newIndex.search != oldIndex.search {
                throw RtDbError(
                    code: .badRequest,
                    message: "changed kind of index '\(oldIndex.name)' (btree <-> search)"
                )
            }
            if newIndex.vector != oldIndex.vector {
                throw RtDbError(
                    code: .badRequest, message: "changed vector spec of index '\(oldIndex.name)'"
                )
            }
            if newIndex.unique != oldIndex.unique {
                throw RtDbError(
                    code: .badRequest, message: "changed uniqueness of index '\(oldIndex.name)'"
                )
            }
            if newIndex.whereClause != oldIndex.whereClause {
                throw RtDbError(
                    code: .badRequest,
                    message: "changed partial predicate of index '\(oldIndex.name)'"
                )
            }
            if newIndex.language != oldIndex.language {
                throw RtDbError(
                    code: .badRequest,
                    message: "changed language of search index '\(oldIndex.name)'"
                )
            }
        }
    }
}

// swiftlint:enable cyclomatic_complexity function_body_length

/// FM-30: grandfathers `trgm` on `next` for any search index that was already
/// a search index in `old` (i.e. predates the `trgm` flag) and did not
/// explicitly declare `trgm` on this push — a port of core
/// `engine::grandfather_trgm`. Mutates `next` in place; a no-op when `old` is
/// nil (first-ever push) or for a table/index absent from `old` (a genuinely
/// new search index stays opt-in). Idempotent.
///
/// Must run BEFORE `detectDestructiveChanges` (which deliberately does NOT
/// compare `trgm`, a create-time-only flag like `softDelete`) so old and new
/// agree on it by the time that comparison runs, and before `next` is stored
/// as the engine's schema, so the flip is persisted rather than recomputed at
/// query time.
func grandfatherTrgm(old: SchemaDef?, next: inout SchemaDef) {
    guard let old else { return }
    for (tableName, oldTable) in old.tables {
        guard var indexes = next.tables[tableName]?.indexes else { continue }
        // A trigram index over more than 32 columns cannot be built.
        for idx in indexes.indices where indexes[idx].search && !indexes[idx].trgm && indexes[idx].fields.count <= 32 {
            let wasSearch = (oldTable.indexes ?? []).contains {
                $0.name == indexes[idx].name && $0.search
            }
            if wasSearch {
                indexes[idx].trgm = true
            }
        }
        next.tables[tableName]?.indexes = indexes
    }
}

// MARK: - Push-time validation

/// Server `validate_column_count`: Postgres takes at most 1600 table columns —
/// the four fixed ones, `deleted_at` under soft delete, one per indexed field
/// (a vector index's filter fields) and one generated column per search or
/// vector index.
private func validateColumnCount(_ table: TableDef, _ tableName: String) throws {
    var indexedFields = Set<String>()
    var generated = 0
    for index in table.indexes ?? [] {
        if let vector = index.vector {
            indexedFields.formUnion(vector.filterFields)
        } else {
            indexedFields.formUnion(index.fields)
        }
        if index.search || index.vector != nil {
            generated += 1
        }
    }
    let columns = 4 + (table.softDelete ? 1 : 0) + indexedFields.count + generated
    if columns > 1600 {
        throw RtDbError(
            code: .schemaViolation,
            message: "table '\(tableName)': at most 1600 columns (counted \(columns))"
        )
    }
}

// swiftlint:disable cyclomatic_complexity function_body_length
/// Push-time schema validation — the TTL, updatedAtField, autoIncrementField,
/// and index-field rules of server `schema::validate` (migrate.ts
/// `validateSchema`): index fields must be declared and indexable, search
/// indexes must cover text fields, a TTL must name a numeric field carrying a
/// single-field, non-unique, non-partial btree index, an `updatedAtField`
/// must name a declared numeric field differing from `ttl.field`, and an
/// `autoIncrementField` must name a declared `int64` field differing from
/// both, and per-field write `constraints` must sit on declared fields of
/// the right type with compiling patterns (server `validate_constraints`).
/// A table may not hold more than 1600 columns (`validateColumnCount`).
/// Deliberately a subset — identifier formats and `defaults` shapes stay
/// server-side (`onDelete` has its own `validateOnDelete` pass).
public func validateSchema(_ schema: SchemaDef) throws {
    for (tableName, table) in schema.tables {
        // `olderThan` is by-query-only: an `authorize` predicate is
        // push-validated with `allow_relative_time = false` (server
        // `validate_structure`) — a row-visibility predicate is evaluated per
        // write/read, never at a by-query execution time.
        if let authorize = table.authorize {
            try rejectRelativeTimeFilter(
                authorize, code: .schemaViolation,
                "olderThan filter is only allowed in patchByQuery/deleteByQuery filters"
            )
        }
        for fieldType in table.fields.values {
            try validateFieldStructure(fieldType)
        }
        try rejectDuplicateIndexNames(table, tableName)
        for index in table.indexes ?? [] {
            if index.fields.isEmpty {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "index '\(index.name)' on table '\(tableName)' has no fields"
                )
            }
            // A partial-index predicate is baked into DDL as a literal (server
            // `compile_filter_literal` at push) — an execution-time-relative
            // cutoff has no static meaning there.
            if let predicate = index.whereClause {
                try rejectRelativeTimeFilter(
                    predicate, code: .badRequest,
                    "olderThan filter is not allowed in a partial-index predicate"
                )
            }
            if let predicate = index.whereClause {
                var unknown: String?
                walkFilterExprFieldNames(predicate) { name in
                    if unknown == nil, table.fields[name] == nil {
                        unknown = name
                    }
                }
                if let unknown {
                    throw RtDbError(
                        code: .badRequest, message: "filter references unknown field '\(unknown)'"
                    )
                }
            }
            // A vector index's `fields[0]` is a Vector column, not
            // btree-indexable — the server validates vector specs in their
            // own branch and skips the per-field loop.
            if let vector = index.vector {
                if vector.dimensions > 2000 {
                    throw RtDbError(
                        code: .schemaViolation,
                        message: "index '\(index.name)': a vector index supports at most 2000 dimensions"
                    )
                }
                continue
            }
            // Server `validate_indexes`: Postgres takes 32 index columns, and
            // a non-unique btree also carries `created_at`.
            let limit = index.unique || index.search ? 32 : 31
            if !index.search || index.trgm, index.fields.count > limit {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "index '\(index.name)': at most \(limit) fields"
                )
            }
            try rejectDuplicateIndexFields(index, tableName)
            for fieldName in index.fields {
                guard let fieldType = table.fields[fieldName] else {
                    throw RtDbError(
                        code: .schemaViolation,
                        message: "index '\(index.name)' on table '\(tableName)' references "
                            + "unknown field '\(fieldName)'"
                    )
                }
                let pg = try indexColumnType(fieldType).pg
                if index.search, pg != .text {
                    throw RtDbError(
                        code: .schemaViolation,
                        message: "search index '\(index.name)' on table '\(tableName)' has "
                            + "non-text field '\(fieldName)'"
                    )
                }
            }
        }
        try validateColumnCount(table, tableName)
        if let ttl = table.ttl {
            guard let fieldType = table.fields[ttl.field] else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "ttl.field '\(ttl.field)' is not a declared field"
                )
            }
            // No optional unwrap — the server's TTL check types the declared
            // field directly, exactly as the TS harness does.
            let tag = fieldTypeTag(fieldType)
            guard tag == "number" || tag == "int64" else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "ttl.field '\(ttl.field)' must be a number or bigint field"
                )
            }
            let hasTtlIndex = (table.indexes ?? []).contains { index in
                !index.search && index.vector == nil && !index.unique && index.whereClause == nil
                    && index.fields.count == 1 && index.fields[0] == ttl.field
            }
            guard hasTtlIndex else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "ttl.field '\(ttl.field)' requires a single-field, non-unique, "
                        + "non-partial btree index on it"
                )
            }
            if let duration = ttl.defaultDurationMs, duration <= 0 {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "ttl.defaultDurationMs must be greater than 0"
                )
            }
        }
        if let field = table.updatedAtField {
            guard let fieldType = table.fields[field] else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "updatedAtField '\(field)' is not a declared field"
                )
            }
            let tag = fieldTypeTag(fieldType)
            guard tag == "number" || tag == "int64" else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "updatedAtField '\(field)' must be a number or bigint field"
                )
            }
            if let ttl = table.ttl, ttl.field == field {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "updatedAtField '\(field)' must differ from ttl.field (both "
                        + "stamps write unconditionally; a shared field would drop the expiry)"
                )
            }
        }
        if let field = table.autoIncrementField {
            guard let fieldType = table.fields[field] else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "autoIncrementField '\(field)' is not a declared field"
                )
            }
            // Exactly int64 (server `validate_auto_increment`): the counter
            // produces int64 — a `number` would lose precision, an
            // `optional` would admit a missing counter.
            let tag = fieldTypeTag(fieldType)
            guard tag == "int64" else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "autoIncrementField '\(field)' must be an int64 field"
                )
            }
            if let ttl = table.ttl, ttl.field == field {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "autoIncrementField '\(field)' must differ from ttl.field "
                        + "(the ttl reaper would delete counter rows)"
                )
            }
            if let updatedAt = table.updatedAtField, updatedAt == field {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "autoIncrementField '\(field)' must differ from updatedAtField "
                        + "(the timestamp would overwrite the counter on every write)"
                )
            }
        }
        // ENH-028: computed-field rules (server `validate_structure` ->
        // `validate_computed`) — declared keys, non-stamped targets, declared
        // non-computed references, marker-free `caseExpr` whens, static-kind
        // fit, and authorize independence. BAD_REQUEST, matching the server
        // (the corpus pushError cases pin the code).
        try validateComputedTable(table, tableName)
        // Per-field write constraints (server `validate_constraints`): every
        // key names a declared field, `min`/`max` sit only on number/int64
        // (integer bounds on int64), `minLength`/`maxLength`/`pattern` only
        // on string, bounds don't cross, and `pattern` compiles. Violations
        // are SCHEMA_VIOLATION naming the field.
        try validateConstraintsTable(table, tableName)
    }
}

/// The structure rules of server `schema::validate_field_type`: no `optional`
/// directly in `optional` and no `union` without variants, at any depth.
private func validateFieldStructure(_ ty: FieldType) throws {
    var children: [FieldType] = []
    switch ty {
    case let .optional(inner):
        if case .optional = inner {
            throw RtDbError(
                code: .schemaViolation, message: "optional cannot directly wrap another optional"
            )
        }
        children = [inner]
    case let .union(variants):
        if variants.isEmpty {
            throw RtDbError(code: .schemaViolation, message: "union must have at least one variant")
        }
        children = variants
    case let .array(element):
        children = [element]
    case let .object(fields):
        children = Array(fields.values)
    case let .record(value):
        children = [value]
    default:
        break
    }
    try children.forEach(validateFieldStructure)
}

private func rejectDuplicateIndexNames(_ table: TableDef, _ tableName: String) throws {
    var seen: Set<String> = []
    for index in table.indexes ?? [] where !seen.insert(index.name.lowercased()).inserted {
        throw RtDbError(
            code: .schemaViolation,
            message: "table '\(tableName)' has duplicate index name '\(index.name)' (case-insensitive)"
        )
    }
}

private func rejectDuplicateIndexFields(_ index: IndexDef, _ tableName: String) throws {
    var seen: Set<String> = []
    for fieldName in index.fields where !seen.insert(fieldName).inserted {
        throw RtDbError(
            code: .schemaViolation,
            message: "index '\(index.name)' on table '\(tableName)' has duplicate field '\(fieldName)'"
        )
    }
}

/// Strips `Optional` layers to the base type — the shared seam between
/// push-time `validateConstraintsEntry` and the write path's
/// `checkConstraintsForField` (server `strip_optional`).
func stripOptional(_ ty: FieldType) -> FieldType {
    var ty = ty
    while case let .optional(inner) = ty {
        ty = inner
    }
    return ty
}

/// Push-time validation of ONE constraints entry against its field's type —
/// a port of server `schema::value::validate_constraints_entry`. The base
/// type (after `Optional` unwrapping) must be `number`/`int64` for
/// `min`/`max`, `string` for `minLength`/`maxLength`/`pattern`; a misapplied
/// constraint is a SCHEMA_VIOLATION naming the field. `pattern` must compile
/// under the host engine (NSRegularExpression/ICU here — see the divergence
/// note on `checkConstraintsForField`; the server compiles with the `regex`
/// crate). Enforces `min <= max` and `minLength <= maxLength` when both ends
/// are declared.
func validateConstraintsEntry(
    _ field: String, _ fieldType: FieldType, _ fc: FieldConstraints
) throws {
    let base = stripOptional(fieldType)
    let boundsOk = switch base {
    case .number, .int64: true
    default: false
    }
    for (label, bound) in [("min", fc.min), ("max", fc.max)] {
        guard bound != nil else { continue }
        if !boundsOk {
            throw RtDbError(
                code: .schemaViolation,
                message: "constraints on field '\(field)': '\(label)' is legal only "
                    + "on number/int64 fields"
            )
        }
        if case .int64 = base, let bound,
           bound.truncatingRemainder(dividingBy: 1) != 0 {
            throw RtDbError(
                code: .schemaViolation,
                message: "constraints on field '\(field)': '\(label)' bound must be "
                    + "an integer on an int64 field"
            )
        }
    }
    let stringOk = switch base {
    case .string: true
    default: false
    }
    for (label, present) in [
        ("minLength", fc.minLength != nil),
        ("maxLength", fc.maxLength != nil),
        ("pattern", fc.pattern != nil)
    ] {
        if present, !stringOk {
            throw RtDbError(
                code: .schemaViolation,
                message: "constraints on field '\(field)': '\(label)' is legal only "
                    + "on string fields"
            )
        }
    }
    if let min = fc.min, let max = fc.max, min > max {
        throw RtDbError(
            code: .schemaViolation,
            message: "constraints on field '\(field)': 'min' exceeds 'max'"
        )
    }
    if let minLength = fc.minLength, let maxLength = fc.maxLength, minLength > maxLength {
        throw RtDbError(
            code: .schemaViolation,
            message: "constraints on field '\(field)': 'minLength' exceeds 'maxLength'"
        )
    }
    if let pattern = fc.pattern {
        do {
            // Validate compile only (same check the server runs at push time).
            _ = try NSRegularExpression(pattern: pattern)
        } catch {
            throw RtDbError(
                code: .schemaViolation,
                message: "constraints on field '\(field)': invalid pattern: \(error)"
            )
        }
    }
}

/// Push-time constraints validation for one table — a port of server
/// `TableDefExt::validate_constraints`: every key names a declared field,
/// then `validateConstraintsEntry` checks the entry against the field's
/// type. Violations are SCHEMA_VIOLATION naming the field.
func validateConstraintsTable(_ table: TableDef, _ tableName: String) throws {
    for (field, fc) in table.constraints ?? [:] {
        guard let fieldType = table.fields[field] else {
            throw RtDbError(
                code: .schemaViolation,
                message: "constraints key '\(field)' is not a declared field "
                    + "of table '\(tableName)'"
            )
        }
        try validateConstraintsEntry(field, fieldType, fc)
    }
}

// swiftlint:enable cyclomatic_complexity function_body_length

/// Strips `onDelete` from id fields, recursing through every compositor — a
/// port of server `schema::strip_on_delete` (migrate.ts `stripOnDelete`), so
/// adding or changing an action never counts as a destructive field-type
/// change.
func stripOnDelete(_ ty: FieldType) -> FieldType {
    switch ty {
    case let .id(table, onDelete):
        onDelete != nil ? .id(table: table, onDelete: nil) : ty
    case let .optional(inner):
        .optional(inner: stripOnDelete(inner))
    case let .union(variants):
        .union(variants: variants.map(stripOnDelete))
    case let .array(element):
        .array(element: stripOnDelete(element))
    case let .object(fields):
        .object(fields: fields.mapValues(stripOnDelete))
    case let .record(value):
        .record(value: stripOnDelete(value))
    default:
        ty
    }
}

/// True iff an id field carrying `onDelete` appears anywhere in `ty` (at any
/// nesting depth) — the probe behind the FM-33 push rule that confines
/// `onDelete` to a top-level id or optional-id field (migrate.ts
/// `fieldHasNestedOnDelete`).
private func fieldHasNestedOnDelete(_ ty: FieldType) -> Bool {
    switch ty {
    case let .id(_, onDelete):
        onDelete != nil
    case let .optional(inner):
        fieldHasNestedOnDelete(inner)
    case let .union(variants):
        variants.contains(where: fieldHasNestedOnDelete)
    case let .array(element):
        fieldHasNestedOnDelete(element)
    case let .object(fields):
        fields.values.contains(where: fieldHasNestedOnDelete)
    case let .record(value):
        fieldHasNestedOnDelete(value)
    default:
        false
    }
}

/// The top-level id declaration under `ty` (an `optional` wrapper unwraps),
/// when it carries an `onDelete` action — nil otherwise (migrate.ts's inline
/// `topId?.onDelete` probe).
private func onDeleteDeclaration(_ ty: FieldType) -> (table: String, action: OnDeleteAction)? {
    var inner = ty
    if case let .optional(wrapped) = inner {
        inner = wrapped
    }
    if case let .id(table, onDelete) = inner, let action = onDelete {
        return (table, action)
    }
    return nil
}

// swiftlint:disable cyclomatic_complexity
/// Validates `onDelete` declarations at push time — a port of server
/// `schema::validate_on_delete` (FM-33; migrate.ts `validateOnDelete`). An
/// action is legal only on a top-level `id` field (or one `optional` wrapping
/// it — required for `setNull`); the referencing field needs a single-field,
/// non-unique, non-partial btree index; and the referenced table must exist.
public func validateOnDelete(_ schema: SchemaDef) throws {
    for (tableName, table) in schema.tables {
        for (fieldName, fieldTy) in table.fields {
            guard let declaration = onDeleteDeclaration(fieldTy) else {
                if fieldHasNestedOnDelete(fieldTy) {
                    throw RtDbError(
                        code: .schemaViolation,
                        message: "field '\(fieldName)' on table '\(tableName)': onDelete is "
                            + "legal only on a top-level id or optional-id field"
                    )
                }
                continue
            }
            if declaration.action == .setNull {
                var isOptional = false
                if case .optional = fieldTy {
                    isOptional = true
                }
                guard isOptional else {
                    throw RtDbError(
                        code: .schemaViolation,
                        message: "onDelete 'setNull' requires the id field to be optional"
                    )
                }
            }
            let hasIndex = (table.indexes ?? []).contains { index in
                !index.search && index.vector == nil && !index.unique && index.whereClause == nil
                    && index.fields.count == 1 && index.fields[0] == fieldName
            }
            guard hasIndex else {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "onDelete field '\(fieldName)' on table '\(tableName)' requires a "
                        + "single-field, non-unique, non-partial btree index on it"
                )
            }
        }
    }
    // Second pass (server order): every referenced table must exist.
    for (tableName, table) in schema.tables {
        for (fieldName, fieldTy) in table.fields {
            guard let declaration = onDeleteDeclaration(fieldTy) else { continue }
            if schema.tables[declaration.table] == nil {
                throw RtDbError(
                    code: .schemaViolation,
                    message: "onDelete field '\(fieldName)' on table '\(tableName)' references "
                        + "unknown table '\(declaration.table)'"
                )
            }
        }
    }
}

// swiftlint:enable cyclomatic_complexity

/// The `onDelete` action `ty` declares against `parentTable`, if any — a port
/// of server `txn::on_delete_ref` (migrate.ts `onDeleteRef`). Only a top-level
/// id (or one `optional` wrapping it) can carry one; push validation keeps
/// every other shape from reaching this walk.
public func onDeleteRef(_ ty: FieldType, _ parentTable: String) -> OnDeleteAction? {
    if case let .id(table, onDelete) = ty {
        return table == parentTable ? onDelete : nil
    }
    if case let .optional(inner) = ty {
        return onDeleteRef(inner, parentTable)
    }
    return nil
}

// MARK: - Computed-field push validation (ENH-028)

/// The statically-known result kind of a `ValueExpr`, for the computed-field
/// push check (server `StaticKind`). nil means the result kind varies by
/// input — `field` (text extraction of any JSON value), `coalesce`/`caseExpr`
/// (whichever branch wins), and the null / object / array literals whose
/// runtime `validateDoc` check is the only guard.
private enum ComputedStaticKind: Equatable {
    case string
    case number
    case int64
    case boolean

    /// The sample value the field's type must accept (server: "s" / 1 / "42" / true).
    var sample: JSONValue {
        switch self {
        case .string: .string("s")
        case .number: .int(1)
        case .int64: .string("42")
        case .boolean: .bool(true)
        }
    }

    /// The kind's name in the rejection message (server `as_str`).
    var name: String {
        switch self {
        case .string: "a string"
        case .number: "a number"
        case .int64: "an int64"
        case .boolean: "a boolean"
        }
    }
}

private func inferStaticKind(_ ve: ValueExpr) -> ComputedStaticKind? {
    switch ve {
    case .field, .coalesce, .caseExpr:
        nil
    case let .literal(value):
        switch value {
        case .string: .string
        case .int, .double: .number
        case .bool: .boolean
        case .null, .array, .object: nil
        }
    case .concat, .lower, .upper, .trim, .cast(_, .toString):
        .string
    case .add, .sub, .mul, .div, .cast(_, .toNumber), .now:
        .number
    // RT-164: toInt64 exists precisely to fill int64 fields — its runtime result
    // feeds cast_to_int64, a JSON integer — so it classifies as the int64 kind
    // (NOT number, which no int64 field accepts).
    case .cast(_, .toInt64):
        .int64
    case .cast(_, .toBoolean):
        .boolean
    }
}

/// Whether a filter value is a principal marker — `{"$user":true}` or
/// `{"$email":true}` (server `is_principal_marker`).
private func isPrincipalMarker(_ value: JSONValue) -> Bool {
    guard case let .object(map) = value, map.count == 1 else {
        return false
    }
    if case .bool(true)? = map["$user"] {
        return true
    }
    if case .bool(true)? = map["$email"] {
        return true
    }
    return false
}

/// Rejects the execution-time-relative `olderThan` leaf anywhere in `expr` —
/// the `allow_relative_time = false` mode of the server's
/// `validate_filter_expr_fields` at its push-time call sites: `authorize`
/// predicates (`validate_structure` — SCHEMA_VIOLATION), computed `case`
/// whens (`validate_computed_case_whens`, mapped to BAD_REQUEST), and
/// partial-index `where` predicates (DDL compile — BAD_REQUEST with its own
/// message). The sites surface different codes/messages; the caller supplies
/// both.
private func rejectRelativeTimeFilter(
    _ expr: FilterExpr, code: ErrorCode, _ message: String
) throws {
    switch expr {
    case let .and(exprs), let .or(exprs):
        for subExpr in exprs {
            try rejectRelativeTimeFilter(subExpr, code: code, message)
        }
    case let .not(inner):
        try rejectRelativeTimeFilter(inner, code: code, message)
    case .olderThan:
        throw RtDbError(code: code, message: message)
    case .eq, .neq, .gt, .gte, .lt, .lte, .inValues, .contains, .exists:
        break
    }
}

/// Walks a computed expression's `caseExpr` nodes rejecting principal markers
/// in every `when` filter — computed exprs run on every write with no
/// interactive principal, so a `$user`/`$email` marker has no value to
/// resolve (server `validate_computed_case_whens`). Also rejects `olderThan`
/// (the walker's `allow_relative_time = false` mode) — a case-when is
/// evaluated per write, not at execution time. Branch bodies recurse so a
/// `caseExpr` nested inside a `then`/`otherwise` is covered.
private func validateComputedCaseWhens(_ ve: ValueExpr) throws {
    switch ve {
    case let .caseExpr(whens, otherwise):
        for cw in whens {
            try rejectPrincipalMarkers(cw.when)
            try rejectRelativeTimeFilter(
                cw.when, code: .badRequest,
                "olderThan filter is only allowed in patchByQuery/deleteByQuery filters"
            )
            try validateComputedCaseWhens(cw.then)
        }
        try validateComputedCaseWhens(otherwise)
    case let .concat(parts), let .coalesce(parts):
        for part in parts {
            try validateComputedCaseWhens(part)
        }
    case let .add(left, right), let .sub(left, right),
         let .mul(left, right), let .div(left, right):
        try validateComputedCaseWhens(left)
        try validateComputedCaseWhens(right)
    case let .lower(value), let .upper(value), let .trim(value), let .cast(value, _):
        try validateComputedCaseWhens(value)
    case .field, .literal, .now:
        break
    }
}

/// Rejects a principal marker in any leaf VALUE position of a filter
/// (eq/neq/gt/gte/lt/lte/contains values and `in` values) — the
/// marker-rejecting mode of the server's `validate_filter_expr_fields`.
private func rejectPrincipalMarkers(_ expr: FilterExpr) throws {
    switch expr {
    case let .eq(field, value), let .neq(field, value), let .gt(field, value),
         let .gte(field, value), let .lt(field, value), let .lte(field, value),
         let .contains(field, value):
        if isPrincipalMarker(value) {
            throw RtDbError(
                code: .badRequest,
                message: "principal markers ({\"$user\":true}/{\"$email\":true}) are not "
                    + "allowed in client filters (field '\(field)')"
            )
        }
    case let .inValues(field, values):
        for value in values where isPrincipalMarker(value) {
            throw RtDbError(
                code: .badRequest,
                message: "principal markers ({\"$user\":true}/{\"$email\":true}) are not "
                    + "allowed in client filters (field '\(field)')"
            )
        }
    case let .and(exprs), let .or(exprs):
        for subExpr in exprs {
            try rejectPrincipalMarkers(subExpr)
        }
    case let .not(expr):
        try rejectPrincipalMarkers(expr)
    case .exists, .olderThan:
        break
    }
}

// swiftlint:disable cyclomatic_complexity function_body_length
/// Computed-field push validation — a port of server
/// `schema::TableDef::validate_computed`. Rules, in order:
/// 1. every `computed` key names a declared field;
/// 2. the key is not one of the server-stamped declaration fields
///    (`ownerField`/`collaboratorsField`/`autoIncrementField`);
/// 3. every field the expression references (including `caseExpr.when` filter
///    fields) is declared and not itself computed (no chained or cyclic
///    evaluation);
/// 4. `caseExpr.when` filters reject principal markers;
/// 5. when the expression's result kind is statically known, the field's type
///    must accept a value of that kind (int64 accepts a String kind — a
///    decimal-string possibility — but never a Number kind);
/// 6. the table's `authorize` predicate references no computed field (authorize
///    runs pre-stamp on the insert paths, so such a predicate would evaluate
///    forgeable client input).
func validateComputedTable(_ table: TableDef, _ tableName: String) throws {
    for (field, expr) in table.computed {
        if table.fields[field] == nil {
            throw RtDbError(
                code: .badRequest,
                message: "computed field '\(tableName).\(field)' is not a declared field"
            )
        }
        if table.ownerField == field {
            throw RtDbError(
                code: .badRequest,
                message: "computed field '\(tableName).\(field)' must not be the table's "
                    + "ownerField"
            )
        }
        if table.collaboratorsField == field {
            throw RtDbError(
                code: .badRequest,
                message: "computed field '\(tableName).\(field)' must not be the table's "
                    + "collaboratorsField"
            )
        }
        if table.autoIncrementField == field {
            throw RtDbError(
                code: .badRequest,
                message: "computed field '\(tableName).\(field)' must not be the table's "
                    + "autoIncrementField"
            )
        }
        // First offense wins; the walk covers `field` nodes and every
        // `caseExpr.when` filter field.
        var offender: String?
        walkValueExprFields(expr) { referenced in
            guard offender == nil else {
                return
            }
            if table.fields[referenced] == nil {
                offender = "computed field '\(tableName).\(field)' references undeclared "
                    + "field '\(referenced)'"
            } else if table.computed[referenced] != nil {
                offender = "computed field '\(tableName).\(field)' references computed "
                    + "field '\(referenced)' (computed fields may not reference each other)"
            }
        }
        if let message = offender {
            throw RtDbError(code: .badRequest, message: message)
        }
        try validateComputedCaseWhens(expr)
        if let kind = inferStaticKind(expr) {
            // `validateValue` is the wire contract, but int64's wire form is a
            // decimal STRING: a Number-kind result can never validate
            // (arithmetic yields JSON numbers), while a String-kind one can
            // ("42") — decimal-ness stays a runtime `validateDoc` check.
            // Optional unwrapping admits the nullable spelling. Rule 1 above
            // guarantees the key is declared.
            guard let declared = table.fields[field] else {
                return
            }
            var inner = declared
            while case let .optional(wrapped) = inner {
                inner = wrapped
            }
            let accepts = validateValue(declared, kind.sample)
                || (inner == .int64 && kind == .string)
            if !accepts {
                throw RtDbError(
                    code: .badRequest,
                    message: "computed field '\(tableName).\(field)' produces \(kind.name), "
                        + "which the field type does not accept"
                )
            }
        }
    }
    // Rule 6: authorize runs pre-stamp on the insert paths, so a predicate
    // over a computed field would read client input.
    if let authorize = table.authorize {
        var offender: String?
        walkFilterExprFieldNames(authorize) { referenced in
            if offender == nil, table.computed[referenced] != nil {
                offender = referenced
            }
        }
        if let field = offender {
            throw RtDbError(
                code: .badRequest,
                message: "computed field '\(tableName).\(field)' must not be referenced by "
                    + "the table's authorize predicate (authorize predicates may not "
                    + "reference computed fields)"
            )
        }
    }
}

// swiftlint:enable cyclomatic_complexity function_body_length

/// Validates every table's computed-field map — the schema-level entry point
/// behind `validateSchema`'s per-table pass, also called by the engine's
/// `migrate` after directive folding so a `changeType` that invalidates a
/// computed entry fails at plan time (server `schema::validate_computed`,
/// called from `plan_migration`).
public func validateComputed(_ schema: SchemaDef) throws {
    for (tableName, table) in schema.tables {
        try validateComputedTable(table, tableName)
    }
}

// MARK: - Casts

/// True iff `cast` can coerce from `old` — a port of server
/// `migrate::cast_valid_for` (migrate.ts `castValidFor`).
func castValidFor(_ cast: Cast, _ old: FieldType) -> Bool {
    let tag = fieldTypeTag(old)
    switch cast {
    case .toString:
        return tag == "string" || tag == "number" || tag == "boolean" || tag == "int64"
    case .toNumber:
        return tag == "string" || tag == "boolean" || tag == "int64"
    case .toInt64:
        return tag == "string" || tag == "number"
    case .toBoolean:
        return tag == "string" || tag == "number"
    }
}

/// The finite decimal texts the server's `str::parse::<f64>` reads: ASCII
/// digits, no blanks or hex (`Double(String)` alone reads both).
private let decimalTextPattern = #"\A[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?\z"#

// swiftlint:disable cyclomatic_complexity
/// Pure coercion mirroring server `migrate::coerce_value` (migrate.ts
/// `coerceValue`). Returns nil when the value cannot be coerced under `cast` —
/// the caller then substitutes a (coerced) default or raises a row-named
/// BAD_REQUEST. `toInt64` emits the canonical decimal-string wire form;
/// `toNumber` emits a JSON number.
func coerceValue(_ cast: Cast, _ value: JSONValue) -> JSONValue? {
    switch cast {
    case .toString:
        switch value {
        case let .string(string): return .string(string)
        case let .int(int): return .string(String(int))
        case let .double(double): return .string(jsNumberString(double))
        case let .bool(bool): return .string(bool ? "true" : "false")
        default: return nil
        }
    case .toNumber:
        switch value {
        case let .string(string):
            guard string.range(of: decimalTextPattern, options: .regularExpression) != nil,
                  let number = Double(string), number.isFinite else { return nil }
            return jsonNumber(number)
        case let .int(int): return .int(int)
        case let .double(double): return .double(double)
        case let .bool(bool): return .int(bool ? 1 : 0)
        default: return nil
        }
    case .toInt64:
        switch value {
        case let .string(string):
            // `isInt64String` validates the canonical decimal form and the
            // i64 range; the value passes through unchanged.
            return isInt64String(value) ? .string(string) : nil
        case let .int(int):
            return .string(String(int))
        case let .double(double):
            guard double == double.rounded(), double.isFinite, let int = Int64(exactly: double) else { return nil }
            return .string(String(int))
        default: return nil
        }
    case .toBoolean:
        switch value {
        case let .string(string):
            if string == "true" || string == "1" {
                return .bool(true)
            }
            if string == "false" || string == "0" {
                return .bool(false)
            }
            return nil
        case let .int(int): return .bool(int != 0)
        case let .double(double): return .bool(double != 0)
        default: return nil
        }
    }
}

// swiftlint:enable cyclomatic_complexity

// MARK: - Directive interpreter

/// Doc-store handle the directive functions operate through (migrate.ts
/// `MigrationStore`): the lazy per-table row accessor from the engine core,
/// plus the two re-keying operations a rename/drop needs. The TS passes its
/// live `tables` map directly; Swift dictionaries are copy-on-write, so the
/// handle speaks in operations instead.
protocol MigrationStore: AnyObject {
    func rowsFor(_ table: String) -> [String: StoredRow]
    /// The engine clock, for a computed field stamped again.
    var nowFn: @Sendable () -> Int64 { get }
    /// Move one table's rows to a new key (renameTable).
    func moveTableRows(from: String, to: String)
    /// Drop one table's rows entirely (dropTable).
    func dropTableRows(_ name: String)
}

/// Validates and applies one directive (migrate.ts
/// `applyMigrationDirective`): folds the structural effect into `planned`
/// (the working schema copy, passed inout) and rewrites the doc map. Thin
/// dispatcher — one function per directive kind below.
func applyMigrationDirective(
    _ planned: inout SchemaDef, _ directive: Directive, _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    switch directive {
    case let .renameField(table, from, to):
        try applyRenameFieldDirective(&planned, table, from, to, store)
    case let .renameTable(from, to):
        try applyRenameTableDirective(&planned, from, to, store)
    case let .changeType(table, field, to, cast, defaultValue):
        try applyChangeTypeDirective(&planned, table, field, to, cast, defaultValue, store)
    case let .dropField(table, field):
        try applyDropFieldDirective(&planned, table, field, store)
    case let .dropTable(name):
        try applyDropTableDirective(&planned, name, store)
    case let .dropIndex(table, name):
        try applyDropIndexDirective(&planned, table, name)
    case let .setDefault(table, field, value):
        try applySetDefaultDirective(&planned, table, field, value, store)
    case .evalExpr:
        // No SQL engine in the harness — throw rather than silently misbehave
        // (both dual-accept arms, typed and legacy, for the same reason).
        throw RtDbError(code: .badRequest, message: "evalExpr unsupported in-memory")
    }
}

/// Guards that the working schema carries `name`, throwing the server-shaped
/// BAD_REQUEST when absent (migrate.ts `migrateTable` — Swift cannot return
/// an inout binding, so callers mutate `planned.tables[name]` directly).
private func requireMigrateTable(_ schema: SchemaDef, _ name: String) throws {
    guard schema.tables[name] != nil else {
        throw RtDbError(code: .badRequest, message: "table '\(name)' does not exist")
    }
}

/// Rewrite every reference to field `from` on `table` to `to`, in place. The
/// single chokepoint for the "reference" half of a field rename — the
/// `fields`/`computed`/`defaults` map key moves are the *declaration* half
/// and stay in `applyRenameFieldDirective` alongside it. Every other
/// name-bearing surface on `TableDef` goes here: index field lists,
/// `ownerField`, `collaboratorsField`, `autoIncrementField`, `updatedAtField`,
/// `ttl.field`, and the `authorize` predicate. Mirrors server
/// `migrate::rename_field_refs`.
private func renameFieldRefs(_ planned: inout SchemaDef, _ table: String, _ from: String, _ to: String) {
    if var indexes = planned.tables[table]?.indexes {
        for position in indexes.indices {
            indexes[position].fields = indexes[position].fields.map { $0 == from ? to : $0 }
            if var vector = indexes[position].vector {
                vector.filterFields = vector.filterFields.map { $0 == from ? to : $0 }
                indexes[position].vector = vector
            }
            if let predicate = indexes[position].whereClause {
                indexes[position].whereClause = renamedFilterExpr(predicate, from, to)
            }
        }
        planned.tables[table]?.indexes = indexes
    }
    if planned.tables[table]?.ownerField == from {
        planned.tables[table]?.ownerField = to
    }
    if planned.tables[table]?.collaboratorsField == from {
        planned.tables[table]?.collaboratorsField = to
    }
    if planned.tables[table]?.autoIncrementField == from {
        planned.tables[table]?.autoIncrementField = to
    }
    if planned.tables[table]?.updatedAtField == from {
        planned.tables[table]?.updatedAtField = to
    }
    if var ttl = planned.tables[table]?.ttl, ttl.field == from {
        ttl.field = to
        planned.tables[table]?.ttl = ttl
    }
    if let authorize = planned.tables[table]?.authorize {
        planned.tables[table]?.authorize = renamedFilterExpr(authorize, from, to)
    }
}

private func applyRenameFieldDirective(
    _ planned: inout SchemaDef, _ table: String, _ from: String, _ to: String,
    _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    try requireMigrateTable(planned, table)
    // Server physical names are lowercased, so a case-only twin collides.
    let fieldNames = planned.tables[table].map { Array($0.fields.keys) } ?? []
    let fieldTwin = fieldNames.contains { $0 != from && $0.lowercased() == to.lowercased() }
    if planned.tables[table]?.fields[to] != nil || fieldTwin {
        throw RtDbError(
            code: .badRequest, message: "rename target '\(table).\(to)' already exists"
        )
    }
    guard let fieldType = planned.tables[table]?.fields[from] else {
        throw RtDbError(
            code: .badRequest, message: "renamed field '\(table).\(from)' does not exist"
        )
    }
    planned.tables[table]?.fields.removeValue(forKey: from)
    planned.tables[table]?.fields[to] = fieldType
    renameFieldRefs(&planned, table, from, to)
    // ENH-028: the computed map follows the rename the way `defaults` does —
    // an entry KEYED on the renamed field moves to the new name (its declared
    // field moved; leaving it keyed on `from` would fail validateComputed's
    // declared-field rule on the derived schema), and every expression's
    // `field` references (including `caseExpr.whens` predicates) are rewritten
    // to read the renamed doc key. Input values are unchanged by the rename,
    // so stored computed values stay correct; the next write re-stamps.
    if var computed = planned.tables[table]?.computed {
        if let keyed = computed.removeValue(forKey: from) {
            computed[to] = keyed
        }
        for key in Array(computed.keys) {
            if let expr = computed[key] {
                computed[key] = renamedValueExpr(expr, from, to)
            }
        }
        planned.tables[table]?.computed = computed
    }
    // QA-002: `defaults` is keyed by field name the same way `computed` is —
    // the entry moves to the new key. Missed here previously (the comment
    // above referenced this move, but the code never did it).
    if var defaults = planned.tables[table]?.defaults, let keyed = defaults.removeValue(forKey: from) {
        defaults[to] = keyed
        planned.tables[table]?.defaults = defaults
    }
    if let text = planned.tables[table]?.fieldDescriptions?.removeValue(forKey: from) {
        planned.tables[table]?.fieldDescriptions?[to] = text
    }
    var affected: Int64 = 0
    for row in store.rowsFor(table).values {
        guard let value = row.doc.removeValue(forKey: from) else { continue }
        row.doc[to] = value
        affected += 1
    }
    return (DirectiveReport(op: "renameField", affectedRows: affected), table)
}

// swiftlint:disable cyclomatic_complexity
/// The `FilterExpr` half of a field rename: rewrites every leaf `field` equal
/// to `from` to `to` (server `rename_filter_fields`). Recurses through
/// `and`/`or`/`not`.
private func renamedFilterExpr(_ expr: FilterExpr, _ from: String, _ to: String) -> FilterExpr {
    switch expr {
    case let .eq(name, value):
        .eq(field: name == from ? to : name, value: value)
    case let .neq(name, value):
        .neq(field: name == from ? to : name, value: value)
    case let .gt(name, value):
        .gt(field: name == from ? to : name, value: value)
    case let .gte(name, value):
        .gte(field: name == from ? to : name, value: value)
    case let .lt(name, value):
        .lt(field: name == from ? to : name, value: value)
    case let .lte(name, value):
        .lte(field: name == from ? to : name, value: value)
    case let .inValues(name, values):
        .inValues(field: name == from ? to : name, values: values)
    case let .contains(name, value):
        .contains(field: name == from ? to : name, value: value)
    case let .exists(name):
        .exists(field: name == from ? to : name)
    case let .olderThan(name, ms):
        .olderThan(field: name == from ? to : name, ms: ms)
    case let .and(exprs):
        .and(exprs: exprs.map { renamedFilterExpr($0, from, to) })
    case let .or(exprs):
        .or(exprs: exprs.map { renamedFilterExpr($0, from, to) })
    case let .not(inner):
        .not(expr: renamedFilterExpr(inner, from, to))
    }
}

// swiftlint:enable cyclomatic_complexity

// swiftlint:disable cyclomatic_complexity
/// The `ValueExpr` half of a field rename: rewrites every `field` reference
/// equal to `from` to `to` — the value-returning mirror of
/// `walkValueExprFields` (server `rename_value_expr_fields`). `caseExpr.whens`
/// predicates reuse `renamedFilterExpr` (the same rewrite `authorize` gets on
/// the server), so a rename carries computed expressions across intact. `to`
/// is fresh (renameField rejects an existing target), so no reference set can
/// collide.
private func renamedValueExpr(_ ve: ValueExpr, _ from: String, _ to: String) -> ValueExpr {
    switch ve {
    case let .field(name):
        name == from ? .field(field: to) : ve
    case .literal, .now:
        ve
    case let .concat(parts):
        .concat(parts: parts.map { renamedValueExpr($0, from, to) })
    case let .coalesce(parts):
        .coalesce(parts: parts.map { renamedValueExpr($0, from, to) })
    case let .add(left, right):
        .add(left: renamedValueExpr(left, from, to), right: renamedValueExpr(right, from, to))
    case let .sub(left, right):
        .sub(left: renamedValueExpr(left, from, to), right: renamedValueExpr(right, from, to))
    case let .mul(left, right):
        .mul(left: renamedValueExpr(left, from, to), right: renamedValueExpr(right, from, to))
    case let .div(left, right):
        .div(left: renamedValueExpr(left, from, to), right: renamedValueExpr(right, from, to))
    case let .lower(value):
        .lower(value: renamedValueExpr(value, from, to))
    case let .upper(value):
        .upper(value: renamedValueExpr(value, from, to))
    case let .trim(value):
        .trim(value: renamedValueExpr(value, from, to))
    case let .cast(value, castTo):
        .cast(value: renamedValueExpr(value, from, to), to: castTo)
    case let .caseExpr(whens, otherwise):
        .caseExpr(
            whens: whens.map { cw in
                CaseWhen(
                    when: renamedFilterExpr(cw.when, from, to),
                    then: renamedValueExpr(cw.then, from, to)
                )
            },
            otherwise: renamedValueExpr(otherwise, from, to)
        )
    }
}

// swiftlint:enable cyclomatic_complexity

private func renamedIdRefs(_ ty: FieldType, _ from: String, _ to: String) -> FieldType {
    func walk(_ inner: FieldType) -> FieldType {
        renamedIdRefs(inner, from, to)
    }
    switch ty {
    case let .id(table, onDelete):
        return .id(table: table == from ? to : table, onDelete: onDelete)
    case let .optional(inner):
        return .optional(inner: walk(inner))
    case let .array(element):
        return .array(element: walk(element))
    case let .record(value):
        return .record(value: walk(value))
    case let .union(variants):
        return .union(variants: variants.map(walk))
    case let .object(fields):
        return .object(fields: fields.mapValues(walk))
    default:
        return ty
    }
}

private func applyRenameTableDirective(
    _ planned: inout SchemaDef, _ from: String, _ to: String, _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    let tableTwin = planned.tables.keys.contains { $0 != from && $0.lowercased() == to.lowercased() }
    if planned.tables[to] != nil || tableTwin {
        throw RtDbError(
            code: .badRequest, message: "rename target table '\(to)' already exists"
        )
    }
    guard let def = planned.tables.removeValue(forKey: from) else {
        throw RtDbError(code: .badRequest, message: "renamed table '\(from)' does not exist")
    }
    planned.tables[to] = def
    // Id references to `from` follow the rename (onDelete preserved), the
    // renamed table's own included.
    for name in Array(planned.tables.keys) {
        guard let fields = planned.tables[name]?.fields else { continue }
        planned.tables[name]?.fields = fields.mapValues { renamedIdRefs($0, from, to) }
    }
    store.moveTableRows(from: from, to: to)
    return (DirectiveReport(op: "renameTable", affectedRows: 0), to)
}

// swiftlint:disable function_parameter_count function_body_length
private func applyChangeTypeDirective(
    _ planned: inout SchemaDef, _ table: String, _ field: String, _ to: FieldType,
    _ cast: Cast, _ defaultValue: JSONValue?, _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    try requireMigrateTable(planned, table)
    guard let oldTy = planned.tables[table]?.fields[field] else {
        throw RtDbError(
            code: .badRequest, message: "changed field '\(table).\(field)' does not exist"
        )
    }
    var source = oldTy
    if case let .optional(inner) = oldTy {
        guard case .optional = to else {
            throw RtDbError(
                code: .badRequest,
                message: "changeType for \(table).\(field) requires an optional target "
                    + "for an optional source"
            )
        }
        source = inner
    }
    try requireValidCast(cast, source, table, field)
    try rejectComputedDefault(planned.tables[table], table, field, defaultValue)
    func coerceToTarget(_ value: JSONValue) -> JSONValue? {
        coerceValue(cast, value).flatMap { validateValue(to, $0) ? $0 : nil }
    }
    var fallback: JSONValue?
    if let defaultValue, defaultValue != .null {
        guard let coerced = coerceToTarget(defaultValue) else {
            throw RtDbError(
                code: .badRequest,
                message: "changeType default for \(table).\(field) is not representable under "
                    + "cast \(cast.rawValue)"
            )
        }
        fallback = coerced
    }
    // The new type goes in first so the constraint check reads it; a failed
    // directive discards `planned`.
    planned.tables[table]?.fields[field] = to
    try checkRetypedFieldFits(planned.tables[table], table, field)
    let rows = Array(store.rowsFor(table).values)
    var affected: Int64 = 0
    for row in rows {
        guard let original = row.doc[field], original != .null else { continue }
        affected += 1
        guard let next = coerceToTarget(original) ?? fallback else {
            throw RtDbError(
                code: .badRequest,
                message: "changeType cannot coerce value in \(table).\(row.id) (\(original)) "
                    + "and no default given"
            )
        }
        if let def = planned.tables[table] {
            try checkConstraintsForField(def, field, next)
        }
        row.doc[field] = next
        if let def = planned.tables[table] {
            row.doc = try restampComputed(def, table, field, row, store.nowFn())
        }
    }
    return (DirectiveReport(op: "changeType", affectedRows: affected), table)
}

// swiftlint:enable function_parameter_count function_body_length

private func requireValidCast(
    _ cast: Cast, _ source: FieldType, _ table: String, _ field: String
) throws {
    guard castValidFor(cast, source) else {
        throw RtDbError(
            code: .badRequest, message: "cast \(cast.rawValue) is not valid for \(table).\(field)"
        )
    }
}

private func rejectComputedDefault(
    _ def: TableDef?, _ table: String, _ field: String, _ defaultValue: JSONValue?
) throws {
    // A computed field holds what its expression gives, never a supplied value.
    guard def?.computed[field] != nil, let defaultValue, defaultValue != .null else { return }
    throw RtDbError(
        code: .badRequest,
        message: "changeType default target '\(table).\(field)' is a computed field"
    )
}

/// `row.doc` with a computed `field` stamped again, which must fit its type.
private func restampComputed(
    _ def: TableDef, _ table: String, _ field: String, _ row: StoredRow, _ now: Int64
) throws -> [String: JSONValue] {
    guard let expr = def.computed[field], let type = def.fields[field] else { return row.doc }
    var only = def
    only.computed = [field: expr]
    let doc = try stampComputed(only, row.doc, now)
    let fits: Bool = if let value = doc[field] {
        validateValue(type, value)
    } else if case .optional = type {
        true
    } else {
        false
    }
    guard fits else {
        throw RtDbError(
            code: .badRequest,
            message: "changeType of computed field '\(table).\(field)': its expression does not "
                + "give the new type (doc \(row.id))"
        )
    }
    return doc
}

private func checkRetypedFieldFits(_ def: TableDef?, _ table: String, _ field: String) throws {
    guard let def else { return }
    try checkPredicatesFit(def, table, field)
    try checkAuthorizeFits(def, table, field)
}

/// The server rebuilds every partial index whose predicate reads a retyped
/// field, so each predicate's literals must fit the new type.
private func checkPredicatesFit(_ def: TableDef, _ table: String, _ field: String) throws {
    let unfit = (def.indexes ?? []).filter { index in
        guard !index.search, index.vector == nil, let predicate = index.whereClause else { return false }
        var reads = false
        walkFilterExprFieldNames(predicate) { reads = reads || $0 == field }
        return reads && (try? validateFilter(predicate, def)) == nil
    }.map(\.name)
    if !unfit.isEmpty {
        throw RtDbError(
            code: .badRequest,
            message: "drop index '\(unfit.joined(separator: "', '"))' before changing the type of field "
                + "'\(table).\(field)'"
        )
    }
}

/// `node` with every principal marker replaced by a sample string.
private func withSamplePrincipal(_ node: JSONValue) -> JSONValue {
    switch node {
    case let .array(items):
        return .array(items.map(withSamplePrincipal))
    case let .object(map):
        if map.count == 1, map["$user"] != nil || map["$email"] != nil {
            return .string("sample")
        }
        return .object(map.mapValues(withSamplePrincipal))
    default:
        return node
    }
}

/// A user scan checks `authorize` against the field types, so a literal that no
/// longer fits would fail every scan.
private func checkAuthorizeFits(_ def: TableDef, _ table: String, _ field: String) throws {
    guard let rule = def.authorize else { return }
    var reads = false
    walkFilterExprFieldNames(rule) { reads = reads || $0 == field }
    guard reads else { return }
    let raw = try JSONDecoder().decode(JSONValue.self, from: JSONEncoder().encode(rule))
    let sampled = try JSONDecoder().decode(
        FilterExpr.self, from: JSONEncoder().encode(withSamplePrincipal(raw))
    )
    if (try? validateFilter(sampled, def)) == nil {
        throw RtDbError(
            code: .badRequest,
            message: "cannot change the type of field '\(table).\(field)': the authorize predicate "
                + "would no longer fit it (amend authorize first)"
        )
    }
}

// swiftlint:disable:next cyclomatic_complexity function_body_length
private func applyDropFieldDirective(
    _ planned: inout SchemaDef, _ table: String, _ field: String, _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    try requireMigrateTable(planned, table)
    guard planned.tables[table]?.fields[field] != nil else {
        throw RtDbError(
            code: .badRequest, message: "dropped field '\(table).\(field)' does not exist"
        )
    }
    // ENH-028: a computed expression reading the dropped field would dangle —
    // every future write fails its stamp. Reject, naming the computed field,
    // so the caller amends the computed map first (a push removing the entry
    // leaves stored values in place).
    var computedOffender: String?
    for (computedField, expr) in planned.tables[table]?.computed ?? [:] {
        var referenced = false
        walkValueExprFields(expr) { name in
            if name == field {
                referenced = true
            }
        }
        if referenced {
            computedOffender = computedField
            break
        }
    }
    if let computedField = computedOffender {
        throw RtDbError(
            code: .badRequest,
            message: "cannot drop field '\(table).\(field)': it is referenced by computed "
                + "field '\(table).\(computedField)'; drop the computed field first"
        )
    }
    // Server `migrate::apply_drop_field`: an index that names the field must
    // be dropped first.
    let blocking = (planned.tables[table]?.indexes ?? [])
        .filter { index in
            var reads = false
            if let predicate = index.whereClause {
                walkFilterExprFieldNames(predicate) { reads = reads || $0 == field }
            }
            return reads || index.fields.contains(field)
                || index.vector?.filterFields.contains(field) == true
        }
        .map(\.name)
    if !blocking.isEmpty {
        throw RtDbError(
            code: .badRequest,
            message: "drop index '\(blocking.joined(separator: "', '"))' before dropping field "
                + "'\(table).\(field)'"
        )
    }
    planned.tables[table]?.fields.removeValue(forKey: field)
    planned.tables[table]?.fieldDescriptions?.removeValue(forKey: field)
    if planned.tables[table]?.ownerField == field {
        planned.tables[table]?.ownerField = nil
    }
    if planned.tables[table]?.collaboratorsField == field {
        planned.tables[table]?.collaboratorsField = nil
    }
    // An entry KEYED on the dropped field goes with it (the `defaults`
    // discipline): the applier removes the stored key from every doc, so
    // leaving the entry would fail validateComputed's declared-field rule on
    // the derived schema.
    planned.tables[table]?.computed.removeValue(forKey: field)
    var affected: Int64 = 0
    for row in store.rowsFor(table).values {
        let removed = row.doc.removeValue(forKey: field)
        if removed != nil {
            affected += 1
        }
    }
    return (DirectiveReport(op: "dropField", affectedRows: affected), table)
}

private func applyDropTableDirective(
    _ planned: inout SchemaDef, _ name: String, _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    guard planned.tables[name] != nil else {
        throw RtDbError(code: .badRequest, message: "dropped table '\(name)' does not exist")
    }
    let count = store.rowsFor(name).count
    planned.tables.removeValue(forKey: name)
    store.dropTableRows(name)
    return (DirectiveReport(op: "dropTable", affectedRows: Int64(count)), name)
}

private func applyDropIndexDirective(
    _ planned: inout SchemaDef, _ table: String, _ name: String
) throws -> (report: DirectiveReport, table: String?) {
    try requireMigrateTable(planned, table)
    guard let indexes = planned.tables[table]?.indexes,
          indexes.contains(where: { $0.name == name })
    else {
        throw RtDbError(
            code: .badRequest, message: "dropped index '\(table).\(name)' does not exist"
        )
    }
    planned.tables[table]?.indexes = indexes.filter { $0.name != name }
    return (DirectiveReport(op: "dropIndex", affectedRows: 0), table)
}

/// No insert could be numbered after a row holding the highest int64.
private func checkCounterSuccessor(
    _ def: TableDef, _ store: MigrationStore, _ table: String, _ field: String
) throws {
    guard def.autoIncrementField == field else { return }
    let full = store.rowsFor(table).values.contains { row in
        guard case let .string(text)? = row.doc[field] else { return false }
        return Int64(text) == Int64.max
    }
    if full {
        throw RtDbError(
            code: .badRequest,
            message: "setDefault on '\(table).\(field)' leaves a value the autoIncrementField cannot count past"
        )
    }
}

private func applySetDefaultDirective(
    _ planned: inout SchemaDef, _ table: String, _ field: String, _ value: JSONValue,
    _ store: MigrationStore
) throws -> (report: DirectiveReport, table: String?) {
    try requireMigrateTable(planned, table)
    guard let def = planned.tables[table], let fieldType = def.fields[field] else {
        throw RtDbError(
            code: .badRequest, message: "setDefault target '\(table).\(field)' does not exist"
        )
    }
    // A computed field holds what its expression gives, never a supplied value.
    if def.computed[field] != nil {
        throw RtDbError(
            code: .badRequest, message: "setDefault target '\(table).\(field)' is a computed field"
        )
    }
    guard validateValue(fieldType, value) else {
        throw RtDbError(
            code: .schemaViolation,
            message: "setDefault value for '\(table).\(field)' does not match the field's "
                + "declared type"
        )
    }
    try checkConstraintsForField(def, field, value)
    var affected: Int64 = 0
    for row in store.rowsFor(table).values {
        let missing = row.doc[field] == nil
        if missing {
            row.doc[field] = value
            affected += 1
        }
    }
    try checkCounterSuccessor(def, store, table, field)
    return (DirectiveReport(op: "setDefault", affectedRows: affected), table)
}
