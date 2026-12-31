package dev.parrtdb.inmemory

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.errors.badRequest
import dev.parrtdb.wire.FilterExpr
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/** SEC-007 ceiling on and/or/not nesting (server filter::MAX_FILTER_DEPTH). */
private const val MAX_FILTER_DEPTH = 32

/** SEC-007 ceiling on an `in` list (server filter::MAX_IN_VALUES). */
private const val MAX_IN_VALUES = 1000

/** Indexed-column storage type (server indexed_column_type). */
enum class PgType { Text, Number, Boolean, Int64 }

/** Storage kind plus nullability of an indexable column. */
data class IndexedType(val pg: PgType, val nullable: Boolean)

/**
 * Read-context structural validation of a FilterExpr against a table's declared fields.
 * `olderThan` is rejected here; only by-query step filters admit it ([validateByQueryFilter]).
 */
fun validateFilterExpr(expr: FilterExpr, table: TableDef) = validateWholeFilter(expr, table, false)

/** The patchByQuery/deleteByQuery chokepoint, the one filter context that accepts `olderThan`. */
fun validateByQueryFilter(expr: FilterExpr, table: TableDef) = validateWholeFilter(expr, table, true)

/** Cap on the values one filter holds in total (server `MAX_FILTER_BINDS`). */
private const val MAX_FILTER_BINDS = 60_000

private fun validateWholeFilter(expr: FilterExpr, table: TableDef, allowRelativeTime: Boolean) {
    validateFilterExprAt(expr, table, allowRelativeTime, 1)
    if (countFilterValues(expr) > MAX_FILTER_BINDS) throw badRequest("filter: at most $MAX_FILTER_BINDS values in total")
}

/** The values the server would bind for [expr]. */
private fun countFilterValues(expr: FilterExpr): Int =
    when (expr) {
        is FilterExpr.And -> expr.exprs.sumOf { countFilterValues(it) }
        is FilterExpr.Or -> expr.exprs.sumOf { countFilterValues(it) }
        is FilterExpr.Not -> countFilterValues(expr.expr)
        is FilterExpr.In -> expr.values.size
        is FilterExpr.Exists -> 0
        else -> 1
    }

private fun leafOf(e: FilterExpr): Pair<String, JsonElement>? =
    when (e) {
        is FilterExpr.Eq -> e.field to e.value
        is FilterExpr.Neq -> e.field to e.value
        is FilterExpr.Gt -> e.field to e.value
        is FilterExpr.Gte -> e.field to e.value
        is FilterExpr.Lt -> e.field to e.value
        is FilterExpr.Lte -> e.field to e.value
        else -> null
    }

private fun validateFilterExprAt(expr: FilterExpr, table: TableDef, allowRelativeTime: Boolean, depth: Int) {
    if (depth > MAX_FILTER_DEPTH) throw badRequest("filter nesting exceeds $MAX_FILTER_DEPTH levels")
    when (expr) {
        is FilterExpr.And -> {
            if (expr.exprs.isEmpty()) throw badRequest("and filter requires at least one expr")
            expr.exprs.forEach { validateFilterExprAt(it, table, allowRelativeTime, depth + 1) }
        }
        is FilterExpr.Or -> {
            if (expr.exprs.isEmpty()) throw badRequest("or filter requires at least one expr")
            expr.exprs.forEach { validateFilterExprAt(it, table, allowRelativeTime, depth + 1) }
        }
        is FilterExpr.Not -> validateFilterExprAt(expr.expr, table, allowRelativeTime, depth + 1)
        is FilterExpr.In -> {
            if (expr.values.isEmpty()) throw badRequest("in filter requires at least one value")
            if (expr.values.size > MAX_IN_VALUES) throw badRequest("in: at most $MAX_IN_VALUES values")
            expr.values.forEach { checkLeafValue(expr.field, it, table) }
            val first = inValueKind(expr.values[0])
            // An int64 list may mix both spellings: the server converts each value first.
            val mixable = isInt64Field(table.fields[expr.field])
            for (v in expr.values.drop(1)) {
                if (!mixable && inValueKind(v) != first) throw badRequest("in filter values must all be the same type")
            }
            expr.values.forEach { checkLeafKind(expr.field, it, table) }
        }
        is FilterExpr.Eq, is FilterExpr.Neq, is FilterExpr.Gt, is FilterExpr.Gte, is FilterExpr.Lt, is FilterExpr.Lte -> {
            val (field, value) = requireNotNull(leafOf(expr)) { "leafOf returned null for " + expr::class.simpleName }
            if (expr is FilterExpr.Gt || expr is FilterExpr.Gte || expr is FilterExpr.Lt || expr is FilterExpr.Lte) {
                checkOrderingLeaf(field, value, table)
            } else {
                checkLeaf(field, value, table)
            }
        }
        is FilterExpr.Contains -> {
            val ty = leafFieldType(expr.field, table)
            val inner = if (ty.kind == "optional") requireInner(ty) else ty
            val compatible = if (inner.kind == "array") {
                try { indexColumnType(requireInner(inner)).pg == PgType.Text } catch (_: RtDbException) { false }
            } else false
            if (!compatible) throw badRequest("field '${expr.field}' must be an array-of-strings (or array-of-id) field for contains")
            checkLeaf(expr.field, expr.value, table)
        }
        is FilterExpr.OlderThan -> {
            if (!allowRelativeTime) throw badRequest("olderThan filter is only allowed in patchByQuery/deleteByQuery filters")
            if (expr.ms < 0) throw badRequest("olderThan ms must be >= 0")
            var fty = leafFieldType(expr.field, table)
            if (fty.kind == "optional") fty = requireInner(fty)
            if (fty.kind != "number" && fty.kind != "int64") {
                throw badRequest("field '${expr.field}' must be a number or int64 field for olderThan")
            }
        }
        is FilterExpr.Exists -> leafFieldType(expr.field, table)
    }
}

private fun leafFieldType(field: String, table: TableDef): FieldType =
    table.fields[field] ?: throw badRequest("filter references unknown field '$field'")

private fun checkLeafValue(field: String, value: JsonElement, table: TableDef) {
    leafFieldType(field, table)
    if (strOf(value) == null && numOf(value) == null && boolOf(value) == null) {
        throw badRequest("filter value must be a string, number, or boolean")
    }
}

private fun checkLeaf(field: String, value: JsonElement, table: TableDef) {
    checkLeafValue(field, value, table)
    checkLeafKind(field, value, table)
}

/** [checkLeaf] for gt/gte/lt/lte, which also need an orderable column of the value's kind. */
private fun checkOrderingLeaf(field: String, value: JsonElement, table: TableDef) {
    val ty = leafFieldType(field, table)
    val column = try { indexColumnType(ty) } catch (_: RtDbException) {
        throw badRequest("field '$field' must be a scalar indexable type for comparison")
    }
    checkLeaf(field, value, table)
    // A string literal or a union of them is a text column, which only a string can be ordered against.
    if (column.pg == PgType.Text && strOf(value) == null) {
        throw badRequest("filter on field '$field' value kind does not match declared field type")
    }
}

/**
 * SEC-126 type check: an indexed field types the value through the same eq-bind conversion as index
 * eq prefixes; any other declared field requires only the value's JSON kind to match.
 */
private fun checkLeafKind(field: String, value: JsonElement, table: TableDef) {
    val fty = leafFieldType(field, table)
    for (idx in table.indexes) {
        if (field in idx.fields) {
            coerceIndexValue(table, field, value)
            return
        }
    }
    validateJsonbComparisonValue(field, fty, value)
}

private fun validateJsonbComparisonValue(field: String, ty: FieldType, value: JsonElement) {
    val inner = if (ty.kind == "optional") requireInner(ty) else ty
    // Postgres text cannot carry U+0000; reject at the bind seam (RT-012).
    // The int64 arm compares on the exact-i64 path and already rejects
    // unparseable strings through its kind check, so it skips this gate
    // like the server's jsonb_lhs_and_bind.
    if (inner.kind != "int64" && strOf(value)?.let { containsNUL(it) } == true) {
        throw badRequest("filter value contains NUL (U+0000), which Postgres text/jsonb cannot store")
    }
    val ok =
        when (inner.kind) {
            "string", "id", "bytes" -> strOf(value) != null
            "number" -> isJsonNumber(value)
            // RT-002: exact int64 - a parseable decimal string or an integral
            // JSON number, no f64 rounding, same kinds as the indexed path
            // (the server binds exact ::int8/i64; the old ::float8 cast
            // rounded past 2^53). Non-numeric strings and fractions stay
            // rejected.
            "int64" -> isInt64String(value) || integralNumber(value)
            "boolean" -> boolOf(value) != null
            else -> strOf(value) != null || numOf(value) != null || boolOf(value) != null
        }
    if (!ok) throw badRequest("filter on field '$field' value kind does not match declared field type")
}

private fun inValueKind(v: JsonElement): String =
    when {
        strOf(v) != null -> "string"
        numOf(v) != null -> "number"
        boolOf(v) != null -> "boolean"
        else -> "other"
    }

/** Resolves a field type's indexable storage column; SCHEMA_VIOLATION for a non-indexable type. */
fun indexColumnType(ty: FieldType): IndexedType {
    when (ty.kind) {
        "string", "id" -> return IndexedType(PgType.Text, false)
        "number" -> return IndexedType(PgType.Number, false)
        "int64" -> return IndexedType(PgType.Int64, false)
        "boolean" -> return IndexedType(PgType.Boolean, false)
        "literal" -> if (strOf(ty.value) != null) return IndexedType(PgType.Text, false)
        "union" -> {
            val all = ty.variants.isNotEmpty() && ty.variants.all { it.kind == "literal" && strOf(it.value) != null }
            if (all) return IndexedType(PgType.Text, false)
        }
        "optional" -> return indexColumnType(requireInner(ty)).copy(nullable = true)
    }
    throw RtDbException(ErrorCode.SCHEMA_VIOLATION, "field type '${ty.kind}' is not indexable")
}

/**
 * Type-checks an eq/range bind value against the field's indexed storage type and returns it in the
 * stored form: an int64 bind becomes its canonical decimal string.
 */
fun coerceIndexValue(table: TableDef, fieldName: String, value: JsonElement): JsonElement {
    val fty = table.fields[fieldName] ?: throw RtDbException(ErrorCode.INTERNAL, "index references unknown field '$fieldName'")
    when (indexColumnType(fty).pg) {
        PgType.Text -> {
            val s = strOf(value)
            // Postgres text cannot carry U+0000; reject at the bind seam (RT-012).
            if (s != null && containsNUL(s)) {
                throw badRequest("eq value contains NUL (U+0000), which Postgres text/jsonb cannot store")
            }
            if (s == null) throw badRequest("eq value must be a string")
        }
        PgType.Number -> if (!isJsonNumber(value)) throw badRequest("eq value must be a number")
        // RT-002: an integral JSON number is accepted alongside the
        // canonical decimal string (mirrors the server's eq_bind_for).
        PgType.Int64 -> {
            if (isInt64String(value)) return value
            val number = numOf(value)?.content?.let { text ->
                parseI64(text) ?: text.toDoubleOrNull()
                    ?.takeIf { it == Math.floor(it) && Math.abs(it) <= 9_007_199_254_740_992.0 }
                    ?.toLong()
            } ?: throw badRequest("eq value must be an int64 string or integer number")
            return JsonPrimitive(number.toString())
        }
        PgType.Boolean -> if (boolOf(value) == null) throw badRequest("eq value must be a boolean")
    }
    return value
}

/**
 * Evaluates a validated FilterExpr against a merged doc. A null/absent field never matches
 * (SQL NULL exclusion); `olderThan` fail-closes to false in this read-context entry point.
 */
fun matchesFilter(expr: FilterExpr, doc: JsonObject, fields: Map<String, FieldType>): Boolean =
    evalFilterWithClock(expr, doc, fields, 0, false)

/** By-query evaluator: an `olderThan` leaf compares the doc value against now minus ms (strict less-than). */
fun matchesFilterAt(expr: FilterExpr, doc: JsonObject, fields: Map<String, FieldType>, now: Long): Boolean =
    evalFilterWithClock(expr, doc, fields, now, true)

private enum class FilterOp { Eq, Neq, Gt, Gte, Lt, Lte }

private fun evalFilterWithClock(expr: FilterExpr, doc: JsonObject, fields: Map<String, FieldType>, now: Long, hasNow: Boolean): Boolean =
    when (expr) {
        is FilterExpr.And -> expr.exprs.all { evalFilterWithClock(it, doc, fields, now, hasNow) }
        is FilterExpr.Or -> expr.exprs.any { evalFilterWithClock(it, doc, fields, now, hasNow) }
        is FilterExpr.Not -> !evalFilterWithClock(expr.expr, doc, fields, now, hasNow)
        is FilterExpr.In -> expr.values.any { compareLeaf(FilterOp.Eq, expr.field, it, doc, fields) }
        is FilterExpr.Eq -> compareLeaf(FilterOp.Eq, expr.field, expr.value, doc, fields)
        is FilterExpr.Neq -> compareLeaf(FilterOp.Neq, expr.field, expr.value, doc, fields)
        is FilterExpr.Gt -> compareLeaf(FilterOp.Gt, expr.field, expr.value, doc, fields)
        is FilterExpr.Gte -> compareLeaf(FilterOp.Gte, expr.field, expr.value, doc, fields)
        is FilterExpr.Lt -> compareLeaf(FilterOp.Lt, expr.field, expr.value, doc, fields)
        is FilterExpr.Lte -> compareLeaf(FilterOp.Lte, expr.field, expr.value, doc, fields)
        is FilterExpr.Contains -> (doc[expr.field] as? JsonArray)?.any { jsonEq(it, expr.value) } ?: false
        is FilterExpr.Exists -> doc[expr.field].let { it != null && it !is JsonNull }
        is FilterExpr.OlderThan -> olderThan(expr, doc, fields, now, hasNow)
    }

private fun olderThan(e: FilterExpr.OlderThan, doc: JsonObject, fields: Map<String, FieldType>, now: Long, hasNow: Boolean): Boolean {
    if (!hasNow) return false
    var cutoff = now - e.ms
    if (cutoff > now) cutoff = Long.MIN_VALUE
    val dv = doc[e.field] ?: return false
    if (dv is JsonNull) return false
    if (isInt64Field(fields[e.field])) {
        val text = strOf(dv) ?: numOf(dv)?.content ?: return false
        return parseI64(text)?.let { it < cutoff } ?: false
    }
    val lhs = docToNumber(dv) ?: return false
    return lhs < cutoff.toDouble()
}

private fun compareLeaf(op: FilterOp, field: String, filterValue: JsonElement, doc: JsonObject, fields: Map<String, FieldType>): Boolean {
    val dv = doc[field] ?: return false
    if (dv is JsonNull) return false
    // A field with no fixed scalar kind compares by JSON kind, as the server's jsonb comparison does.
    if ((op == FilterOp.Eq || op == FilterOp.Neq) && !hasScalarKind(fields[field])) {
        return untypedEq(dv, filterValue) == (op == FilterOp.Eq)
    }
    val fs = strOf(filterValue)
    if (isInt64Field(fields[field])) {
        // RT-002: the server binds int64 filter comparisons (decimal string
        // OR integral number) as exact int8/i64 on both paths. Parse both
        // sides exactly as i64; an unparseable value never matches.
        val lhs = i64DocValue(dv) ?: return false
        val rhs = i64FilterValue(filterValue) ?: return false
        return cmp(op, lhs.compareTo(rhs))
    }
    if (fs != null) return cmp(op, compareUtf8(docToText(dv), fs))
    numOf(filterValue)?.let { fv ->
        val lhs = docToNumber(dv) ?: return false
        val rhs = jsonNumberF64(fv)
        // IEEE semantics: NaN compares false everywhere except neq.
        return when (op) {
            FilterOp.Eq -> lhs == rhs
            FilterOp.Neq -> lhs != rhs
            FilterOp.Gt -> lhs > rhs
            FilterOp.Gte -> lhs >= rhs
            FilterOp.Lt -> lhs < rhs
            FilterOp.Lte -> lhs <= rhs
        }
    }
    val fb = boolOf(filterValue) ?: return false
    val db = boolOf(dv) ?: return false
    return cmp(op, db.compareTo(fb))
}

/** Equality without a fixed scalar kind: two stored-form integers compare exactly, any other pair as [jsonEq]. */
private fun untypedEq(lhs: JsonElement, rhs: JsonElement): Boolean {
    val l = numOf(lhs)?.let { storedIntegerText(it) }
    val r = numOf(rhs)?.let { storedIntegerText(it) }
    return if (l != null && r != null) l == r else jsonEq(lhs, rhs)
}

private fun hasScalarKind(ty: FieldType?): Boolean {
    val inner = if (ty?.kind == "optional") ty.inner else ty
    return inner == null || inner.kind in setOf("string", "id", "bytes", "number", "int64", "boolean")
}

private fun cmp(op: FilterOp, c: Int): Boolean =
    when (op) {
        FilterOp.Eq -> c == 0
        FilterOp.Neq -> c != 0
        FilterOp.Gt -> c > 0
        FilterOp.Gte -> c >= 0
        FilterOp.Lt -> c < 0
        FilterOp.Lte -> c <= 0
    }

private fun isInt64Field(ty: FieldType?): Boolean =
    ty != null && (ty.kind == "int64" || (ty.kind == "optional" && ty.inner?.kind == "int64"))

/** The exact i64 reading of a stored int64-field value: the canonical
 *  decimal string (parsed exactly) or a JSON integer. null on anything else. */
private fun i64DocValue(v: JsonElement): Long? {
    strOf(v)?.let { return parseCanonicalI64(it) }
    val n = numOf(v) ?: return null
    // A JSON integer literal keeps its exact text, so i64-exact even past 2^53.
    return parseI64(n.content)
}

/** The exact i64 reading of a filter value: a parseable decimal string, a
 *  JSON integer, or an integral JSON double (null on fractional/overflow -
 *  the server rejects those at bind time). */
private fun i64FilterValue(v: JsonElement): Long? {
    strOf(v)?.let { return parseCanonicalI64(it) }
    return integralNumberValue(v)
}

/** Whether a JSON value is an integral number; returns its exact value. */
private fun integralNumberValue(v: JsonElement): Long? {
    val n = numOf(v) ?: return null
    parseI64(n.content)?.let { return it }
    val d = n.content.toDoubleOrNull() ?: return null
    return if (d == Math.floor(d) && !d.isInfinite()) d.toLong() else null
}

private fun integralNumber(v: JsonElement): Boolean = integralNumberValue(v) != null

/** Postgres `doc->>'field'`: the JSON text of the value (integer-valued numbers render without a decimal point). */
private fun docToText(v: JsonElement): String {
    strOf(v)?.let { return it }
    if (numOf(v) != null) return jsonNumberText(v)
    boolOf(v)?.let { return if (it) "true" else "false" }
    return compactJson(v)
}

/** Postgres `(doc->>'field')::float8`: a finite number, or a parsed numeric string. */
private fun docToNumber(v: JsonElement): Double? {
    numOf(v)?.let {
        val f = jsonNumberF64(it)
        return if (f.isInfinite() || f.isNaN()) null else f
    }
    strOf(v)?.let { s ->
        val t = s.trim { c -> c.isWhitespace() }
        if (t.isEmpty()) return null
        val f = strictParseFloat(t) ?: return null
        return if (f.isInfinite() || f.isNaN()) null else f
    }
    return null
}

/** Visits every field name a FilterExpr references. */
fun walkFilterExprFieldNames(expr: FilterExpr, visit: (String) -> Unit) {
    when (expr) {
        is FilterExpr.And -> expr.exprs.forEach { walkFilterExprFieldNames(it, visit) }
        is FilterExpr.Or -> expr.exprs.forEach { walkFilterExprFieldNames(it, visit) }
        is FilterExpr.Not -> walkFilterExprFieldNames(expr.expr, visit)
        is FilterExpr.Exists -> visit(expr.field)
        is FilterExpr.OlderThan -> visit(expr.field)
        is FilterExpr.In -> visit(expr.field)
        is FilterExpr.Contains -> visit(expr.field)
        else -> leafOf(expr)?.first?.takeIf { it.isNotEmpty() }?.let(visit)
    }
}
