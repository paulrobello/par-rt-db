package dev.parrtdb.inmemory

import dev.parrtdb.admin.Directive
import dev.parrtdb.admin.DirectiveReport
import dev.parrtdb.admin.MigrateResult
import dev.parrtdb.errors.badRequest
import dev.parrtdb.errors.schemaViolation
import dev.parrtdb.wire.Cast
import dev.parrtdb.wire.CaseWhen
import dev.parrtdb.wire.FilterExpr
import dev.parrtdb.wire.ValueExpr
import dev.parrtdb.wire.jsonBool
import dev.parrtdb.wire.jsonNum
import dev.parrtdb.wire.jsonStr
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/**
 * Plans and applies a declarative migration. Structural directives fold into a working schema
 * copy while data directives rewrite the doc map. A failed directive is atomic: the doc store
 * is restored wholesale and the working schema is never installed. With [dryRun] the full plan
 * is validated and affected rows reported, but nothing commits.
 */
fun applyMigration(s: Store, directives: List<Directive>, dryRun: Boolean): MigrateResult {
    val fires: List<NotifyFire>
    val result: MigrateResult
    s.lock.lock()
    try {
        val current = s.schema ?: throw badRequest("no schema pushed for migration")
        var planned = current
        val touched = LinkedHashSet<String>()
        val reports = ArrayList<DirectiveReport>(directives.size)
        val snapshot = snapshotDocs(s)
        try {
            for (d in directives) {
                val (next, report, table) = applyDirective(s, planned, d)
                planned = next
                reports += report
                if (table.isNotEmpty()) touched += table
            }
            validateSchema(planned)
        } catch (e: Throwable) {
            s.docs = snapshot
            throw e
        }
        val schemaJson = schemaToWire(planned)
        if (dryRun) {
            s.docs = snapshot
            result = MigrateResult(false, schemaJson, reports)
        } else {
            s.schema = planned
            s.tables.clear()
            s.tables.putAll(planned.tables)
            advanceMigratedCounters(s, directives)
            notifySubs(s, touched)
            result = MigrateResult(true, schemaJson, reports)
        }
        fires = s.takePendingFires()
    } finally {
        s.lock.unlock()
    }
    for (f in fires) f.callback(f.value)
    return result
}

/** Moves a table's counter past the values a committed `setDefault` wrote into its `autoIncrementField`. */
private fun advanceMigratedCounters(s: Store, directives: List<Directive>) {
    // The final schema is read, not the directive's names: a later rename changes those.
    if (directives.none { it is Directive.SetDefault }) return
    for ((name, def) in s.tables) {
        val field = def.autoIncrementField ?: continue
        s.autoIncrementCounters[name] = maxOf(s.autoIncrementCounters[name] ?: 0L, highestStored(s, name, field))
    }
}

/** The largest int64 the table's rows hold in [field], or 0. */
private fun highestStored(s: Store, table: String, field: String): Long =
    tableRows(s, table)
        .mapNotNull { row -> (row.doc[field] as? JsonPrimitive)?.takeIf { it.isString }?.let { parseI64(it.content) } }
        .maxOrNull() ?: 0L

private data class Applied(val schema: SchemaDef, val report: DirectiveReport, val table: String)

private fun applyDirective(s: Store, planned: SchemaDef, d: Directive): Applied =
    when (d) {
        is Directive.RenameField -> applyRenameField(s, planned, d.table, d.from, d.to)
        is Directive.RenameTable -> applyRenameTable(s, planned, d.from, d.to)
        is Directive.ChangeType -> applyChangeType(s, planned, d)
        is Directive.DropField -> applyDropField(s, planned, d.table, d.field)
        is Directive.DropTable -> applyDropTable(s, planned, d.name)
        is Directive.DropIndex -> applyDropIndex(s, planned, d.table, d.name)
        is Directive.SetDefault -> applySetDefault(s, planned, d.table, d.field, d.value)
        is Directive.EvalExpr -> throw badRequest("evalExpr unsupported in-memory")
    }

private fun requireMigrateTable(schema: SchemaDef, name: String): TableDef =
    schema.tables[name] ?: throw badRequest("table '$name' does not exist")

private fun SchemaDef.withTable(name: String, td: TableDef): SchemaDef =
    SchemaDef(LinkedHashMap(tables).also { it[name] = td })

private fun tableRows(s: Store, table: String): List<StoredRow> = s.docs.entries.filter { it.key.table == table }.map { it.value }

private fun JsonObject.withField(name: String, value: JsonElement): JsonObject =
    JsonObject(LinkedHashMap(this).also { it[name] = value })

private fun JsonObject.withoutField(name: String): JsonObject = JsonObject(LinkedHashMap(this).also { it.remove(name) })

/** Rewrites every leaf field equal to [from] to [to] (server rename_filter_fields). */
internal fun renamedFilterExpr(expr: FilterExpr, from: String, to: String): FilterExpr {
    fun f(x: String) = if (x == from) to else x
    return when (expr) {
        is FilterExpr.And -> FilterExpr.And(expr.exprs.map { renamedFilterExpr(it, from, to) })
        is FilterExpr.Or -> FilterExpr.Or(expr.exprs.map { renamedFilterExpr(it, from, to) })
        is FilterExpr.Not -> FilterExpr.Not(renamedFilterExpr(expr.expr, from, to))
        is FilterExpr.In -> expr.copy(field = f(expr.field))
        is FilterExpr.Contains -> expr.copy(field = f(expr.field))
        is FilterExpr.Exists -> expr.copy(field = f(expr.field))
        is FilterExpr.OlderThan -> expr.copy(field = f(expr.field))
        is FilterExpr.Eq -> expr.copy(field = f(expr.field))
        is FilterExpr.Neq -> expr.copy(field = f(expr.field))
        is FilterExpr.Gt -> expr.copy(field = f(expr.field))
        is FilterExpr.Gte -> expr.copy(field = f(expr.field))
        is FilterExpr.Lt -> expr.copy(field = f(expr.field))
        is FilterExpr.Lte -> expr.copy(field = f(expr.field))
    }
}

/** Rewrites every field reference equal to [from] to [to] (server rename_value_expr_fields). */
internal fun renamedValueExpr(ve: ValueExpr, from: String, to: String): ValueExpr {
    fun r(x: ValueExpr) = renamedValueExpr(x, from, to)
    return when (ve) {
        is ValueExpr.Field -> if (ve.field == from) ValueExpr.Field(to) else ve
        is ValueExpr.Literal, ValueExpr.Now -> ve
        is ValueExpr.Concat -> ValueExpr.Concat(ve.parts.map(::r))
        is ValueExpr.Coalesce -> ValueExpr.Coalesce(ve.parts.map(::r))
        is ValueExpr.Add -> ValueExpr.Add(r(ve.left), r(ve.right))
        is ValueExpr.Sub -> ValueExpr.Sub(r(ve.left), r(ve.right))
        is ValueExpr.Mul -> ValueExpr.Mul(r(ve.left), r(ve.right))
        is ValueExpr.Div -> ValueExpr.Div(r(ve.left), r(ve.right))
        is ValueExpr.Lower -> ValueExpr.Lower(r(ve.value))
        is ValueExpr.Upper -> ValueExpr.Upper(r(ve.value))
        is ValueExpr.Trim -> ValueExpr.Trim(r(ve.value))
        is ValueExpr.CastTo -> ValueExpr.CastTo(r(ve.value), ve.to)
        is ValueExpr.Case ->
            ValueExpr.Case(ve.whens.map { CaseWhen(renamedFilterExpr(it.whenExpr, from, to), r(it.then)) }, r(ve.otherwise))
    }
}

/** Visits every field name a [ValueExpr] reads, including filter fields inside case whens. */
private fun walkValueExprFields(ve: ValueExpr, visit: (String) -> Unit) {
    when (ve) {
        is ValueExpr.Field -> visit(ve.field)
        is ValueExpr.Literal, ValueExpr.Now -> {}
        is ValueExpr.Concat -> ve.parts.forEach { walkValueExprFields(it, visit) }
        is ValueExpr.Coalesce -> ve.parts.forEach { walkValueExprFields(it, visit) }
        is ValueExpr.Add -> { walkValueExprFields(ve.left, visit); walkValueExprFields(ve.right, visit) }
        is ValueExpr.Sub -> { walkValueExprFields(ve.left, visit); walkValueExprFields(ve.right, visit) }
        is ValueExpr.Mul -> { walkValueExprFields(ve.left, visit); walkValueExprFields(ve.right, visit) }
        is ValueExpr.Div -> { walkValueExprFields(ve.left, visit); walkValueExprFields(ve.right, visit) }
        is ValueExpr.Lower -> walkValueExprFields(ve.value, visit)
        is ValueExpr.Upper -> walkValueExprFields(ve.value, visit)
        is ValueExpr.Trim -> walkValueExprFields(ve.value, visit)
        is ValueExpr.CastTo -> walkValueExprFields(ve.value, visit)
        is ValueExpr.Case -> {
            for (cw in ve.whens) {
                walkFilterExprFieldNames(cw.whenExpr, visit)
                walkValueExprFields(cw.then, visit)
            }
            walkValueExprFields(ve.otherwise, visit)
        }
    }
}

/** Server physical names are lowercased, so a case-only twin of [to] collides. */
private fun hasCaseTwin(names: Set<String>, from: String, to: String): Boolean =
    names.any { it != from && it.equals(to, ignoreCase = true) }

private fun applyRenameField(s: Store, planned: SchemaDef, table: String, from: String, to: String): Applied {
    val td = requireMigrateTable(planned, table)
    if (to in td.fields || hasCaseTwin(td.fields.keys, from, to)) throw badRequest("rename target '$table.$to' already exists")
    val fty = td.fields[from] ?: throw badRequest("renamed field '$table.$from' does not exist")
    fun rn(x: String?): String? = if (x == from) to else x
    val fields = LinkedHashMap(td.fields).also { it.remove(from); it[to] = fty }
    fun renamed(names: List<String>) = names.map { if (it == from) to else it }
    val indexes =
        td.indexes.map { idx ->
            idx.copy(
                fields = renamed(idx.fields),
                vector = idx.vector?.let { it.copy(filterFields = renamed(it.filterFields)) },
                whereClause = idx.whereClause?.let { renamedFilterExpr(it, from, to) },
            )
        }
    val computed = LinkedHashMap<String, ValueExpr>()
    // ENH-028: the computed map follows the rename; every expression reference is rewritten.
    for ((k, v) in td.computed) computed[if (k == from) to else k] = renamedValueExpr(v, from, to)
    val defaults = LinkedHashMap<String, JsonElement>()
    for ((k, v) in td.defaults) defaults[if (k == from) to else k] = v
    val descriptions = td.fieldDescriptions?.mapKeys { if (it.key == from) to else it.key }
    val updated =
        td.copy(
            fieldDescriptions = descriptions,
            fields = fields,
            indexes = indexes,
            ownerField = rn(td.ownerField),
            collaboratorsField = rn(td.collaboratorsField),
            autoIncrementField = rn(td.autoIncrementField),
            updatedAtField = rn(td.updatedAtField),
            ttl = td.ttl?.let { if (it.field == from) it.copy(field = to) else it },
            authorize = td.authorize?.let { renamedFilterExpr(it, from, to) },
            computed = computed,
            defaults = defaults,
        )
    var affected = 0L
    for (row in tableRows(s, table)) {
        val value = row.doc[from] ?: continue
        row.doc = row.doc.withoutField(from).withField(to, value)
        affected++
    }
    return Applied(planned.withTable(table, updated), DirectiveReport("renameField", affected), table)
}

private fun renameIdRefs(ty: FieldType, from: String, to: String): FieldType =
    ty.copy(
        table = if (ty.kind == "id" && ty.table == from) to else ty.table,
        inner = ty.inner?.let { renameIdRefs(it, from, to) },
        variants = ty.variants.map { renameIdRefs(it, from, to) },
        fields = ty.fields.mapValues { renameIdRefs(it.value, from, to) },
    )

private fun applyRenameTable(s: Store, planned: SchemaDef, from: String, to: String): Applied {
    if (to in planned.tables || hasCaseTwin(planned.tables.keys, from, to)) throw badRequest("rename target table '$to' already exists")
    val def = planned.tables[from] ?: throw badRequest("renamed table '$from' does not exist")
    // Id references to `from` follow the rename (onDelete preserved), the renamed table's own included.
    fun renamedRefs(td: TableDef) = td.copy(fields = LinkedHashMap(td.fields.mapValues { renameIdRefs(it.value, from, to) }))
    val tables = LinkedHashMap<String, TableDef>()
    for ((name, td) in planned.tables) {
        if (name != from) tables[name] = renamedRefs(td)
    }
    tables[to] = renamedRefs(def)
    val keys = s.docs.keys.filter { it.table == from }
    for (key in keys) {
        val row = s.docs.remove(key) ?: continue
        s.docs[RowKey(to, key.id)] = row
    }
    return Applied(SchemaDef(tables), DirectiveReport("renameTable", 0), to)
}

private fun castValidFor(cast: Cast, old: FieldType): Boolean {
    val tag = old.kind
    return when (cast) {
        Cast.ToString -> tag == "string" || tag == "number" || tag == "boolean" || tag == "int64"
        Cast.ToNumber -> tag == "string" || tag == "boolean" || tag == "int64"
        Cast.ToInt64 -> tag == "string" || tag == "number"
        Cast.ToBoolean -> tag == "string" || tag == "number"
    }
}

/** The finite decimal texts the server's str::parse::<f64> reads: ASCII digits, no blanks or hex. */
private val DECIMAL_TEXT = Regex("""[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?""")

/** Pure coercion (server migrate::coerce_value): null when [value] cannot coerce under [cast]. */
/** The int64 a whole double names, or null for a fraction or a value outside [-2^63, 2^63). */
private fun wholeToI64(f: Double): Long? =
    if (f % 1.0 == 0.0 && f >= Long.MIN_VALUE.toDouble() && f < Long.MAX_VALUE.toDouble()) f.toLong() else null

internal fun coerceValue(cast: Cast, value: JsonElement): JsonElement? {
    val prim = value as? JsonPrimitive
    return when (cast) {
        Cast.ToString -> valueText(value)?.let { jsonStr(it) }
        Cast.ToNumber ->
            when {
                prim == null -> null
                prim.isString -> {
                    val f = if (DECIMAL_TEXT.matches(prim.content)) prim.content.toDoubleOrNull() else null
                    if (f == null || f.isNaN() || f.isInfinite()) null else jsonNumberFromF64(f)
                }
                isJsonNumber(prim) -> value
                prim.content == "true" -> jsonNum("1")
                prim.content == "false" -> jsonNum("0")
                else -> null
            }
        Cast.ToInt64 ->
            when {
                prim == null -> null
                prim.isString -> if (isInt64String(prim)) value else null
                isJsonNumber(prim) -> (parseI64(prim.content) ?: wholeToI64(jsonNumberF64(prim)))?.let { jsonStr(formatI64(it)) }
                else -> null
            }
        Cast.ToBoolean ->
            when {
                prim == null -> null
                prim.isString ->
                    when (prim.content) {
                        "true", "1" -> jsonBool(true)
                        "false", "0" -> jsonBool(false)
                        else -> null
                    }
                isJsonNumber(prim) -> jsonBool(jsonNumberF64(prim) != 0.0)
                else -> null
            }
    }
}

private fun applyChangeType(s: Store, planned: SchemaDef, t: Directive.ChangeType): Applied {
    val td = requireMigrateTable(planned, t.table)
    val oldTy = td.fields[t.field] ?: throw badRequest("changed field '${t.table}.${t.field}' does not exist")
    val newTy = parseFieldType(t.to)
    if (oldTy.kind == "optional" && newTy.kind != "optional") {
        throw badRequest("changeType for ${t.table}.${t.field} requires an optional target for an optional source")
    }
    val source = if (oldTy.kind == "optional") oldTy.inner ?: oldTy else oldTy
    if (!castValidFor(t.cast, source)) throw badRequest("cast ${t.cast.wire} is not valid for ${t.table}.${t.field}")
    // A computed field holds what its expression gives, never a supplied value.
    val expr = td.computed[t.field]
    if (expr != null && t.default != null && t.default !is JsonNull) {
        throw badRequest("changeType default target '${t.table}.${t.field}' is a computed field")
    }
    fun coerceToTarget(v: JsonElement): JsonElement? = coerceValue(t.cast, v)?.takeIf { validateValue(newTy, it) }
    val fallback =
        t.default?.takeUnless { it is JsonNull }?.let {
            coerceToTarget(it)
                ?: throw badRequest("changeType default for ${t.table}.${t.field} is not representable under cast ${t.cast.wire}")
        }
    val updated = td.copy(fields = LinkedHashMap(td.fields).also { it[t.field] = newTy })
    checkPredicatesFit(updated, t.table, t.field)
    checkAuthorizeFits(updated, t.table, t.field)
    var affected = 0L
    for (row in tableRows(s, t.table).sortedBy { it.id }) {
        val original = row.doc[t.field]?.takeUnless { it is JsonNull } ?: continue
        affected++
        val next =
            coerceToTarget(original) ?: fallback
                ?: throw badRequest("changeType cannot coerce value in ${t.table}.${row.id} (${canonical(original)}) and no default given")
        checkConstraintsForField(updated, t.field, next)
        row.doc = row.doc.withField(t.field, next)
        if (expr != null) {
            row.doc = stampComputed(updated.copy(computed = mapOf(t.field to expr)), row.doc, s.now())
            val value = row.doc[t.field]
            val fits = if (value == null) newTy.kind == "optional" else validateValue(newTy, value)
            if (!fits) {
                throw badRequest("changeType of computed field '${t.table}.${t.field}': its expression does not give the new type (doc ${row.id})")
            }
        }
    }
    return Applied(planned.withTable(t.table, updated), DirectiveReport("changeType", affected), t.table)
}

/** The server rebuilds every partial index whose predicate reads a retyped field, so its literals must fit. */
private fun checkPredicatesFit(td: TableDef, table: String, field: String) {
    val unfit =
        td.indexes.filter { ix ->
            val pred = ix.whereClause
            if (ix.search || ix.vector != null || pred == null) return@filter false
            var reads = false
            walkFilterExprFieldNames(pred) { reads = reads || it == field }
            reads && runCatching { validateFilterExpr(pred, td) }.isFailure
        }
    if (unfit.isNotEmpty()) {
        throw badRequest("drop index '${unfit.joinToString("', '") { it.name }}' before changing the type of field '$table.$field'")
    }
}

/** A user scan checks `authorize` against the field types, so a literal that no longer fits fails every scan. */
private fun checkAuthorizeFits(td: TableDef, table: String, field: String) {
    val rule = td.authorize ?: return
    var reads = false
    walkFilterExprFieldNames(rule) { reads = reads || it == field }
    if (reads && runCatching { validateFilterExpr(withSamplePrincipal(rule), td) }.isFailure) {
        throw badRequest(
            "cannot change the type of field '$table.$field': the authorize predicate would no longer fit it (amend authorize first)",
        )
    }
}

private fun applyDropField(s: Store, planned: SchemaDef, table: String, field: String): Applied {
    val td = requireMigrateTable(planned, table)
    if (field !in td.fields) throw badRequest("dropped field '$table.$field' does not exist")
    // ENH-028: a computed expression reading the dropped field would dangle.
    for ((name, expr) in td.computed) {
        var referenced = false
        walkValueExprFields(expr) { if (it == field) referenced = true }
        if (referenced) {
            throw badRequest("cannot drop field '$table.$field': it is referenced by computed field '$table.$name'; drop the computed field first")
        }
    }
    // Server migrate::apply_drop_field: an index that names the field must be dropped first.
    val blocking =
        td.indexes.filter { ix ->
            var reads = false
            ix.whereClause?.let { pred -> walkFilterExprFieldNames(pred) { reads = reads || it == field } }
            reads || field in ix.fields || ix.vector?.filterFields?.contains(field) == true
        }
    if (blocking.isNotEmpty()) {
        throw badRequest("drop index '${blocking.joinToString("', '") { it.name }}' before dropping field '$table.$field'")
    }
    val updated =
        td.copy(
            fields = LinkedHashMap(td.fields).also { it.remove(field) },
            ownerField = td.ownerField.takeIf { it != field },
            collaboratorsField = td.collaboratorsField.takeIf { it != field },
            computed = LinkedHashMap(td.computed).also { it.remove(field) },
            fieldDescriptions = td.fieldDescriptions?.minus(field),
        )
    var affected = 0L
    for (row in tableRows(s, table)) {
        if (row.doc.containsKey(field)) {
            row.doc = row.doc.withoutField(field)
            affected++
        }
    }
    return Applied(planned.withTable(table, updated), DirectiveReport("dropField", affected), table)
}

private fun applyDropTable(s: Store, planned: SchemaDef, name: String): Applied {
    requireMigrateTable(planned, name)
    val keys = s.docs.keys.filter { it.table == name }
    keys.forEach { s.docs.remove(it) }
    val tables = LinkedHashMap(planned.tables).also { it.remove(name) }
    return Applied(SchemaDef(tables), DirectiveReport("dropTable", keys.size.toLong()), name)
}

private fun applyDropIndex(s: Store, planned: SchemaDef, table: String, name: String): Applied {
    val td = requireMigrateTable(planned, table)
    if (td.indexes.none { it.name == name }) throw badRequest("dropped index '$table.$name' does not exist")
    return Applied(planned.withTable(table, td.copy(indexes = td.indexes.filter { it.name != name })), DirectiveReport("dropIndex", 0), table)
}

private fun applySetDefault(s: Store, planned: SchemaDef, table: String, field: String, value: JsonElement): Applied {
    val td = requireMigrateTable(planned, table)
    val fty = td.fields[field] ?: throw badRequest("setDefault target '$table.$field' does not exist")
    // A computed field holds what its expression gives, never a supplied value.
    if (field in td.computed) throw badRequest("setDefault target '$table.$field' is a computed field")
    if (!validateValue(fty, value)) {
        throw schemaViolation("setDefault value for '$table.$field' does not match the field's declared type")
    }
    checkConstraintsForField(td, field, value)
    var affected = 0L
    for (row in tableRows(s, table)) {
        if (!row.doc.containsKey(field)) {
            row.doc = row.doc.withField(field, value)
            affected++
        }
    }
    if (td.autoIncrementField == field && highestStored(s, table, field) == Long.MAX_VALUE) {
        throw badRequest("setDefault on '$table.$field' leaves a value the autoIncrementField cannot count past")
    }
    return Applied(planned, DirectiveReport("setDefault", affected), table)
}
