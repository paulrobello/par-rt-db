package dev.parrtdb.inmemory

import kotlinx.serialization.json.JsonObject
import dev.parrtdb.wire.jsonStr
import dev.parrtdb.wire.FilterExpr
import dev.parrtdb.errors.badRequest
import dev.parrtdb.errors.schemaViolation
import kotlinx.serialization.json.JsonElement

/** Values a finite literal-union (or lone literal) accepts; null when the type is not a finite set. */
private fun literalSet(ty: FieldType): List<JsonElement?>? =
    when (ty.kind) {
        "literal" -> listOf(ty.value)
        "union" ->
            if (ty.variants.isEmpty() || ty.variants.any { it.kind != "literal" }) null else ty.variants.map { it.value }
        else -> null
    }

/**
 * True when [next] is a safe widening of [old] (server schema::is_widening_of): finite literal-set
 * growth, or adding optional fields to a nested object shape.
 */
private fun isWideningOf(old: FieldType, next: FieldType): Boolean {
    val oldValues = literalSet(old)
    val newValues = literalSet(next)
    if (oldValues != null && newValues != null && oldValues.all { ov -> newValues.any { nv -> jsonEq(nv, ov) } }) return true
    return isObjectShapeWidening(old, next)
}

private fun isObjectShapeWidening(old: FieldType, next: FieldType): Boolean {
    if (old.kind == "array" && next.kind == "array") return isObjectShapeWidening(requireInner(old), requireInner(next))
    if (old.kind == "object" && next.kind == "object") {
        for ((name, oldTy) in old.fields) {
            val newTy = next.fields[name] ?: return false
            if (!stripOnDelete(newTy).equalTo(stripOnDelete(oldTy)) && !isWideningOf(oldTy, newTy)) return false
        }
        for ((name, newTy) in next.fields) if (name !in old.fields && newTy.kind != "optional") return false
        return true
    }
    return false
}

/** Strips onDelete from id fields, recursing through every compositor: adding or changing an action is additive. */
private fun stripOnDelete(ty: FieldType): FieldType =
    when (ty.kind) {
        "id" -> if (ty.onDelete == null) ty else FieldType("id", table = ty.table)
        "optional", "array", "record" -> FieldType(ty.kind, inner = stripOnDelete(requireInner(ty)))
        "union" -> FieldType("union", variants = ty.variants.map { stripOnDelete(it) })
        "object" -> FieldType("object", fields = ty.fields.mapValues { stripOnDelete(it.value) })
        else -> ty
    }

/**
 * FM-30: flips trgm to true on any search index in [next] that was already a search index in [old]
 * and did not declare trgm on this push. Returns the adjusted schema (Go mutates in place). A no-op
 * when [old] is null. Must run before [detectDestructiveChanges], which deliberately ignores trgm.
 */
fun grandfatherTrgm(old: SchemaDef?, next: SchemaDef): SchemaDef {
    if (old == null) return next
    val tables =
        next.tables.mapValues { (tableName, newTable) ->
            val oldTable = old.tables[tableName] ?: return@mapValues newTable
            newTable.copy(
                indexes =
                    newTable.indexes.map { ni ->
                        // A trigram index over more than 32 columns cannot be built.
                        if (!ni.search || ni.trgm || ni.fields.size > 32) {
                            ni
                        } else if (oldTable.indexes.any { it.name == ni.name && it.search }) {
                            ni.copy(trgm = true)
                        } else {
                            ni
                        }
                    },
            )
        }
    return SchemaDef(tables)
}

private fun sampled(value: JsonElement): JsonElement =
    if (value is JsonObject && value.size == 1 && ("\$user" in value || "\$email" in value)) jsonStr("sample") else value

/** [expr] with every principal marker replaced by a sample string. */
internal fun withSamplePrincipal(expr: FilterExpr): FilterExpr =
    when (expr) {
        is FilterExpr.And -> FilterExpr.And(expr.exprs.map { withSamplePrincipal(it) })
        is FilterExpr.Or -> FilterExpr.Or(expr.exprs.map { withSamplePrincipal(it) })
        is FilterExpr.Not -> FilterExpr.Not(withSamplePrincipal(expr.expr))
        is FilterExpr.Eq -> expr.copy(value = sampled(expr.value))
        is FilterExpr.Neq -> expr.copy(value = sampled(expr.value))
        is FilterExpr.Gt -> expr.copy(value = sampled(expr.value))
        is FilterExpr.Gte -> expr.copy(value = sampled(expr.value))
        is FilterExpr.Lt -> expr.copy(value = sampled(expr.value))
        is FilterExpr.Lte -> expr.copy(value = sampled(expr.value))
        is FilterExpr.Contains -> expr.copy(value = sampled(expr.value))
        is FilterExpr.In -> expr.copy(values = expr.values.map { sampled(it) })
        is FilterExpr.Exists, is FilterExpr.OlderThan -> expr
    }

/**
 * Refuses an `authorize` rule that does not fit its field types, which would fail every user's
 * scan. An index changes how a value is typed, so a table is skipped only when its rule and field
 * types are unchanged and either its indexes are too or the rule already failed, so a schema
 * already holding such a rule can re-push and add indexes.
 */
internal fun rejectUnfitAuthorize(old: SchemaDef?, next: SchemaDef) {
    for ((name, table) in next.tables) {
        val rule = table.authorize ?: continue
        val previous = old?.tables?.get(name)
        if (previous != null && previous.authorize == table.authorize && previous.fields == table.fields &&
            (previous.indexes == table.indexes || authorizeError(rule, previous) != null)
        ) {
            continue
        }
        authorizeError(rule, table)?.let {
            throw badRequest("authorize on table '$name' does not fit its fields: ${it.message}")
        }
    }
}

/** Why [rule] does not fit [table], with a sample string for each principal. */
private fun authorizeError(rule: FilterExpr, table: TableDef): Throwable? =
    runCatching { validateFilterExpr(withSamplePrincipal(rule), table) }.exceptionOrNull()

/**
 * Refuses a new index whose `where` does not fit its field types. An index the previous schema
 * already has under that name is skipped, so a database holding such an index can re-push.
 */
internal fun rejectUnfitIndexWhere(old: SchemaDef?, next: SchemaDef) {
    for ((name, table) in next.tables) {
        val known = old?.tables?.get(name)?.indexes?.map { it.name }?.toSet() ?: emptySet()
        for (index in table.indexes) {
            val predicate = index.whereClause ?: continue
            if (index.name in known) continue
            runCatching { validateFilterExpr(predicate, table) }.onFailure {
                throw badRequest("where of index '${index.name}' on table '$name' does not fit its fields: ${it.message}")
            }
        }
    }
}

private fun equalVectorSpec(a: VectorIndexSpec?, b: VectorIndexSpec?): Boolean =
    if (a == null || b == null) a == null && b == null else a.dimensions == b.dimensions && a.metric == b.metric && a.filterFields == b.filterFields

/**
 * Rejects a second push that removes or retypes any existing table, field or index
 * (server ddl.rs::detect_destructive_changes). Throws BAD_REQUEST with the server's messages.
 */
fun detectDestructiveChanges(old: SchemaDef, next: SchemaDef) {
    for ((tableName, oldTable) in old.tables) {
        val newTable = next.tables[tableName] ?: throw badRequest("removed table '$tableName'")
        for ((fieldName, oldType) in oldTable.fields) {
            val newType = newTable.fields[fieldName] ?: throw badRequest("removed field '$tableName.$fieldName'")
            val changed = !stripOnDelete(newType).equalTo(stripOnDelete(oldType))
            if (changed && !isWideningOf(oldType, newType)) throw badRequest("changed type of field '$tableName.$fieldName'")
        }
        for (oi in oldTable.indexes) {
            val ni = newTable.indexes.firstOrNull { it.name == oi.name } ?: throw badRequest("removed index '${oi.name}'")
            if (ni.fields != oi.fields) throw badRequest("changed fields of index '${oi.name}'")
            if (ni.search != oi.search) throw badRequest("changed kind of index '${oi.name}' (btree <-> search)")
            if (!equalVectorSpec(ni.vector, oi.vector)) throw badRequest("changed vector spec of index '${oi.name}'")
            if (ni.unique != oi.unique) throw badRequest("changed uniqueness of index '${oi.name}'")
            if (!jsonEq(ni.whereClause?.toJson(), oi.whereClause?.toJson())) throw badRequest("changed partial predicate of index '${oi.name}'")
            if (ni.language != oi.language) throw badRequest("changed language of search index '${oi.name}'")
        }
    }
}

/** Refuses to drop softDelete from a table that holds deleted rows: reads hide them only while it is declared. */
private fun Store.rejectRevealingDeletedRows(old: SchemaDef, next: SchemaDef) {
    for ((key, row) in docs) {
        if (row.deletedAt == null || old.tables[key.table]?.softDelete != true) continue
        if (next.tables[key.table]?.softDelete == false) {
            throw schemaViolation(
                "cannot remove softDelete from table '${key.table}': it holds deleted rows, which would become visible again; undelete them, or let the ttl reaper remove them",
            )
        }
    }
}

/**
 * Installs [schema] as the sole database schema, merging additively on later pushes: documents and
 * idempotency entries are preserved and the denormalized table map is repopulated. Validation runs
 * first, so an invalid TTL or non-indexable index field fails SCHEMA_VIOLATION like the live server.
 */
fun Store.pushSchema(schema: JsonElement) {
    val parsed = parseSchema(schema)
    locked {
        validateSchema(parsed)
        validateOnDelete(parsed)
        val adjusted = grandfatherTrgm(this.schema, parsed)
        rejectUnfitAuthorize(this.schema, adjusted)
        rejectUnfitIndexWhere(this.schema, adjusted)
        this.schema?.let {
            detectDestructiveChanges(it, adjusted)
            rejectRevealingDeletedRows(it, adjusted)
        }
        this.schema = adjusted
        for ((name, def) in adjusted.tables) tables[name] = def
    }
}
