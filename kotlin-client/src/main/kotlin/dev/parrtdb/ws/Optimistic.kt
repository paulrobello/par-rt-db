package dev.parrtdb.ws

import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import java.util.concurrent.atomic.AtomicLong
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

data class OptimisticProjection(val overlaid: Boolean, val value: JsonElement? = null)

private val syntheticId = AtomicLong()
private val skip = OptimisticProjection(false)

/** Project only changes whose membership is known without consulting the server schema. */
fun projectOptimisticUpdate(
    query: Query,
    last: JsonElement?,
    txn: Transaction,
    now: () -> Long = System::currentTimeMillis,
): OptimisticProjection {
    if (query.fields != null || query.distinct || query.lookups != null || query.unique ||
        query.first || query.count || query.paginate != null || query.aggregate != null ||
        query.search != null || query.vectorSearch != null || query.hybridSearch != null
    ) return skip

    val docs = when {
        query.get != null && last is JsonObject -> mutableListOf(last)
        query.get == null && last is JsonArray -> last.map { it as? JsonObject ?: return skip }.toMutableList()
        else -> return skip
    }
    val filtered = query.filter != null || query.index != null || !query.eq.isNullOrEmpty() ||
        query.gt != null || query.gte != null || query.lt != null || query.lte != null
    fun index(id: String): Int = docs.indexOfFirst { it["_id"] == JsonPrimitive(id) }
    for (step in txn.steps) {
        when (step) {
            is Step.ExpectBefore -> return skip
            is Step.Delete -> if (step.table == query.table) {
                docs.removeAll { it["_id"] == JsonPrimitive(step.id) }
            }
            is Step.Insert -> if (step.table == query.table && query.get == null) {
                if (filtered || query.order != null || (query.take != null && docs.size >= query.take)) return skip
                val doc = step.doc as? JsonObject ?: return skip
                docs += JsonObject(doc + mapOf(
                    "_id" to JsonPrimitive("__optimistic__${syntheticId.incrementAndGet()}"),
                    "_creationTime" to JsonPrimitive(now()),
                    "_version" to JsonPrimitive(1),
                ))
            }
            is Step.Patch -> if (step.table == query.table) {
                if (filtered) return skip
                val i = index(step.id)
                if (i >= 0) docs[i] = JsonObject(docs[i] + (step.fields as? JsonObject ?: return skip))
            }
            is Step.Replace -> if (step.table == query.table) {
                if (filtered) return skip
                val i = index(step.id)
                if (i >= 0) {
                    val doc = step.doc as? JsonObject ?: return skip
                    docs[i] = JsonObject(doc + docs[i].filterKeys { it == "_id" || it == "_creationTime" })
                }
            }
            is Step.ExpectVersion, is Step.ExpectFields, is Step.ExpectAbsent, is Step.ExpectNoMatch,
            is Step.Schedule, is Step.CancelSchedule, is Step.StartWorkflow, is Step.CancelWorkflow -> Unit
            else -> return skip
        }
    }
    val result = if (query.get == null) JsonArray(docs) else docs.singleOrNull() ?: JsonNull
    return if (result == last) skip else OptimisticProjection(true, result)
}
