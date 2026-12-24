package dev.parrtdb.inmemory

import dev.parrtdb.wire.StepResult
import dev.parrtdb.wire.Transaction
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlin.math.abs

/** One cached keyed transaction. */
internal class IdempotentResult(val fingerprint: String, val results: List<StepResult>)

/**
 * The text an idempotency key is bound to: the transaction's wire JSON with sorted object keys and
 * integral floats written as integers, so `1` and `1.0` compare equal (server
 * `idempotency_fingerprint`).
 */
internal fun idempotencyFingerprint(txn: Transaction): String = compactJson(canonicalizeNumbers(txn.toJson()))

private const val MAX_EXACT = 9_007_199_254_740_992.0

private fun canonicalizeNumbers(v: JsonElement): JsonElement =
    when {
        v is JsonArray -> JsonArray(v.map(::canonicalizeNumbers))
        v is JsonObject -> JsonObject(v.mapValues { canonicalizeNumbers(it.value) })
        v is JsonPrimitive && numOf(v) != null && parsesAsFloat(v.content) -> {
            val f = v.content.toDouble()
            if (f == kotlin.math.floor(f) && abs(f) < MAX_EXACT) JsonPrimitive(f.toLong()) else JsonPrimitive(f)
        }
        else -> v
    }

/** serde_json's number typing: `-0` and integers outside the i64/u64 range are floats. */
private fun parsesAsFloat(literal: String): Boolean =
    literal == "-0" || literal.any { it in ".eE" } || (literal.toLongOrNull() == null && literal.toULongOrNull() == null)
