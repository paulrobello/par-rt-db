package dev.parrtdb.ws

import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import dev.parrtdb.wire.WireJson
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject

class OptimisticTest {
    @Test
    fun insertsUnfilteredDocumentWithSyntheticIdentity() {
        val q = Query("items")
        val before = WireJson.parse("[]")
        val txn = Transaction(listOf(Step.Insert("items", WireJson.parse("{\"name\":\"x\"}"))))
        val result = projectOptimisticUpdate(q, before, txn)
        assertTrue(result.overlaid)
        val doc = (result.value as JsonArray).single() as JsonObject
        assertTrue(doc["_id"]!!.toString().contains("__optimistic__"))
    }

    @Test
    fun rejectsAmbiguousFilteredPatch() {
        val q = Query("items", index = "by_name")
        val before = WireJson.parse("[{\"_id\":\"a\",\"name\":\"x\"}]")
        val txn = Transaction(listOf(Step.Patch("items", "a", WireJson.parse("{\"name\":\"y\"}"))))
        assertFalse(projectOptimisticUpdate(q, before, txn).overlaid)
    }

    @Test
    fun pointDeleteProjectsToNull() {
        val q = Query("items", get = "a")
        val before = WireJson.parse("{\"_id\":\"a\",\"name\":\"x\"}")
        val txn = Transaction(listOf(Step.Delete("items", "a")))
        val result = projectOptimisticUpdate(q, before, txn)
        assertTrue(result.overlaid)
        assertEquals("null", result.value.toString())
    }
}
