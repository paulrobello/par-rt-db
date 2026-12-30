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

    // The same table of declined shapes runs in all six clients.
    @Test
    fun declinedQueryShapes() {
        val lookups = """[{"field":"owner","table":"users","as":"ownerDoc"}]"""
        val shapes = listOf(
            """{"table":"items","fields":["n"]}""",
            """{"table":"items","get":"a","fields":["n"]}""",
            """{"table":"items","lookups":$lookups}""",
            """{"table":"items","get":"a","lookups":$lookups}""",
            """{"table":"items","index":"i","distinct":true}""",
            """{"table":"items","search":{"index":"s","query":"q"}}""",
            """{"table":"items","vectorSearch":{"index":"v","vector":[1],"limit":5}}""",
            """{"table":"items","hybridSearch":{"query":"q","vector":[1],"limit":5}}""",
        )
        val txns = listOf(
            Transaction(listOf(Step.Delete("items", "a"))),
            Transaction(listOf(Step.Insert("items", WireJson.parse("{\"n\":2}")))),
        )
        for (shape in shapes) {
            val query = Query.fromJson(WireJson.parse(shape))
            val last = WireJson.parse(if (query.get != null) """{"_id":"a"}""" else """[{"_id":"a"}]""")
            for (txn in txns) assertFalse(projectOptimisticUpdate(query, last, txn).overlaid, shape)
        }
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
