package dev.parrtdb.inmemory

import dev.parrtdb.errors.RtDbException
import dev.parrtdb.inmemory.CSupport.j
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import kotlinx.serialization.json.JsonArray
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** An over-budget TTL cascade keeps what it removed and converges over several ticks. */
class ETtlBudgetTest {
    private val schema =
        """{"tables":{
          "parent":{"fields":{"at":{"type":"number"}},"indexes":[{"name":"by_at","fields":["at"]}],"ttl":{"field":"at"}},
          "aItems":{"fields":{"parent":{"type":"id","table":"parent","onDelete":"cascade"}},
                    "indexes":[{"name":"by_parent","fields":["parent"]}]}
        }}"""

    @Test
    fun anOversizeExpiryConverges() {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(j(schema))
        fun count(table: String) = (c.query(Query(table = table)) as JsonArray).size
        val parent = c.mutate(Transaction(listOf(Step.Insert("parent", j("""{"at":5000}"""))))).single().id!!
        val total = 10_005
        (1..total).chunked(500).forEach { chunk ->
            c.mutate(Transaction(chunk.map { Step.Insert("aItems", j("""{"parent":"$parent"}""")) }))
        }
        assertEquals(0, c.tick(6_000))
        assertTrue(count("aItems") in 1..<total)
        assertEquals(1, count("parent"))
        assertEquals(1, c.tick(6_001))
        assertEquals(0, count("aItems"))
    }
}

class ESoftDeleteRemovalTest {
    private fun schema(soft: Boolean) = j("""{"tables":{"s":{"fields":{"n":{"type":"number"}},"softDelete":$soft}}}""")

    @Test
    fun aHeldDeletedRowBlocksDroppingSoftDelete() {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(schema(true))
        val id = c.mutate(Transaction(listOf(Step.Insert("s", j("""{"n":1}"""))))).single().id!!
        c.pushSchema(schema(false))
        c.pushSchema(schema(true))
        c.mutate(Transaction(listOf(Step.Delete("s", id))))
        assertFailsWith<RtDbException> { c.pushSchema(schema(false)) }
    }

    @Test
    fun anInt64ExpiryIsReaped() {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(
            j(
                """{"tables":{"s":{"fields":{"at":{"type":"int64"}},
                   "indexes":[{"name":"by_at","fields":["at"]}],"ttl":{"field":"at"}}}}""",
            ),
        )
        c.mutate(Transaction(listOf(Step.Insert("s", j("""{"at":"5000"}""")))))
        assertEquals(0, c.tick(4_000))
        assertEquals(1, c.tick(6_000))
    }
}
