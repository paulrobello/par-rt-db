package dev.parrtdb.inmemory

import dev.parrtdb.inmemory.CSupport.j
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import kotlinx.serialization.json.JsonArray
import kotlin.test.Test
import kotlin.test.assertEquals

/** A restrict anywhere below an expired parent keeps everything its cascade reached (server reaper.rs). */
class ETtlCascadeTest {
    private fun ref(table: String, action: String) =
        """{"type":"optional","inner":{"type":"id","table":"$table","onDelete":"$action"}}"""

    private val schema =
        """{"tables":{
          "parent":{"fields":{"at":{"type":"number"}},"indexes":[{"name":"by_at","fields":["at"]}],"ttl":{"field":"at"}},
          "aItems":{"fields":{"parent":${ref("parent", "cascade")}},"indexes":[{"name":"by_parent","fields":["parent"]}]},
          "zLocks":{"fields":{"parent":${ref("parent", "restrict")},"item":${ref("aItems", "restrict")}},
                    "indexes":[{"name":"by_parent","fields":["parent"]},{"name":"by_item","fields":["item"]}]}
        }}"""

    @Test
    fun aRestrictedExpiryDeletesNothing() {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(j(schema))
        fun insert(table: String, doc: String) = c.mutate(Transaction(listOf(Step.Insert(table, j(doc))))).single().id!!
        fun count(table: String) = (c.query(Query(table = table)) as JsonArray).size
        val held = insert("parent", """{"at":1}""")
        insert("aItems", """{"parent":"$held"}""")
        insert("zLocks", """{"parent":"$held"}""")
        val deep = insert("parent", """{"at":2}""")
        val deepItem = insert("aItems", """{"parent":"$deep"}""")
        insert("aItems", """{"parent":"$deep"}""")
        insert("zLocks", """{"item":"$deepItem"}""")
        val control = insert("parent", """{"at":3}""")
        insert("aItems", """{"parent":"$control"}""")

        assertEquals(1, c.tick(2_000))
        assertEquals(2, count("parent"))
        assertEquals(3, count("aItems"))
        assertEquals(2, count("zLocks"))
    }
}

/** The cascade walk keeps its stack on the heap: a chain under the row budget never overflows. */
class ELongChainCascadeTest {
    @Test
    fun deletingTheRootOfALongChainRemovesEveryLevel() {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(
            j(
                """{"tables":{"nodes":{"fields":{"parent":{"type":"optional","inner":
                  {"type":"id","table":"nodes","onDelete":"cascade"}}},
                  "indexes":[{"name":"by_parent","fields":["parent"]}]}}}""",
            ),
        )
        val ids = (0 until 9_900).chunked(500).flatMap { chunk ->
            c.mutate(Transaction(chunk.map { Step.Insert("nodes", j("{}")) })).map { it.id!! }
        }
        (1 until ids.size).chunked(500).forEach { chunk ->
            c.mutate(Transaction(chunk.map { Step.Patch("nodes", ids[it], j("""{"parent":"${ids[it - 1]}"}""")) }))
        }

        c.mutate(Transaction(listOf(Step.Delete("nodes", ids[0]))))

        assertEquals(0, (c.query(Query(table = "nodes")) as JsonArray).size)
    }
}
