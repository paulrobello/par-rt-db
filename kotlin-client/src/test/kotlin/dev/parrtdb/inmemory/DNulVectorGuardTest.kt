package dev.parrtdb.inmemory

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.inmemory.CSupport.insert
import dev.parrtdb.inmemory.CSupport.j
import dev.parrtdb.inmemory.CSupport.run
import dev.parrtdb.wire.FilterExpr
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.SearchQuery
import dev.parrtdb.wire.Step
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * RT-012 guard tests - the NUL (U+0000) and float4-range vector gates, mirroring the six
 * wire-corpus cases (error-nul-*, error-vector-component-out-of-range): doc string, doc nested
 * key, filter value, index eq value, search text, and a vector component beyond f32::MAX, plus
 * the accept side (a component at 3.0e38 is fine).
 *
 * NUL travels as the JSON escape inside the wire-JSON doc literals and as the Kotlin char escape
 * in direct string values - never as a raw byte in this source file.
 */
class DNulVectorGuardTest {
    /** The schema shared by the six corpus cases. */
    private val schema =
        """{"tables":{"d":{
            "fields":{
                "s":{"type":"string"},
                "e":{"type":"optional","inner":{"type":"any"}},
                "v":{"type":"optional","inner":{"type":"vector","dimensions":3}}
            },
            "indexes":[
                {"name":"by_s","fields":["s"]},
                {"name":"fts","fields":["s"],"search":true}
            ]
        }}}"""

    private fun store() = CSupport.deterministicStore(schema)

    private fun expectSchemaViolation(block: () -> Unit) {
        val e = assertFailsWith<RtDbException> { block() }
        assertEquals(ErrorCode.SCHEMA_VIOLATION, e.code, "got ${e.code}: ${e.message}")
        assertTrue(e.message.contains("NUL"), "message must mention NUL, got: ${e.message}")
    }

    private fun expectBadRequestWithNUL(block: () -> Unit) {
        val e = assertFailsWith<RtDbException> { block() }
        assertEquals(ErrorCode.BAD_REQUEST, e.code, "got ${e.code}: ${e.message}")
        assertTrue(e.message.contains("NUL"), "message must mention NUL, got: ${e.message}")
    }

    @Test
    fun insertRejectsNULInDocString() {
        expectSchemaViolation { run(store(), Step.Insert("d", j("""{"s":"a\u0000b"}"""))) }
    }

    @Test
    fun insertRejectsNULInNestedKey() {
        expectSchemaViolation {
            run(store(), Step.Insert("d", j("""{"s":"ok","e":{"k\u0000b":1}}""")))
        }
    }

    @Test
    fun insertRejectsVectorComponentOutOfRange() {
        val e = assertFailsWith<RtDbException> {
            run(store(), Step.Insert("d", j("""{"s":"ok","v":[1,2,1e+308]}""")))
        }
        assertEquals(ErrorCode.SCHEMA_VIOLATION, e.code, "got ${e.code}: ${e.message}")
        assertTrue(e.message.contains("invalid value"), "got: ${e.message}")
    }

    @Test
    fun insertAcceptsVectorAt3e38() {
        val id = insert(store(), "d", """{"s":"ok","v":[1,2,3.0e38]}""")
        assertTrue(id.isNotEmpty())
    }

    @Test
    fun filterValueRejectsNUL() {
        val s = store()
        run(s, Step.Insert("d", j("""{"s":"ok"}""")))
        expectBadRequestWithNUL {
            evalQuery(s, Query("d", filter = FilterExpr.Eq("s", JsonPrimitive("a\u0000"))))
        }
    }

    @Test
    fun indexEqValueRejectsNUL() {
        val s = store()
        run(s, Step.Insert("d", j("""{"s":"ok"}""")))
        expectBadRequestWithNUL {
            evalQuery(s, Query("d", index = "by_s", eq = listOf(JsonPrimitive("\u0000"))))
        }
    }

    @Test
    fun searchQueryTextRejectsNUL() {
        val s = store()
        run(s, Step.Insert("d", j("""{"s":"ok"}""")))
        expectBadRequestWithNUL {
            evalQuery(s, Query("d", search = SearchQuery("fts", "\u0000")))
        }
    }
}
