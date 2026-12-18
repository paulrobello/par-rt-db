package dev.parrtdb.inmemory

import dev.parrtdb.admin.Directive
import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.inmemory.CSupport.assertCode
import dev.parrtdb.inmemory.CSupport.j
import dev.parrtdb.wire.Cast
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** Round-3 mirrors: canonical int64 spellings (RT-052) and unknown keys on scalar field types (RT-066). */
class ERound3Int64ScalarKeysTest {
    private val scalars = listOf("string", "number", "boolean", "null", "int64", "bytes", "any")

    private fun client(): InMemoryClient {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(schemaWith("""{"type":"int64"}""", indexTotal = true))
        return c
    }

    private fun schemaWith(total: String, indexTotal: Boolean = false): JsonElement {
        val idx = if (indexTotal) """[{"name":"by_name","fields":["name"]},{"name":"by_total","fields":["total"]}]""" else """[{"name":"by_name","fields":["name"]}]"""
        return j("""{"tables":{"counters":{"fields":{"name":{"type":"string"},"total":$total},"indexes":$idx}}}""")
    }

    private fun insert(c: InMemoryClient, total: String) =
        c.mutate(Transaction(listOf(Step.Insert("counters", j("""{"name":"a","total":"$total"}""")))))

    @Test
    fun nonCanonicalInt64SpellingsAreRejected() {
        for (bad in listOf("+5", "+0", "005", "00", "-0", "-00", "-05", " 5", "5 ", "", "-", "9223372036854775808", "-9223372036854775809")) {
            assertEquals(false, isInt64String(JsonPrimitive(bad)), "isInt64String($bad)")
            assertCode(ErrorCode.SCHEMA_VIOLATION) { insert(client(), bad) }
        }
    }

    @Test
    fun canonicalInt64SpellingsAreAcceptedUnchanged() {
        val c = client()
        val good = listOf("0", "5", "-5", "9223372036854775807", "-9223372036854775808")
        for (g in good) insert(c, g)
        val rows = (c.query(Query(table = "counters")) as JsonArray).map { ((it as JsonObject)["total"] as JsonPrimitive).content }
        assertEquals(good.toSet(), rows.toSet())
    }

    @Test
    fun eqBindsRejectNonCanonicalInt64Strings() {
        val c = client()
        insert(c, "5")
        for (bad in listOf("+5", "005", "-0")) {
            assertEquals(false, isInt64String(JsonPrimitive(bad)))
            assertFailsWith<RtDbException> {
                c.query(Query(table = "counters", index = "by_total", eq = listOf(JsonPrimitive(bad))))
            }.also { assertEquals(ErrorCode.BAD_REQUEST, it.code) }
        }
    }

    @Test
    fun canonicalParserBoundaries() {
        assertTrue(isInt64String(JsonPrimitive("-9223372036854775808")))
        assertEquals(null, parseCanonicalI64("+5"))
        assertEquals(null, parseCanonicalI64("-0"))
        assertEquals(0L, parseCanonicalI64("0"))
        assertEquals(Long.MIN_VALUE, parseCanonicalI64("-9223372036854775808"))
    }

    @Test
    fun scalarTypesRejectAnyExtraKeyAtPush() {
        for (tag in scalars) {
            val e = assertFailsWith<RtDbException> { InMemoryClient().pushSchema(schemaWith("""{"type":"$tag","optional":true}""")) }
            assertEquals(ErrorCode.BAD_REQUEST, e.code, tag)
            assertTrue(e.message.contains("optional"), "$tag: ${e.message}")
        }
    }

    @Test
    fun scalarsNestedInCompoundShapesAreChecked() {
        for (tag in scalars) {
            val bad = """{"type":"$tag","bogus":1}"""
            val wrapped =
                listOf(
                    """{"type":"optional","inner":$bad}""",
                    """{"type":"array","element":$bad}""",
                    """{"type":"record","value":$bad}""",
                    """{"type":"union","variants":[$bad]}""",
                    """{"type":"object","fields":{"x":$bad}}""",
                )
            for (w in wrapped) {
                assertCode(ErrorCode.BAD_REQUEST) { InMemoryClient().pushSchema(schemaWith(w)) }
            }
        }
    }

    @Test
    fun bareScalarsAndCompoundShapesStillPush() {
        for (tag in scalars) InMemoryClient().pushSchema(schemaWith("""{"type":"$tag"}"""))
        InMemoryClient().pushSchema(
            j(
                """{"tables":{"things":{"fields":{"name":{"type":"string"},"f":{"type":"object","fields":{
                "a":{"type":"optional","inner":{"type":"int64"}},"b":{"type":"array","element":{"type":"string"}},
                "c":{"type":"record","value":{"type":"any"}},"d":{"type":"vector","dimensions":3},
                "e":{"type":"id","table":"things"},"g":{"type":"literal","value":"x"}}}}}}}""",
            ),
        )
    }

    @Test
    fun changeTypeToScalarWithExtraKeyIsBadRequest() {
        val c = InMemoryClient(InMemoryOptions(now = { 1_000L }))
        c.pushSchema(j("""{"tables":{"users":{"fields":{"name":{"type":"string"},"age":{"type":"string"}}}}}"""))
        val ex =
            assertFailsWith<RtDbException> {
                c.applyMigration(
                    listOf(Directive.ChangeType("users", "age", j("""{"type":"int64","optional":true}"""), Cast.ToInt64)),
                    dryRun = false,
                )
            }
        assertEquals(ErrorCode.BAD_REQUEST, ex.code)
        assertTrue(ex.message.contains("optional"))
    }
}
