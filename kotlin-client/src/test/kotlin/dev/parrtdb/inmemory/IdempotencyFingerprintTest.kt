package dev.parrtdb.inmemory

import dev.parrtdb.wire.Transaction
import dev.parrtdb.wire.WireJson
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

class IdempotencyFingerprintTest {
    private fun fp(n: String) =
        idempotencyFingerprint(Transaction.fromJson(WireJson.parse("""{"steps":[{"op":"insert","table":"t","doc":{"n":$n}}]}""")))

    @Test
    fun `numbers the server reads as equal fingerprint equally`() {
        for ((a, b) in listOf("1" to "1.0", "1" to "1e0", "0" to "-0.0", "0" to "-0", "100000000000000000000" to "1e20")) {
            assertEquals(fp(a), fp(b), "$a vs $b")
        }
    }

    @Test
    fun `an integer at 2^53 stays distinct from the float`() {
        assertNotEquals(fp("9007199254740992"), fp("9007199254740992.0"))
    }

    @Test
    fun `an empty idempotency key is no key`() {
        val client = InMemoryClient()
        client.pushSchema(WireJson.parse("""{"tables":{"t":{"fields":{"n":{"type":"number"}},"indexes":[]}}}"""))
        fun insert(n: Int) = client.mutate(Transaction.fromJson(WireJson.parse("""{"steps":[{"op":"insert","table":"t","doc":{"n":$n}}]}""")), "")
        assertNotEquals(insert(1)[0].id, insert(2)[0].id)
    }
}
