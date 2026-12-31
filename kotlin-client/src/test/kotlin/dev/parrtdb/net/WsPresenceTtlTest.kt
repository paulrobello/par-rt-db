package dev.parrtdb.net

import dev.parrtdb.ws.RtDbWsClient
import dev.parrtdb.ws.WsOptions
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive

/** A re-join keeps what is left of a state's ttl (the join frame has none of its own). */
class WsPresenceTtlTest {
    /** The presence frames a re-join sends [waitMs] after a state update. */
    private fun rejoinFrames(ttlMs: Long?, waitMs: Long, gap: Boolean): List<String> =
        runBlocking(Dispatchers.Default) {
            withTimeout(60_000) {
                val first = Peer()
                val second = Peer()
                val net = Peers(first, second)
                val c = RtDbWsClient("ws://x", "app", { "t" }, WsOptions(backoffBaseMs = 1, backoffMaxMs = 1, heartbeatMs = 600_000), net)
                c.connect()
                val room = launch { c.presence("r", JsonPrimitive("start")).collect() }
                first.next("presence")
                first.incoming.send("""{"type":"presenceSnapshot","room":"r","members":[]}""")
                c.setPresenceState("r", JsonPrimitive("typing"), ttlMs)
                first.next("presenceState")
                val before = first.log.size
                delay(waitMs)
                val peer: Peer
                if (gap) {
                    peer = first
                    for (seq in listOf(1, 3)) {
                        first.incoming.send("""{"type":"presenceDelta","room":"r","seq":$seq,"joined":[],"left":[],"stateChanged":[]}""")
                    }
                } else {
                    peer = second
                    first.drop()
                }
                val rest = mutableListOf(peer.next("presence"))
                // Leaving drops a state frame that is still queued, so take it first.
                if (ttlMs != null && ttlMs > waitMs) rest += peer.next("presenceState")
                // A later frame marks the end of the re-join.
                room.cancel()
                while (true) {
                    val f = peer.frames.receive()
                    if (type(f) == "leavePresence") break
                    rest += f
                }
                c.close()
                assertTrue(before > 0)
                rest.filter { type(it).startsWith("presence") }
            }
        }

    @Test
    fun `a live ttl survives a re-join`() {
        for (gap in listOf(false, true)) {
            val sent = rejoinFrames(600_000, 0, gap)
            assertEquals(listOf("presence", "presenceState"), sent.map(::type), "gap=$gap")
            assertTrue("typing" !in sent[0], sent[0])
            assertEquals("typing", field(sent[1], "state"))
            assertTrue(field(sent[1], "ttlMs").toLong() in 1..600_000, sent[1])
        }
    }

    @Test
    fun `an expired state is not re-joined and one without ttl is`() {
        val expired = rejoinFrames(50, 100, false)
        assertEquals(1, expired.size, "$expired")
        assertTrue("typing" !in expired[0], expired[0])
        val kept = rejoinFrames(null, 0, false)
        assertEquals(1, kept.size, "$kept")
        assertEquals("typing", field(kept[0], "state"))
    }
}
