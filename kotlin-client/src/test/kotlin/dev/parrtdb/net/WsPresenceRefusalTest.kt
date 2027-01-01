package dev.parrtdb.net

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.wire.Query
import dev.parrtdb.ws.RtDbWsClient
import dev.parrtdb.ws.WsOptions
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive

/** A `presenceErr` for a join refused for an oversize room name, and a presence state refused
 * for its ttl. */
class WsPresenceRefusalTest {
    private val echo = "r".repeat(256)
    private val oversize = "r".repeat(300)

    private val list = """{"type":"presenceSnapshot","room":"$echo",""" +
        """"members":[{"connectionId":"1","user":{"kind":"machine","email":null,"name":null},"state":null}]}"""

    @Test
    fun `a cut echo ends the longer join and it is not replayed`() = runBlocking(Dispatchers.Default) {
        withTimeout(20_000) {
            val first = Peer()
            val second = Peer()
            val c = RtDbWsClient("ws://x", "app", { "t" }, WsOptions(backoffBaseMs = 10, backoffMaxMs = 20, heartbeatMs = 600_000), Peers(first, second))
            c.connect()
            // The shorter room joins first, so routing by exact name would end it instead.
            val controlSizes = Channel<Int>(Channel.UNLIMITED)
            val control = launch { c.presence(echo).collect { controlSizes.trySend(it.size) } }
            first.next("presence")
            val room = async { runCatching { c.presence(oversize).toList() } }
            first.next("presence")
            first.incoming.trySend("""{"type":"presenceErr","room":"$echo","error":{"code":"BAD_REQUEST","message":"invalid room name"}}""")
            val e = room.await().exceptionOrNull()
            assertTrue(e is RtDbException && e.code == ErrorCode.BAD_REQUEST && e.message == "invalid room name", "$e")
            // The shorter room's flow lives on: its member list still reaches it.
            first.incoming.trySend(list)
            assertEquals(1, controlSizes.receive())
            assertTrue(control.isActive)
            first.drop()
            // The shorter room is replayed. A refused room is not: nothing follows its join
            // before the subscribe sent now, which marks the end of the replay.
            assertEquals(echo, field(second.next("presence"), "room"))
            launch { c.subscribe(Query(table = "t")).collect() }
            second.next("subscribe")
            val joins = second.log.filter { type(it) == "presence" }.map { field(it, "room") }
            assertEquals(listOf(echo), joins)
            c.close()
        }
    }

    /** The server refuses such a ttl on every call. One that reached the cache would be replayed as
     * a null join that drops the accepted state. */
    @Test
    fun `a ttl that is not positive is refused before the cache`() = runBlocking(Dispatchers.Default) {
        withTimeout(20_000) {
            val first = Peer()
            val second = Peer()
            val errs = Channel<Throwable>(Channel.UNLIMITED)
            val options = WsOptions(backoffBaseMs = 10, backoffMaxMs = 20, heartbeatMs = 600_000, onError = { errs.trySend(it) })
            val c = RtDbWsClient("ws://x", "app", { "t" }, options, Peers(first, second))
            c.connect()
            val room = launch { c.presence("r", JsonPrimitive("start")).collect() }
            first.next("presence")
            c.setPresenceState("r", JsonPrimitive("typing"), 5_000)
            first.next("presenceState")
            val before = first.log.size
            for (ttl in listOf(0L, -5L)) {
                c.setPresenceState("r", JsonPrimitive("stale"), ttl)
                // Reported as a presenceErr for the room is.
                val e = errs.tryReceive().getOrNull()
                assertTrue(e is RtDbException && e.code == ErrorCode.BAD_REQUEST && e.message == "ttl must be positive", "$e")
            }
            // Nothing was sent, and the cache is as it was: the next session re-joins with the
            // typing state and the time left of its ttl.
            first.drop()
            val join = second.next("presence")
            assertTrue("typing" !in join && "stale" !in join, join)
            val state = second.next("presenceState")
            assertEquals("typing", field(state, "state"))
            assertTrue(field(state, "ttlMs").toLong() in 1..5000, state)
            assertEquals(before, first.log.size)
            c.close()
        }
    }
}
