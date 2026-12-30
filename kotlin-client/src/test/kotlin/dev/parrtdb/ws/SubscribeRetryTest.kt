package dev.parrtdb.ws

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.net.Peer
import dev.parrtdb.net.Peers
import dev.parrtdb.net.field
import dev.parrtdb.wire.Query
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonElement

private fun refusal(id: String, code: String) =
    """{"type":"subscribeErr","queryId":"$id","error":{"code":"$code","message":"x"}}"""

private fun update(id: String) = """{"type":"queryUpdate","queryId":"$id","result":[]}"""

class SubscribeRetryTest {
    // The ceiling only catches a hang.
    private fun go(block: suspend CoroutineScope.() -> Unit) =
        runBlocking(Dispatchers.Default) { withTimeout(60_000) { block() } }

    private fun client(peer: Peer, backoffMs: Long) =
        RtDbWsClient("ws://x", "app", { "t" }, WsOptions(backoffBaseMs = backoffMs, backoffMaxMs = backoffMs * 4, heartbeatMs = 600_000), Peers(peer))

    @Test
    fun `a transient subscribeErr is retried and delivers nothing`() = go {
        val peer = Peer()
        val c = client(peer, 20)
        c.connect()
        val values = Channel<JsonElement>(Channel.UNLIMITED)
        val collector = launch { c.subscribe(Query("items")).collect { values.send(it) } }
        val first = peer.next("subscribe")
        val id = field(first, "queryId")
        for (code in listOf("RATE_LIMITED", "INTERNAL", "OVERLOADED")) {
            peer.incoming.trySend(refusal(id, code))
            assertEquals(first, peer.next("subscribe"), code)
        }
        peer.incoming.trySend(update(id))
        values.receive()
        collector.cancelAndJoin()
        c.close()
    }

    @Test
    fun `cancelling the collector cancels a pending retry`() = go {
        val peer = Peer()
        val c = client(peer, 200)
        c.connect()
        val first = launch { c.subscribe(Query("a")).collect {} }
        val a = field(peer.next("subscribe"), "queryId")
        val values = Channel<JsonElement>(Channel.UNLIMITED)
        val second = launch { c.subscribe(Query("b")).collect { values.send(it) } }
        val b = field(peer.next("subscribe"), "queryId")
        peer.incoming.trySend(refusal(a, "RATE_LIMITED"))
        // A value for b proves the refusal of a has been handled.
        peer.incoming.trySend(update(b))
        values.receive()
        first.cancelAndJoin()
        peer.next("unsubscribe")
        // b's second retry is due well after a's would have been.
        repeat(2) {
            peer.incoming.trySend(refusal(b, "RATE_LIMITED"))
            assertEquals(b, field(peer.next("subscribe"), "queryId"))
        }
        second.cancelAndJoin()
        c.close()
    }

    @Test
    fun `any other code ends the flow`() = go {
        val peer = Peer()
        val c = client(peer, 20)
        c.connect()
        val result = async { runCatching { c.subscribe(Query("items")).collect {} } }
        val id = field(peer.next("subscribe"), "queryId")
        peer.incoming.trySend(refusal(id, "FORBIDDEN"))
        assertEquals(ErrorCode.FORBIDDEN, (result.await().exceptionOrNull() as RtDbException).code)
        c.close()
    }
}
