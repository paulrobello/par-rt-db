package dev.parrtdb.net

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.transport.WsTransport
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import dev.parrtdb.ws.RtDbWsClient
import dev.parrtdb.ws.WsClosedException
import dev.parrtdb.ws.WsOptions
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonPrimitive

/** Live frames share the replay's budget under the server's 200 frames per 10 s. */
class WsPacingTest {
    private fun go(block: suspend CoroutineScope.() -> Unit) =
        runBlocking(Dispatchers.Default) { withTimeout(20_000) { block() } }

    private fun client(net: WsTransport, window: Long, hb: Long = 600_000) =
        RtDbWsClient("ws://x", "app", { "t" }, WsOptions(backoffBaseMs = 10, backoffMaxMs = 20, heartbeatMs = hb), net)
            .also { it.replayWindowMs = window }

    /** Fills the first window with 150 subscriptions. */
    private suspend fun CoroutineScope.fill(c: RtDbWsClient, s: Peer): List<Job> {
        val jobs = (1..150).map { launch { c.subscribe(Query(table = "t$it")).collect() } }
        repeat(150) { s.next("subscribe") }
        return jobs
    }

    private fun CoroutineScope.waitingMutate(c: RtDbWsClient) =
        async { runCatching { c.mutate(Transaction(listOf(Step.Delete("t", "a")))) } }

    @Test
    fun `a burst on a first connection stays under the limit, in order, with pings`() = go {
        val arrivals = ArrayDeque<Long>()
        val over = AtomicInteger()
        val s =
            Peer { frame ->
                synchronized(arrivals) {
                    val now = System.nanoTime()
                    while (arrivals.isNotEmpty() && now - arrivals.first() >= 400_000_000) arrivals.removeFirst()
                    if (arrivals.size >= 200) over.incrementAndGet()
                    arrivals.addLast(now)
                }
                if (type(frame) == "ping") incoming.trySend("""{"type":"pong"}""")
            }
        val c = client(Peers(s), window = 500, hb = 100)
        c.connect()
        val jobs =
            (1..320).map { launch(start = CoroutineStart.UNDISPATCHED) { c.subscribe(Query(table = "t$it")).collect() } }
        repeat(320) { s.next("subscribe") }
        val log = s.log.toList()
        assertEquals((1..320).map { "t$it" }, log.filter { type(it) == "subscribe" }.map { Regex("\"t(\\d+)\"").find(it)!!.value.trim('"') })
        // a ping after the window filled and before the last call went out
        val subscribes = log.indices.filter { type(log[it]) == "subscribe" }
        assertTrue(log.subList(subscribes[149], subscribes.last()).any { type(it) == "ping" }, "no ping while full")
        assertEquals(0, over.get())
        jobs.forEach { it.cancelAndJoin() }
        c.close()
    }

    @Test
    fun `a cancelled waiting call is never sent and a release still arrives`() = go {
        val s = Peer()
        val c = client(Peers(s), window = 700)
        c.connect()
        val jobs = fill(c, s)
        val call = waitingMutate(c)
        delay(50)
        assertTrue(call.isActive, "the call did not wait")
        call.cancelAndJoin()
        assertNull(withTimeoutOrNull(200) { jobs[0].cancelAndJoin(); null as Unit? })
        assertTrue(jobs[0].isCompleted, "cancelling a flow waited for the window")
        s.next("unsubscribe")
        assertTrue(s.log.none { type(it) == "mutate" }, "the cancelled call was sent")
        c.close()
    }

    @Test
    fun `inbound frames are handled while a call waits`() = go {
        val s = Peer()
        val c = client(Peers(s), window = 600_000)
        c.connect()
        val batches = Channel<Int>(Channel.UNLIMITED)
        val feed = launch { c.watchChanges().collect { batches.send(it.ops.size) } }
        val id = field(s.next("feedSubscribe"), "feedId")
        val jobs = (1..149).map { launch { c.subscribe(Query(table = "t$it")).collect() } }
        repeat(149) { s.next("subscribe") }
        val call = waitingMutate(c)
        delay(50)
        for (seq in 1..3) {
            s.incoming.trySend(
                """{"type":"feedEvents","feedId":"$id","feedEpoch":"e","head":$seq,"ops":[{"seq":$seq,"table":"t","docId":"a","kind":"insert","doc":null,"ts":1}]}""",
            )
            assertEquals(1, withTimeoutOrNull(1_000) { batches.receive() }, "batch $seq stuck")
        }
        assertTrue(call.isActive)
        c.close()
        assertEquals(1000, (call.await().exceptionOrNull() as WsClosedException).code)
        jobs.forEach { it.cancelAndJoin() }
        feed.cancelAndJoin()
    }

    @Test
    fun `a waiting call fails as unsent when the connection drops`() = go {
        val s = Peer()
        val next = Peer()
        val c = client(Peers(s, next), window = 600_000)
        c.connect()
        val jobs = fill(c, s)
        val call = waitingMutate(c)
        delay(50)
        s.drop()
        val e = call.await().exceptionOrNull() as WsClosedException
        assertTrue("before the call was sent" in e.reason, e.reason)
        next.next("subscribe")
        assertTrue(next.log.none { type(it) == "mutate" })
        c.close()
        jobs.forEach { it.cancelAndJoin() }
    }

    @Test
    fun `a refused join does not release a later join of the room`() = go {
        val s = Peer()
        val c = client(Peers(s), window = 600_000)
        c.connect()
        val refused = async { runCatching { c.presence("lobby", JsonPrimitive("a")).toList() } }
        s.next("presence")
        s.incoming.trySend("""{"type":"presenceErr","room":"lobby","error":{"code":"FORBIDDEN","message":"no"}}""")
        assertEquals(ErrorCode.FORBIDDEN, (refused.await().exceptionOrNull() as RtDbException).code)
        s.next("leavePresence")
        val later = launch { c.presence("lobby", JsonPrimitive("b")).collect() }
        s.next("presence")
        delay(100)
        assertEquals("presence", s.log.map(::type).last(), "${s.log.map(::type)}")
        assertTrue(later.isActive)
        later.cancelAndJoin()
        s.next("leavePresence")
        c.close()
    }

    // A presenceErr before the first snapshot may answer an update sent behind an accepted join.
    @Test
    fun `an early presence error leaves no membership behind`() = go {
        val s = Peer()
        val c = client(Peers(s), window = 600_000)
        c.connect()
        val flow = async { runCatching { c.presence("lobby").toList() } }
        s.next("presence")
        s.incoming.trySend("""{"type":"presenceErr","room":"lobby","error":{"code":"BAD_REQUEST","message":"ttl"}}""")
        s.incoming.trySend("""{"type":"presenceSnapshot","room":"lobby","members":[]}""")
        assertTrue(flow.await().isFailure)
        assertTrue(withTimeoutOrNull(1_000) { s.next("leavePresence") } != null, "${s.log.map(::type)}")
        c.close()
    }

    @Test
    fun `a collector joining right after an early error stays joined`() = go {
        val s = Peer()
        val c = client(Peers(s), window = 600_000)
        c.connect()
        val first = async { runCatching { c.presence("lobby").toList() } }
        s.next("presence")
        s.incoming.trySend("""{"type":"presenceErr","room":"lobby","error":{"code":"BAD_REQUEST","message":"ttl"}}""")
        assertTrue(first.await().isFailure)
        val sizes = Channel<Int>(Channel.UNLIMITED)
        val later = launch { c.presence("lobby").collect { sizes.send(it.size) } }
        s.next("presence")
        s.incoming.trySend("""{"type":"presenceSnapshot","room":"lobby","members":[]}""")
        assertEquals(0, withTimeoutOrNull(1_000) { sizes.receive() })
        delay(100)
        assertEquals("presence", s.log.map(::type).last(), "${s.log.map(::type)}")
        later.cancelAndJoin()
        s.next("leavePresence")
        c.close()
    }
}
