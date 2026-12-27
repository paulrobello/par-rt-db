package dev.parrtdb.net

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.transport.WsSession
import dev.parrtdb.transport.WsTransport
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import dev.parrtdb.wire.WireJson
import dev.parrtdb.ws.RtDbWsClient
import dev.parrtdb.ws.WsClosedException
import dev.parrtdb.ws.WsConnection
import dev.parrtdb.ws.WsOptions
import java.net.InetAddress
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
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
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonPrimitive

internal const val OK8 = """{"type":"authOk","user":{"kind":"machine","email":null,"name":null},"protocolVersion":3}"""

internal fun field(frame: String, name: String): String = (WireJson.parse(frame) as JsonObject)[name]!!.jsonPrimitive.content

internal fun type(frame: String) = field(frame, "type")

/** Records every frame after auth; [onSend] runs before a frame counts as sent. */
internal class Peer(val onSend: suspend Peer.(String) -> Unit = {}) : WsSession {
    override val incoming = Channel<String>(Channel.UNLIMITED)
    val frames = Channel<String>(Channel.UNLIMITED)
    val log = CopyOnWriteArrayList<String>()
    override suspend fun send(text: String) {
        if (type(text) == "auth") { incoming.trySend(OK8); return }
        onSend(text)
        log += text
        frames.trySend(text)
    }
    override fun checkAlive() {}
    override suspend fun close() { drop() }
    fun drop() { incoming.close(WsClosedException(1006, "drop")) }
    suspend fun next(kind: String): String {
        while (true) frames.receive().let { if (type(it) == kind) return it }
    }
}

internal class Peers(vararg val first: Peer) : WsTransport {
    val dials = AtomicInteger()
    val made = CopyOnWriteArrayList<Peer>()
    override suspend fun connect(url: String, headers: Map<String, String>): WsSession =
        (first.getOrNull(dials.getAndIncrement()) ?: Peer()).also { made += it }
}

/** Regression tests for adversarial round 8. */
class WsRound8Test {
    private fun go(block: suspend kotlinx.coroutines.CoroutineScope.() -> Unit) =
        runBlocking(Dispatchers.Default) { withTimeout(20_000) { block() } }

    private fun client(net: WsTransport, hb: Long = 600_000, onError: (Throwable) -> Unit = {}) =
        RtDbWsClient("ws://x", "app", { "t" }, WsOptions(backoffBaseMs = 10, backoffMaxMs = 20, heartbeatMs = hb, onError = onError), net)

    @Test
    fun `C27 listWorkflows surfaces the server error`() = go {
        val s = Peer()
        val c = client(Peers(s))
        c.connect()
        val r = async { runCatching { c.listWorkflows() } }
        val id = field(s.next("listWorkflows"), "workflowId")
        s.incoming.trySend("""{"type":"startWorkflowErr","workflowId":"$id","error":{"code":"RATE_LIMITED","message":"slow"}}""")
        assertEquals(ErrorCode.RATE_LIMITED, (r.await().exceptionOrNull() as RtDbException).code)
        c.close()
    }

    @Test
    fun `C7 a zero heartbeat sends no pings and keeps an idle session`() = go {
        val s = Peer()
        val net = Peers(s)
        val c = client(net, hb = 0)
        c.connect()
        delay(900)
        val sent = s.log.toList()
        val dials = net.dials.get()
        c.close()
        assertTrue(sent.isEmpty() && dials == 1, "dials=$dials sent=${sent.take(3)}")
    }

    @Test
    fun `C2 oversize frames are refused locally and never registered`() = go {
        val s = Peer()
        val next = Peer()
        val c = client(Peers(s, next))
        c.connect()
        val joined = launch { c.presence("lobby", JsonPrimitive("s")).collect() }
        s.next("presence")
        val huge = "é".repeat(40 * 1024) // 40 Ki chars, 80 KiB
        val blob: JsonElement = JsonPrimitive(huge)
        val calls: List<Pair<String, suspend () -> Unit>> =
            listOf(
                "subscribe" to suspend { c.subscribe(Query(table = huge)).collect() },
                "watchChanges" to suspend { c.watchChanges(listOf(huge)).collect() },
                "presence" to suspend { c.presence("other", blob).collect() },
                "setPresenceState" to suspend { c.setPresenceState("lobby", blob) },
                "mutate" to suspend { val r = c.mutate(Transaction(listOf(Step.Delete("t", huge)))); check(r.isNotEmpty()) },
            )
        val wrong = mutableListOf<String>()
        for ((name, call) in calls) {
            val e = withTimeoutOrNull(500) { runCatching { call() }.exceptionOrNull() }
            if ((e as? RtDbException)?.code != ErrorCode.BAD_REQUEST) wrong += "$name: $e"
        }
        assertTrue(wrong.isEmpty(), wrong.joinToString())
        s.drop()
        assertEquals("\"s\"", (WireJson.parse(next.next("presence")) as JsonObject)["state"].toString())
        delay(100)
        assertEquals(listOf("presence"), next.log.map(::type))
        joined.cancelAndJoin()
        c.close()
    }

    @Test
    fun `C2 an oversize auth frame is not retried`() = go {
        val net = Peers()
        val c = RtDbWsClient("ws://x", "app", { "t".repeat(70 * 1024) }, WsOptions(), net)
        val e = runCatching { c.connect() }.exceptionOrNull()
        c.close()
        assertEquals(ErrorCode.BAD_REQUEST, (e as? RtDbException)?.code, "$e")
    }

    /** A server that completes the upgrade and then never reads. */
    private fun deafServer(): ServerSocket {
        val server = ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))
        thread(isDaemon = true) {
            val s = server.accept()
            val head = StringBuilder()
            while (!head.endsWith("\r\n\r\n")) head.append(s.getInputStream().read().toChar())
            val key = Regex("(?i)Sec-WebSocket-Key:\\s*(\\S+)").find(head)!!.groupValues[1]
            val accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").toByteArray()))
            s.getOutputStream().write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: $accept\r\n\r\n".toByteArray())
            s.getOutputStream().flush()
            Thread.sleep(15_000)
            s.close()
        }
        return server
    }

    @Test
    fun `C25 a send cancelled mid-write does not break the next one`() = go {
        deafServer().use { server ->
            val conn = WsConnection.dial(HttpClient.newHttpClient(), URI("ws://127.0.0.1:${server.localPort}/sync"))
            val big = "x".repeat(32 shl 20)
            assertNull(withTimeoutOrNull(300) { conn.send(big) }, "the first write did not stall")
            val started = System.nanoTime()
            val next = runCatching { withTimeoutOrNull(300) { conn.send("y") } }
            assertNull(next.exceptionOrNull())
            assertTrue((System.nanoTime() - started) / 1_000_000 < 3_000, "the caller's deadline was not honored")
        }
    }

    @Test
    fun `C5 backoff grows while the server accepts and then drops`() = go {
        val at = CopyOnWriteArrayList<Long>()
        val net =
            object : WsTransport {
                override suspend fun connect(url: String, headers: Map<String, String>): WsSession {
                    at += System.nanoTime()
                    val p = Peer()
                    if (at.size <= 5) { p.incoming.trySend(OK8); p.drop() }
                    return object : WsSession by p {
                        override suspend fun send(text: String) {}
                    }
                }
            }
        val c = RtDbWsClient("ws://x", "app", { "t" }, WsOptions(backoffBaseMs = 40, backoffMaxMs = 5_000, heartbeatMs = 600_000), net)
        c.connect()
        while (at.size < 5) delay(5)
        c.close()
        val gaps = at.zipWithNext { a, b -> (b - a) / 1_000_000 }
        // 40, 80, 160, 320 ms
        assertTrue(gaps.last() >= 300 && gaps.sum() >= 580, "gaps=$gaps")
    }

    private fun snapshot(room: String, vararg ids: String) =
        """{"type":"presenceSnapshot","room":"$room","members":[${ids.joinToString { """{"connectionId":"$it","user":{"kind":"machine","email":null,"name":null},"state":null}""" }}]}"""

    private fun delta(room: String, id: String) =
        """{"type":"presenceDelta","room":"$room","seq":1,"joined":[{"connectionId":"$id","user":{"kind":"machine","email":null,"name":null},"state":null}],"left":[],"stateChanged":[]}"""

    private fun presenceErr(room: String, code: String) = """{"type":"presenceErr","room":"$room","error":{"code":"$code","message":"no"}}"""

    @Test
    fun `C3 a presence error after the snapshot keeps the room`() = go {
        val s = Peer()
        val errs = Channel<Throwable>(Channel.UNLIMITED)
        val c = client(Peers(s)) { errs.trySend(it) }
        c.connect()
        val sizes = Channel<Int>(Channel.UNLIMITED)
        val job = async { runCatching { c.presence("lobby").collect { sizes.send(it.size) } } }
        s.next("presence")
        s.incoming.trySend(snapshot("lobby", "1"))
        assertEquals(1, sizes.receive())
        s.incoming.trySend(presenceErr("lobby", "RATE_LIMITED"))
        s.incoming.trySend(delta("lobby", "2"))
        assertEquals(2, withTimeoutOrNull(1_000) { sizes.receive() })
        assertEquals(ErrorCode.RATE_LIMITED, (withTimeout(1_000) { errs.receive() } as RtDbException).code)
        assertTrue(job.isActive)
        job.cancelAndJoin()
        c.close()
    }

    @Test
    fun `C3 a refused join ends the flow and is not replayed`() = go {
        val s = Peer()
        val next = Peer()
        val c = client(Peers(s, next))
        c.connect()
        val job = async { runCatching { c.presence("lobby").toList() } }
        s.next("presence")
        s.incoming.trySend(presenceErr("lobby", "FORBIDDEN"))
        assertEquals(ErrorCode.FORBIDDEN, (job.await().exceptionOrNull() as RtDbException).code)
        s.drop()
        delay(300)
        assertEquals(emptyList<String>(), next.log.toList())
        c.close()
    }

    @Test
    fun `C26 a rejoin racing the last leave stays joined`() = go {
        val joins = AtomicInteger()
        val leaving = CompletableDeferred<Unit>()
        val rejoined = CompletableDeferred<Unit>()
        val s =
            Peer { frame ->
                if (type(frame) == "leavePresence" && !leaving.isCompleted) {
                    leaving.complete(Unit)
                    withTimeoutOrNull(300) { rejoined.await() }
                }
                if (type(frame) == "presence" && joins.incrementAndGet() == 2) rejoined.complete(Unit)
            }
        val c = client(Peers(s))
        c.connect()
        val a = launch { c.presence("lobby").collect() }
        s.next("presence")
        a.cancel()
        leaving.await()
        val b = launch { c.presence("lobby").collect() }
        delay(600)
        assertEquals("presence", s.log.map(::type).last(), "${s.log.map(::type)}")
        b.cancelAndJoin()
        c.close()
    }

    @Test
    fun `C24 flows collected before connect are sent once on the first session`() = go {
        val s = Peer()
        val c = client(Peers(s))
        val jobs =
            listOf(
                launch { c.subscribe(Query(table = "items")).collect() },
                launch { c.watchChanges().collect() },
                launch { c.presence("lobby").collect() },
            )
        delay(100)
        c.connect()
        delay(300)
        assertEquals(listOf("feedSubscribe", "presence", "subscribe"), s.log.map(::type).sorted())
        jobs.forEach { it.cancelAndJoin() }
        c.close()
    }

    @Test
    fun `C23 an entry closed during the replay is not reopened`() = go {
        for (kind in listOf("subscribe", "feedSubscribe", "presence")) {
            val gate = CompletableDeferred<String>()
            val open = CompletableDeferred<Unit>()
            val s = Peer()
            val next = Peer { frame -> if (type(frame) == kind && !gate.isCompleted) { gate.complete(frame); open.await() } }
            val c = client(Peers(s, next))
            c.connect()
            val jobs =
                listOf("a", "b").associateWith { name ->
                    launch {
                        when (kind) {
                            "subscribe" -> c.subscribe(Query(table = name)).collect()
                            "feedSubscribe" -> c.watchChanges(listOf(name)).collect()
                            else -> c.presence(name).collect()
                        }
                    }
                }
            repeat(2) { s.next(kind) }
            s.drop()
            val first = gate.await()
            val blocked = if (kind == "presence") field(first, "room") else if ("\"a\"" in first) "a" else "b"
            val closed = if (blocked == "a") "b" else "a"
            jobs.getValue(closed).cancel()
            delay(100)
            open.complete(Unit)
            delay(300)
            val reopened = next.log.filter { type(it) == kind && "\"$closed\"" in it }
            assertTrue(reopened.isEmpty(), "$kind reopened: $reopened in ${next.log}")
            jobs.values.forEach { it.cancelAndJoin() }
            c.close()
        }
    }

    /** A session that closes, like the server, on more than 200 frames in [windowMs]. */
    private fun limited(windowMs: Long, limited: AtomicInteger): Peer {
        val arrivals = ArrayDeque<Long>()
        return Peer { frame ->
            val over =
                synchronized(arrivals) {
                    val now = System.nanoTime()
                    while (arrivals.isNotEmpty() && now - arrivals.first() >= windowMs * 1_000_000) arrivals.removeFirst()
                    (arrivals.size >= 200).also { if (!it) arrivals.addLast(now) }
                }
            if (over) {
                limited.incrementAndGet()
                incoming.close(WsClosedException(4400, "rate limited"))
                throw java.io.IOException("closed")
            }
            if (type(frame) == "ping") incoming.trySend("""{"type":"pong"}""")
        }
    }

    @Test
    fun `C1 a large replay and the calls behind it stay under the rate limit`() = go {
        val hits = AtomicInteger()
        val s = Peer { frame -> if (type(frame) == "ping") incoming.trySend("""{"type":"pong"}""") }
        val next = limited(400, hits)
        val net = Peers(s, next)
        val c = client(net, hb = 150)
        c.replayWindowMs = 500
        c.connect()
        val jobs = (1..420).map { launch { c.subscribe(Query(table = "t$it")).collect() } }
        repeat(420) { s.next("subscribe") }
        s.drop()
        next.next("subscribe")
        // a call made during the replay goes out after it, and closing a flow does not wait for it
        val started = System.nanoTime()
        jobs[0].cancelAndJoin()
        assertTrue((System.nanoTime() - started) / 1_000_000 < 200, "cancel blocked behind the replay")
        val mutate = launch { val r = runCatching { c.mutate(Transaction(listOf(Step.Delete("t", "a")))) }; check(r.isFailure) }
        next.next("mutate")
        val kinds = next.log.map(::type)
        assertTrue(kinds.takeWhile { it != "mutate" }.count { it == "subscribe" } >= 419, "replay not first")
        assertTrue("ping" in kinds, "no ping during the replay")
        assertEquals(0 to 2, hits.get() to net.dials.get())
        mutate.cancel()
        jobs.forEach { it.cancelAndJoin() }
        c.close()
    }

    @Test
    fun `C1 a queued join survives its first collector`() = go {
        val s = Peer()
        val next = Peer()
        val c = client(Peers(s, next))
        c.replayWindowMs = 700
        c.connect()
        val jobs = (1..160).map { launch { c.subscribe(Query(table = "t$it")).collect() } }
        repeat(160) { s.next("subscribe") }
        s.drop()
        repeat(145) { next.next("subscribe") }
        val first = launch { c.presence("lobby").collect() }
        delay(50)
        val second = launch { c.presence("lobby").collect() }
        delay(50)
        first.cancelAndJoin()
        delay(1_500)
        assertEquals(1, next.log.count { type(it) == "presence" }, "${next.log.map(::type).groupBy { it }.mapValues { it.value.size }}")
        second.cancelAndJoin()
        jobs.forEach { it.cancelAndJoin() }
        c.close()
    }

    @Test
    fun `C25 a write the peer never reads closes the connection`() = go {
        deafServer().use { server ->
            val conn = WsConnection.dial(HttpClient.newHttpClient(), URI("ws://127.0.0.1:${server.localPort}/sync"), writeTimeoutMs = 300)
            val sent = withTimeoutOrNull(3_000) { runCatching { conn.send("x".repeat(32 shl 20)) } }
            assertTrue(sent?.exceptionOrNull() is java.io.IOException, "the stalled send ended with $sent")
            assertTrue(conn.incoming.receiveCatching().isClosed, "the stalled write left the connection open")
        }
    }

    @Test
    fun `C25 closing the connection releases a stalled sender`() = go {
        deafServer().use { server ->
            val conn = WsConnection.dial(HttpClient.newHttpClient(), URI("ws://127.0.0.1:${server.localPort}/sync"))
            val sending = async { runCatching { conn.send("x".repeat(32 shl 20)) } }
            delay(200)
            conn.close()
            val sent = withTimeoutOrNull(3_000) { sending.await() }
            sending.cancel()
            assertTrue(sent?.exceptionOrNull() is java.io.IOException, "the stalled send ended with $sent")
        }
    }
}
