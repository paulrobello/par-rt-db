package dev.parrtdb.net

import dev.parrtdb.transport.JdkTransport
import dev.parrtdb.transport.WsSession
import dev.parrtdb.transport.WsTransport
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Transaction
import dev.parrtdb.wire.WireJson
import dev.parrtdb.ws.RtDbWsClient
import dev.parrtdb.ws.WsClosedException
import dev.parrtdb.ws.WsOptions
import java.net.InetAddress
import java.net.ServerSocket
import java.net.SocketTimeoutException
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withTimeoutOrNull

private const val OK = """{"type":"authOk","user":{"kind":"machine","email":null,"name":null},"protocolVersion":3}"""

/** In-process session: answers auth, records frames. */
private class Sess(val authReply: Boolean = true, val failSends: Boolean = false) : WsSession {
    override val incoming = Channel<String>(Channel.UNLIMITED)
    val sent = Channel<String>(Channel.UNLIMITED)
    @Volatile var closed = false
    override suspend fun send(text: String) {
        if ("\"type\":\"auth\"" in text) { if (authReply) incoming.trySend(OK); sent.trySend(text); return }
        if (failSends) throw java.io.IOException("Output closed")
        sent.trySend(text)
    }
    override fun checkAlive() {}
    override suspend fun close() { closed = true; incoming.close(WsClosedException(1000, "closed")) }
    fun drop() { incoming.close(WsClosedException(1006, "drop")) }
}

private class Net(val dial: suspend (Int) -> WsSession) : WsTransport {
    val dials = AtomicInteger()
    override suspend fun connect(url: String, headers: Map<String, String>): WsSession = dial(dials.incrementAndGet())
}

/** Connection-lifecycle failures: close, handshake, redial and silent-peer handling. */
class WsLifecycleTest {
    private fun opts(hb: Long = 600_000, auth: Long = 200, onError: (Throwable) -> Unit = {}) =
        WsOptions(backoffBaseMs = 10, backoffMaxMs = 20, heartbeatMs = hb, authTimeoutMs = auth, onError = onError)

    private fun go(block: suspend kotlinx.coroutines.CoroutineScope.() -> Unit) = runBlocking(Dispatchers.Default) { block() }

    @Test
    fun `close during connect`() = go {
        val s = Sess(authReply = false)
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(auth = 5000), Net { s })
        val d = async { runCatching { c.connect() } }
        s.sent.receive()
        c.close()
        s.incoming.trySend(OK)
        val r = d.await()
        delay(200)
        val m = withTimeoutOrNull(1000) { runCatching { c.mutate(Transaction(emptyList())) } }
        assertTrue(r.isFailure && s.closed, "connect()=$r after close(); socket closed=${s.closed}; mutate afterwards=${m ?: "hung 1s"}")
    }

    @Test
    fun `redial whose dial hangs is retried`() = go {
        val s = Sess()
        val net = Net { n -> if (n == 2) awaitCancellation() else if (n == 1) s else Sess() }
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(), net)
        c.connect()
        s.drop()
        delay(1500)
        val n = net.dials.get()
        c.close()
        assertTrue(n >= 3, "dials=$n after 1.5s with authTimeoutMs=200")
    }

    /** Real JDK transport: a redial reaches a host that accepts TCP but never answers the upgrade. */
    @Test
    fun `jdk redial into a black hole`() = runBlocking(Dispatchers.Default) {
        val hole = ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))
        FakeWsServer().use { srv ->
            val jdk = JdkTransport()
            val dials = AtomicInteger()
            val t = object : WsTransport {
                override suspend fun connect(url: String, headers: Map<String, String>): WsSession =
                    if (dials.incrementAndGet() == 2) jdk.connect("ws://127.0.0.1:${hole.localPort}/sync", headers) else jdk.connect(url, headers)
            }
            val c = RtDbWsClient(srv.url, "app", { "t" }, WsOptions(backoffBaseMs = 20, backoffMaxMs = 50, authTimeoutMs = 300), t)
            val d = async { c.connect() }
            srv.next(); srv.send(OK); d.await()
            srv.sendClose(1001)
            delay(4000)
            val n = dials.get()
            c.close()
            hole.close()
            assertTrue(n >= 3, "dials=$n, 4s after the drop with authTimeoutMs=300")
        }
    }

    /** Real JDK transport: the 101 arrives after the dial was abandoned. */
    @Test
    fun `a socket that opens after the handshake timeout is closed`() = go {
        ServerSocket(0, 8, InetAddress.getByName("127.0.0.1")).use { srv ->
            val sawEof = CompletableDeferred<Boolean>()
            thread(isDaemon = true) {
                val s = srv.accept()
                s.soTimeout = 5000
                val inp = s.getInputStream()
                val head = StringBuilder()
                while (!head.endsWith("\r\n\r\n")) head.append(inp.read().toChar())
                val key = Regex("(?i)Sec-WebSocket-Key:\\s*(\\S+)").find(head)!!.groupValues[1]
                val accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").toByteArray()))
                Thread.sleep(600)
                s.getOutputStream().write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: $accept\r\n\r\n".toByteArray())
                s.getOutputStream().flush()
                sawEof.complete(runCatching { while (inp.read() >= 0) {} }.exceptionOrNull() !is SocketTimeoutException)
            }
            val c = RtDbWsClient("ws://127.0.0.1:${srv.localPort}/sync", "app", { "t" }, opts())
            assertTrue(runCatching { c.connect() }.isFailure)
            assertTrue(sawEof.await(), "the late socket stayed open")
            c.close()
        }
    }

    @Test
    fun `connect timeout is visible to the caller`() = go {
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(), Net { Sess(authReply = false) })
        var seen: Throwable? = null
        supervisorScope {
            val j = launch(CoroutineExceptionHandler { _, e -> seen = e }) { c.connect() }
            j.join()
        }
        val e = runCatching { c.connect() }.exceptionOrNull()
        c.close()
        assertTrue(seen != null, "launch { connect() } ended with no exception reported; connect() threw ${e?.javaClass?.simpleName}, is CancellationException=${e is CancellationException}")
    }

    @Test
    fun `cancelled token fetch does not kill the manager`() = go {
        val s = Sess()
        val calls = AtomicInteger()
        val errs = Channel<Throwable>(Channel.UNLIMITED)
        val c = RtDbWsClient("ws://x", "app", { if (calls.incrementAndGet() == 2) throw CancellationException("refresh job cancelled"); "t" }, opts { errs.trySend(it) }, Net { n -> if (n == 1) s else Sess() })
        c.connect()
        val live = async { runCatching { c.subscribe(Query(table = "items")).first() } }
        s.sent.receive(); s.sent.receive()
        s.drop()
        delay(1000)
        errs.receive()
        val second = errs.tryReceive().getOrNull()
        val n = calls.get()
        val state = if (live.isActive) "still waiting" else "ended"
        c.close()
        assertTrue(n >= 3, "token calls=$n, second onError=$second, live flow $state")
    }

    @Test
    fun `subscribe survives IOException from a dying socket`() = go {
        val s = Sess(failSends = true)
        val next = Sess()
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(), Net { n -> if (n == 1) s else next })
        c.connect()
        val r = async { runCatching { c.subscribe(Query(table = "items")).first() } }
        delay(100)
        s.drop()
        val out = withTimeoutOrNull(500) { r.await() }
        val replayed = next.sent.tryReceive().getOrNull() to next.sent.tryReceive().getOrNull()
        c.close()
        assertTrue(out == null, "flow ended with ${out?.exceptionOrNull()} instead of waiting for the replay; frames on new socket=$replayed")
    }

    @Test
    fun `watchChanges survives IOException from a dying socket`() = go {
        val s = Sess(failSends = true)
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(), Net { n -> if (n == 1) s else Sess() })
        c.connect()
        val r = async { runCatching { c.watchChanges().first() } }
        delay(100)
        s.drop()
        val out = withTimeoutOrNull(500) { r.await() }
        c.close()
        assertTrue(out == null, "flow ended with ${out?.exceptionOrNull()} instead of waiting for the replay")
    }

    /** Real JDK transport: the peer vanishes without a close frame, then the app subscribes before the next heartbeat. */
    @Test
    fun `jdk subscribe on a dropped socket`() = runBlocking(Dispatchers.Default) {
        FakeWsServer().use { srv ->
            val c = RtDbWsClient(srv.url, "app", { "t" }, WsOptions(backoffBaseMs = 50, heartbeatMs = 3000))
            val d = async { c.connect() }
            srv.next(); srv.send(OK); d.await()
            srv.dropClient()
            val out = ArrayList<String>()
            repeat(5) {
                val f = async { runCatching { c.subscribe(Query(table = "items")).first() } }
                delay(100)
                out += if (f.isActive) { f.cancel(); "waiting" } else f.await().exceptionOrNull().toString()
            }
            c.close()
            assertTrue(out.all { it == "waiting" }, "flows: $out")
        }
    }

    @Test
    fun `presence collected while reconnecting waits for replay`() = go {
        val s = Sess()
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(auth = 60_000), Net { n -> if (n == 1) s else Sess(authReply = false) })
        c.connect()
        s.drop()
        delay(200)
        val sub = async { runCatching { c.subscribe(Query(table = "items")).first() } }
        val pres = async { runCatching { c.presence("lobby").first() } }
        delay(300)
        val a = sub.isActive
        val p = if (pres.isActive) "waiting" else pres.await().toString()
        c.close()
        assertEquals("subscribe waiting=true presence=waiting", "subscribe waiting=$a presence=$p")
    }

    @Test
    fun `silent peer is detected`() = go {
        val s = Sess()
        val net = Net { n -> if (n == 1) s else Sess() }
        val c = RtDbWsClient("ws://x", "app", { "t" }, opts(hb = 20), net)
        c.connect()
        delay(1000)
        val n = net.dials.get()
        c.close()
        assertTrue(n > 1, "about 50 unanswered pings, dials=$n")
    }

    @Test
    fun `a peer that answers pings is kept`() = go {
        FakeWsServer().use { srv ->
            val c = RtDbWsClient(srv.url, "app", { "t" }, opts(hb = 100, auth = 5000))
            val d = async { c.connect() }
            srv.next()
            srv.send(OK)
            d.await()
            delay(1000)
            val n = srv.connections
            c.close()
            assertEquals(1, n)
        }
    }
}
