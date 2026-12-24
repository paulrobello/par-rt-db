package dev.parrtdb.net

import dev.parrtdb.transport.WsSession
import dev.parrtdb.transport.WsTransport
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Transaction
import dev.parrtdb.wire.WireJson
import dev.parrtdb.ws.RtDbWsClient
import dev.parrtdb.ws.WsClosedException
import dev.parrtdb.ws.WsOptions
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlinx.coroutines.CancellationException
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
}
