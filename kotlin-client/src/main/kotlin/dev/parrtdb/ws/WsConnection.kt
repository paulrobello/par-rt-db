package dev.parrtdb.ws

import dev.parrtdb.http.await
import dev.parrtdb.transport.WsSession
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.withTimeoutOrNull

/** A WebSocket connection ended; [code] is the close status (1006 for abnormal loss). */
class WsClosedException(val code: Int, val reason: String, cause: Throwable? = null) :
    java.io.IOException("websocket closed ($code): $reason", cause)

/**
 * One open `java.net.http.WebSocket` with complete text messages delivered on [incoming].
 * Fragmented frames (`last == false`) are reassembled before delivery. The channel closes with a
 * [WsClosedException] cause when the socket ends.
 */
internal class WsConnection private constructor(
    private val ws: WebSocket,
    override val incoming: Channel<String>,
    private val writeTimeoutMs: Long,
) : WsSession {
    private val writeLock = kotlinx.coroutines.sync.Mutex()

    override suspend fun send(text: String) {
        writeLock.lock()
        val write =
            try {
                ws.sendText(text, true)
            } catch (e: Throwable) {
                writeLock.unlock()
                throw e
            }
        // The JDK rejects a second send until the first one really completes, so the lock follows
        // the write and not the caller, who may give up first.
        val done = CompletableFuture<Unit>()
        write.whenComplete { _, error ->
            if (error == null) done.complete(Unit) else done.completeExceptionally((error as? CompletionException)?.cause ?: error)
        }
        done.whenComplete { _, error ->
            writeLock.unlock()
            if (error is java.io.IOException) incoming.close(WsClosedException(1006, error.message ?: "send failed", error))
        }
        // A peer that stops reading would otherwise hold the send path for good.
        CompletableFuture.delayedExecutor(writeTimeoutMs, TimeUnit.MILLISECONDS).execute {
            if (done.completeExceptionally(WsClosedException(1006, "send not completed in $writeTimeoutMs ms"))) ws.abort()
        }
        // A copy: cancelling the awaited future must not release the lock.
        done.thenApply { it }.await()
    }

    /**
     * Liveness probe for the heartbeat. The JDK client does not always call the listener when the peer
     * drops the TCP connection without a close frame, so a closed input or output side is reported here.
     */
    override fun checkAlive() {
        if (ws.isInputClosed || ws.isOutputClosed) incoming.close(WsClosedException(1006, "connection lost"))
    }

    /** Best-effort graceful close, then abort so a silent peer cannot hold the socket open. */
    override suspend fun close() {
        withTimeoutOrNull(1000) { runCatching { ws.sendClose(WebSocket.NORMAL_CLOSURE, "").await() } }
        ws.abort()
    }

    private class Listener(private val out: Channel<String>) : WebSocket.Listener {
        private val buf = StringBuilder()

        override fun onOpen(webSocket: WebSocket) {
            webSocket.request(1)
        }

        override fun onText(webSocket: WebSocket, data: CharSequence, last: Boolean): CompletionStage<*>? {
            buf.append(data)
            if (last) {
                val text = buf.toString()
                buf.setLength(0)
                out.trySend(text)
            }
            webSocket.request(1)
            return null
        }

        override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*>? {
            out.close(WsClosedException(statusCode, reason))
            webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "")
            return null
        }

        override fun onError(webSocket: WebSocket, error: Throwable) {
            out.close(WsClosedException(1006, error.message ?: "transport error", error))
        }
    }

    companion object {
        /** A frame is at most 64 KiB, so a write this slow means the peer is gone. */
        private const val WRITE_TIMEOUT_MS = 30_000L

        /** Dials [uri]; [headers] are added to the upgrade request. */
        suspend fun dial(
            http: HttpClient,
            uri: URI,
            headers: Map<String, String> = emptyMap(),
            writeTimeoutMs: Long = WRITE_TIMEOUT_MS,
        ): WsConnection {
            val ch = Channel<String>(Channel.UNLIMITED)
            val builder = http.newWebSocketBuilder()
            for ((k, v) in headers) builder.header(k, v)
            val opening = builder.buildAsync(uri, Listener(ch))
            // A cancellation can land after the socket opened but before this coroutine resumed.
            val ws =
                try {
                    opening.await()
                } catch (e: Throwable) {
                    opening.whenComplete { late, _ -> late?.abort() }
                    throw e
                }
            return WsConnection(ws, ch, writeTimeoutMs)
        }
    }
}
