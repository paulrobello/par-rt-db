package dev.parrtdb.net

import dev.parrtdb.admin.AdminClient
import dev.parrtdb.admin.AdminStreamFrame
import dev.parrtdb.admin.streamAdmin
import dev.parrtdb.transport.HttpTransport
import dev.parrtdb.transport.TransportRequest
import dev.parrtdb.transport.TransportResponse
import dev.parrtdb.transport.WsSession
import dev.parrtdb.transport.WsTransport
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking

class AdminStreamTest {
    @Test
    fun streamUsesAdminBearerAndClosesTheSession() = runBlocking {
        var closed = false
        val transport = object : HttpTransport, WsTransport {
            override suspend fun send(request: TransportRequest): TransportResponse = error("unexpected HTTP")
            override suspend fun connect(url: String, headers: Map<String, String>): WsSession {
                assertEquals("wss://example.test/admin/stream?db=demo&table=docs", url)
                assertEquals("Bearer admin", headers["Authorization"])
                return object : WsSession {
                    override val incoming = Channel<String>(3).apply {
                        trySend("""{"kind":"future"}""")
                        trySend("""{"kind":"gauges","gauges":{"connections":2}}""")
                        trySend("""{"kind":"op","event":{"db":"demo","table":"docs","docId":"a","kind":"insert","ts":9,"seq":1,"feedEpoch":"E"}}""")
                        close()
                    }
                    override suspend fun send(text: String) = error("unexpected message")
                    override fun checkAlive() = Unit
                    override suspend fun close() { closed = true }
                }
            }
        }
        val frames = AdminClient("https://example.test", "admin", transport).streamAdmin("demo", "docs").toList()
        assertEquals(2, frames.size)
        assertIs<AdminStreamFrame.Gauges>(frames.first())
        assertEquals("a", assertIs<AdminStreamFrame.Op>(frames.last()).event.docId)
        assertTrue(closed)
    }
}
