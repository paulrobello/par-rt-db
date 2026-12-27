package dev.parrtdb.net

import dev.parrtdb.admin.AdminClient
import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.http.ChangeFeedStreamOptions
import dev.parrtdb.http.RtDbHttpClient
import dev.parrtdb.wire.WireJson
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout

class PublishedApiTest {
    @Test
    fun schemaAndGrantCredentials() = runBlocking {
        TestHttpServer().use { srv ->
            val client = RtDbHttpClient(srv.baseUrl, "demo", "machine")
            srv.reply(body = """{"tables":{}}""")
            client.fetchSchema()
            assertEquals("/api/db/demo/schema", srv.requests.last().path)
            srv.reply(body = """{"token":"private","url":"https://example.test/share/private","expiresAt":99}""")
            val grant = client.mintShareGrant("docs", "a", "b", 60)
            assertFalse(grant.toString().contains("private"))
            assertEquals("Bearer machine", srv.requests.last().header("Authorization"))
            assertEquals("/api/db/demo/share-grants", srv.requests.last().path)
            assertEquals(WireJson.parse("""{"table":"docs","id":"a","blobId":"b","ttlSeconds":60}"""), WireJson.parse(srv.requests.last().body))
            srv.reply(body = """{"_id":"a"}""")
            client.readShare(grant.token)
            assertNull(srv.requests.last().header("Authorization"))
            assertEquals("/share/private", srv.requests.last().path)
            srv.reply(body = """{"url":"blob","expiresAt":99}""")
            assertEquals("blob", client.getShareSignedUrl(grant.token, 30).url)
            assertEquals("ttlSeconds=30", srv.requests.last().query)
            assertNull(srv.requests.last().header("Authorization"))
            srv.reply(body = """{"ok":true}""")
            client.revokeShareGrant(grant.token)
            assertEquals("DELETE", srv.requests.last().method)
            assertEquals("Bearer machine", srv.requests.last().header("Authorization"))
            assertFailsWith<RtDbException> { client.readShare("..") }
            Unit
        }
    }

    @Test
    fun writeFence() = runBlocking {
        TestHttpServer().use { srv ->
            val admin = AdminClient(srv.baseUrl, "admin")
            srv.reply(body = """{"quiesced":true,"generation":17}""")
            assertTrue(admin.getQuiesce("demo").quiesced)
            val state = admin.quiesce("demo")
            srv.reply(body = """{"quiesced":false,"generation":17}""")
            assertFalse(admin.unquiesce("demo", state.generation).quiesced)
            assertEquals(listOf("GET", "POST", "DELETE"), srv.requests.map { it.method })
            assertEquals("17", srv.requests.last().header("x-rtdb-quiesce-generation"))
        }
    }

    @Test
    fun stopInterruptsPollSleep() = runBlocking {
        withTimeout(5000) {
            TestHttpServer().use { srv ->
                val client = RtDbHttpClient(srv.baseUrl, "demo", "machine")
                srv.reply(body = """{"ops":[],"nextSeq":0,"head":0,"logId":"L"}""")
                val feed = client.streamChanges(options = ChangeFeedStreamOptions(pollIntervalMs = 60000))
                val waiting = async { feed.next() }
                while (srv.requests.isEmpty()) delay(5)
                feed.stop()
                assertNull(waiting.await())
            }
        }
    }

    @Test
    fun changedLogEndsFeed() = runBlocking {
        withTimeout(10000) {
            TestHttpServer().use { srv ->
                val client = RtDbHttpClient(srv.baseUrl, "demo", "machine")
                val feed = client.streamChanges(options = ChangeFeedStreamOptions(pollIntervalMs = 1))
                srv.reply(body = """{"ops":[{"seq":5,"table":"t","docId":"d","kind":"insert","doc":{"a":1},"ts":9}],"nextSeq":5,"head":7,"logId":"L"}""")
                assertEquals(5L, feed.next()?.seq)
                srv.reply(body = """{"ops":[],"nextSeq":0,"head":0,"logId":"new"}""")
                assertEquals(ErrorCode.INTERNAL, assertFailsWith<RtDbException> { feed.next() }.code)
                assertNull(feed.next())
            }
        }
    }

    @Test
    fun feedWithoutCursorOmitsSinceAndThenResumes() = runBlocking {
        withTimeout(10000) {
            TestHttpServer().use { srv ->
                val client = RtDbHttpClient(srv.baseUrl, "demo", "machine")
                val feed = client.streamChanges(options = ChangeFeedStreamOptions(pollIntervalMs = 1))
                srv.reply(body = """{"ops":[{"seq":5,"table":"t","docId":"d","kind":"insert","doc":{"a":1},"ts":9}],"nextSeq":9,"head":9,"logId":"L"}""")
                assertEquals(5L, feed.next()?.seq)
                assertNull(srv.requests.last().query?.ifEmpty { null })
                assertEquals(5L, feed.currentCursor)
                srv.reply(body = """{"ops":[{"seq":12,"table":"t","docId":"d","kind":"insert","doc":{"a":1},"ts":9}],"nextSeq":12,"head":12,"logId":"L"}""")
                assertEquals(12L, feed.next()?.seq)
                // The page's cursor, which a table filter can put past the last delivered op.
                assertEquals("since=9", srv.requests.last().query)
            }
        }
    }
}
