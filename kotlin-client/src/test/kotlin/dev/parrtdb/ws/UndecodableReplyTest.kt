package dev.parrtdb.ws

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.net.Peer
import dev.parrtdb.net.Peers
import dev.parrtdb.net.field
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.Step
import dev.parrtdb.wire.Transaction
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout

class UndecodableReplyTest {
    @Test
    fun `an unknown code or an extra field fails the call and ends the subscription`() =
        // The ceiling only catches a hang.
        runBlocking(Dispatchers.Default) {
            withTimeout(60_000) {
                val peer = Peer()
                val c = RtDbWsClient("ws://x", "app", { "t" }, WsOptions(heartbeatMs = 600_000), Peers(peer))
                c.connect()
                val flow = async { runCatching { c.subscribe(Query("items")).collect {} } }
                val qid = field(peer.next("subscribe"), "queryId")

                suspend fun failure(reply: (String) -> String): RtDbException {
                    val call = async { runCatching { c.mutate(Transaction(emptyList<Step>())) } }
                    val id = field(peer.next("mutate"), "mutId")
                    peer.incoming.trySend("""{"type":"brandNewFrame","mutId":"$id"}""")
                    peer.incoming.trySend(reply(id))
                    return call.await().exceptionOrNull() as RtDbException
                }

                val ok = failure { """{"type":"mutateOk","mutId":"$it","results":[],"newField":1}""" }
                assertEquals(ErrorCode.INTERNAL, ok.code)
                assertTrue("may have been applied" in ok.message)

                val err = failure { """{"type":"mutateErr","mutId":"$it","error":{"code":"BRAND_NEW_CODE","message":"why"}}""" }
                assertEquals(ErrorCode.INTERNAL, err.code)

                peer.incoming.trySend("""{"type":"subscribeErr","queryId":"$qid","error":{"code":"RATE_LIMITED","message":"why"},"newField":1}""")
                val ended = flow.await().exceptionOrNull() as RtDbException
                assertEquals(ErrorCode.INTERNAL, ended.code)
                assertTrue("RATE_LIMITED: why" in ended.message)
                // An unknown code alone decodes; it must end the flow, not be retried as INTERNAL.
                val again = async { runCatching { c.subscribe(Query("other")).collect {} } }
                val other = field(peer.next("subscribe"), "queryId")
                peer.incoming.trySend("""{"type":"subscribeErr","queryId":"$other","error":{"code":"BRAND_NEW_CODE","message":"why"}}""")
                val refused = again.await().exceptionOrNull() as RtDbException
                assertEquals("BRAND_NEW_CODE: why", refused.message)
                c.close()
            }
        }
}
