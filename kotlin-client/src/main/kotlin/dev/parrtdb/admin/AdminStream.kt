package dev.parrtdb.admin

import dev.parrtdb.transport.WsTransport
import dev.parrtdb.ws.syncUrl
import dev.parrtdb.wire.StrictObj
import dev.parrtdb.wire.WireJson
import dev.parrtdb.http.withQuery
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.serialization.json.JsonElement

sealed interface AdminStreamFrame {
    data class Op(val event: OpEvent) : AdminStreamFrame
    data class Gauges(val value: JsonElement) : AdminStreamFrame
}

/** Opens the bearer-authenticated `/admin/stream` feed over a WebSocket transport. */
fun AdminClient.streamAdmin(db: String? = null, table: String? = null): Flow<AdminStreamFrame> = flow {
    val ws = core.transport as? WsTransport ?: throw UnsupportedOperationException("transport does not support WebSocket streams")
    val base = syncUrl(core.baseUrl).removeSuffix("/sync") + "/admin/stream"
    val params = listOfNotNull(db?.let { "db" to it }, table?.let { "table" to it })
    val session = ws.connect(withQuery(base, params), mapOf("Authorization" to "Bearer ${core.token}"))
    try {
        for (text in session.incoming) {
            parseAdminFrame(text)?.let { emit(it) }
        }
    } finally {
        session.close()
    }
}

private fun parseAdminFrame(text: String): AdminStreamFrame? = runCatching {
    val o = StrictObj.of(WireJson.parse(text), "adminStream")
    when (o.str("kind")) {
        "op" -> AdminStreamFrame.Op(OpEvent.fromJson(o.req("event")))
        "gauges" -> AdminStreamFrame.Gauges(o.req("gauges"))
        else -> null
    }.also { o.finish() }
}.getOrNull()
