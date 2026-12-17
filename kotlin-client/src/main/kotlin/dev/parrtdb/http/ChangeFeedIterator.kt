package dev.parrtdb.http

import dev.parrtdb.wire.ChangeOp
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.errors.ErrorCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeoutOrNull

data class ChangeFeedStreamOptions(
    val pollIntervalMs: Long = 1_000,
    val backoffBaseMs: Long = 500,
    val backoffMaxMs: Long = 15_000,
)

/** Auto-resuming cursor over the HTTP durable change feed. */
class ChangeFeedIterator internal constructor(
    private val client: RtDbHttpClient,
    since: Long,
    private val table: String?,
    private val limit: Int,
    private val options: ChangeFeedStreamOptions,
) {
    private var cursor = since
    private var logId: String? = null
    private val pending: ArrayDeque<ChangeOp> = ArrayDeque()
    private val stopped = CompletableDeferred<Unit>()
    private var attempt = 0

    val currentCursor: Long get() = cursor
    fun stop() { stopped.complete(Unit) }

    private suspend fun pause(ms: Long) {
        withTimeoutOrNull(ms) { stopped.await() }
    }

    suspend fun next(): ChangeOp? {
        while (!stopped.isCompleted) {
            pending.removeFirstOrNull()?.let { cursor = it.seq; return it }
            val page = try {
                client.changes(cursor, table, limit)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (e is RtDbException && e.code == ErrorCode.CURSOR_EXPIRED) {
                    stop()
                    throw e
                }
                val raw = (options.backoffBaseMs * (1L shl attempt.coerceAtMost(20))).coerceAtMost(options.backoffMaxMs)
                attempt++
                pause((raw * (0.5 + kotlin.random.Random.nextDouble() * 0.5)).toLong())
                continue
            }
            if (logId != null && logId != page.logId) {
                stop()
                throw RtDbException(ErrorCode.INTERNAL, "change feed log reset; resync from since: 0")
            }
            logId = page.logId
            attempt = 0
            pending.addAll(page.ops)
            if (pending.isEmpty()) {
                pause(options.pollIntervalMs)
            }
        }
        return null
    }
}
