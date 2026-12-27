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
    since: Long?,
    private val table: String?,
    private val limit: Int,
    private val options: ChangeFeedStreamOptions,
) {
    private var cursor = since
    /** The `since` of the next request; null omits it. */
    private var resume = since
    private var logId: String? = null
    private val pending: ArrayDeque<ChangeOp> = ArrayDeque()
    private val stopped = CompletableDeferred<Unit>()
    private var attempt = 0

    /** The seq to resume after; 0 until a feed started without a cursor has read a page. */
    val currentCursor: Long get() = cursor ?: 0
    fun stop() { stopped.complete(Unit) }

    private suspend fun pause(ms: Long) {
        withTimeoutOrNull(ms) { stopped.await() }
    }

    suspend fun next(): ChangeOp? {
        while (!stopped.isCompleted) {
            pending.removeFirstOrNull()?.let { cursor = it.seq; return it }
            val page = try {
                client.changes(resume, table, limit)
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
                throw RtDbException(ErrorCode.INTERNAL, "change feed log reset; re-read your data and start a new feed without since")
            }
            logId = page.logId
            attempt = 0
            resume = page.nextSeq
            pending.addAll(page.ops)
            if (pending.isEmpty()) {
                cursor = page.nextSeq
                pause(options.pollIntervalMs)
            }
        }
        return null
    }
}
