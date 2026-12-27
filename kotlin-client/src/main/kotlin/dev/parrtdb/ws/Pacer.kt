package dev.parrtdb.ws

import kotlinx.coroutines.Job
import kotlinx.coroutines.withTimeoutOrNull

/*
 * The server closes a connection that sends more than 200 frames in any 10 s (server/src/ws.rs
 * RATE_LIMIT_MAX). A session counts every frame it sends, replay, call and ping alike, and once a
 * window is full the next call waits.
 */

/** The most frames a session sends in one window before a call waits, kept below the server's 200. */
private const val FRAME_LIMIT = 150

/** The server's 10 s window plus slack for frames that reach it closer together than they were sent. */
internal const val REPLAY_WINDOW_MS = 11_000L

/** The pacing state of one connection. */
internal class Pacer(windowMs: Long) {
    private val windowNanos = windowMs * 1_000_000
    private val ended = Job()
    private val sent = ArrayDeque<Long>()

    /** Counts a frame as it goes out. Heartbeats call only this, so they never wait. */
    @Synchronized
    fun note() {
        val now = System.nanoTime()
        prune(now)
        sent.addLast(now)
    }

    /** The connection is gone: every waiter gives up. */
    fun end() {
        ended.complete()
    }

    /** True when a frame can go out now. */
    fun hasRoom(): Boolean = !ended.isCompleted && waitMs() == null

    /** Waits for room in the window. The caller holds the send gate and counts its frame with [note]. */
    suspend fun awaitRoom() {
        while (true) {
            if (ended.isCompleted) throw WsClosedException(1006, "connection lost before the call was sent")
            val waitMs = waitMs() ?: return
            withTimeoutOrNull(waitMs) { ended.join() }
        }
    }

    /** Null when the window has room, or how long until it does. */
    @Synchronized
    private fun waitMs(): Long? {
        val now = System.nanoTime()
        prune(now)
        if (sent.size < FRAME_LIMIT) return null
        return (sent[sent.size - FRAME_LIMIT] + windowNanos - now) / 1_000_000 + 1
    }

    private fun prune(now: Long) {
        while (sent.isNotEmpty() && now - sent.first() >= windowNanos) sent.removeFirst()
    }
}
