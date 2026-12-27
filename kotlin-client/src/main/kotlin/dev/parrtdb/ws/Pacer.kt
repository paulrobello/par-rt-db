package dev.parrtdb.ws

import kotlinx.coroutines.Job
import kotlinx.coroutines.withTimeoutOrNull

/*
 * The server closes a connection that sends more than 200 frames in any 10 s (server/src/ws.rs
 * RATE_LIMIT_MAX), and a redial replays every subscription, feed and room. A session therefore paces
 * its frames from the replay until the calls queued behind it have gone out.
 */

/** The most frames a paced session sends in one window, kept below the server's 200. */
private const val FRAME_LIMIT = 150

/** The part of that budget left to heartbeats, which never wait. */
private const val PING_RESERVE = 5

/** The server's 10 s window plus slack for frames that reach it closer together than they were sent. */
internal const val REPLAY_WINDOW_MS = 11_000L

/** The pacing state of one connection; it starts out replaying. */
internal class Pacer(windowMs: Long) {
    private val windowNanos = windowMs * 1_000_000
    private val ended = Job()
    private val sent = ArrayDeque<Long>()
    private var replaying = true

    /** When a replay that sent something finished: the server still counts its frames for a window. */
    private var replayedAt: Long? = null
    private var queued = 0
    private var backlog = false

    /** True while frames count against the window: a sender may then have to wait. */
    @Synchronized
    fun paced(): Boolean = replaying || backlog || replayedAt?.let { System.nanoTime() - it < windowNanos } == true

    @Synchronized
    fun enter() {
        queued++
    }

    @Synchronized
    fun leave() {
        if (--queued == 0) backlog = false
    }

    @Synchronized
    fun replayed() {
        replaying = false
        if (sent.isNotEmpty()) replayedAt = System.nanoTime()
    }

    /** Counts a frame that is sent without waiting. */
    @Synchronized
    fun note() {
        if (!paced()) return
        val now = System.nanoTime()
        prune(now)
        sent.addLast(now)
    }

    /** The connection is gone: every waiter gives up. */
    fun end() {
        ended.complete()
    }

    /** Waits for room in the window and takes it. The caller holds the send gate. */
    suspend fun reserve() {
        while (true) {
            if (ended.isCompleted) throw WsClosedException(1006, "connection lost")
            val waitMs = take() ?: return
            withTimeoutOrNull(waitMs) { ended.join() }
        }
    }

    /** Takes a slot and returns null, or returns how long until one frees up. */
    @Synchronized
    private fun take(): Long? {
        if (!paced()) {
            sent.clear()
            return null
        }
        val now = System.nanoTime()
        prune(now)
        if (sent.size < FRAME_LIMIT - PING_RESERVE) {
            sent.addLast(now)
            return null
        }
        backlog = queued > 0
        return (sent.first() + windowNanos - now) / 1_000_000 + 1
    }

    private fun prune(now: Long) {
        while (sent.isNotEmpty() && now - sent.first() >= windowNanos) sent.removeFirst()
    }
}
