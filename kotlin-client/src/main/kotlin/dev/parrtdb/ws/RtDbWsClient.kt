package dev.parrtdb.ws

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
import dev.parrtdb.errors.badRequest
import dev.parrtdb.transport.JdkTransport
import dev.parrtdb.transport.WsSession
import dev.parrtdb.transport.WsTransport
import dev.parrtdb.wire.ChangeOp
import dev.parrtdb.wire.ClientMessage
import dev.parrtdb.wire.ErrorEnvelope
import dev.parrtdb.wire.PROTOCOL_VERSION
import dev.parrtdb.wire.PresenceMember
import dev.parrtdb.wire.Query
import dev.parrtdb.wire.ScheduleInfo
import dev.parrtdb.wire.ScheduleWhen
import dev.parrtdb.wire.ServerMessage
import dev.parrtdb.wire.StepResult
import dev.parrtdb.wire.Transaction
import dev.parrtdb.wire.WireJson
import dev.parrtdb.wire.WorkflowInfo
import dev.parrtdb.wire.WorkflowSpec
import dev.parrtdb.wire.WorkflowStatus
import java.io.IOException
import java.net.http.HttpClient
import java.util.UUID
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.JsonObject
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonElement

/** One `feedEvents` frame's new ops (already deduplicated, in seq order) with the server's log head. */
data class ChangeFeedBatch(val feedEpoch: String, val ops: List<ChangeOp>, val head: Long)

/**
 * Tunables for [RtDbWsClient]. A connection with no inbound frame for three [heartbeatMs] (at least 500 ms) is redialed.
 * A [heartbeatMs] of 0 disables pings and that silence check.
 */
data class WsOptions(
    val backoffBaseMs: Long = 500,
    val backoffMaxMs: Long = 15_000,
    val heartbeatMs: Long = 20_000,
    /** Bounds one whole handshake: token fetch, dial and auth reply. */
    val authTimeoutMs: Long = 10_000,
    /**
     * Observes connection-loss and reconnect-failure reasons, and `presenceErr` frames for rooms that
     * stay joined. A terminal credential rejection
     * arrives here as an [RtDbException] (`UNAUTHORIZED` or `FORBIDDEN`), after which there are no more.
     */
    val onError: ((Throwable) -> Unit)? = null,
    /** Enables conservative local overlays for already-delivered subscriptions. */
    val optimisticUpdates: Boolean = false,
)

private val TRANSIENT_SUBSCRIBE_ERRORS = setOf(ErrorCode.RATE_LIMITED, ErrorCode.INTERNAL, ErrorCode.OVERLOADED)

internal fun newCorrelationId(): String = UUID.randomUUID().toString().replace("-", "")

internal fun ErrorEnvelope.toException(): RtDbException {
    // A code from a newer server becomes INTERNAL; the message keeps its name.
    val known = ErrorCode.fromWire(code) ?: return RtDbException(ErrorCode.INTERNAL, "$code: $message", retryAfter)
    return RtDbException(known, message, retryAfter)
}

/** Maps `http(s)://host[:port]` to `ws(s)://host[:port]/sync`. */
fun syncUrl(baseUrl: String): String {
    val trimmed = baseUrl.trimEnd('/')
    val ws = if (trimmed.startsWith("https://")) "wss://" + trimmed.removePrefix("https://") else if (trimmed.startsWith("http://")) "ws://" + trimmed.removePrefix("http://") else trimmed
    return "$ws/sync"
}

/** The server's close code for a rejected credential. */
private const val CLOSE_AUTH_FAILED = 4401

/** Heartbeat intervals without an inbound frame after which the connection is dropped. */
private const val SILENT_BEATS = 3

/** Keeps a very short heartbeat from dropping a healthy peer whose round trip outlasts three beats. */
private const val MIN_SILENCE_MS = 500L

/** How often a socket is checked for a silent drop when pings are disabled. */
private const val LIVENESS_POLL_MS = 20_000L

/**
 * The server's inbound frame cap (`MAX_FRAME_BYTES`, 64 KiB). It drops the socket on a larger frame,
 * which a replay would then re-send on every redial, so such a frame is refused here.
 */
private const val MAX_FRAME_BYTES = 64 * 1024

/** Encodes [msg], refusing a frame the server would not accept. */
private fun encode(msg: ClientMessage): String {
    val text = WireJson.encode(msg.toJson())
    val bytes = text.toByteArray().size
    if (bytes > MAX_FRAME_BYTES) throw badRequest("frame too large: $bytes bytes exceeds the limit of $MAX_FRAME_BYTES")
    return text
}

/** How long a session must last before the next loss starts over at the base backoff. */
private val STABLE_UPTIME = 5.seconds

/** A handshake rejection that condemns the credential: no redial can succeed with it. */
private class CredentialRejected(code: ErrorCode, message: String, retryAfter: Double? = null) :
    RtDbException(code, message, retryAfter)

/**
 * The `/sync` WebSocket client. [connect] dials and authenticates; afterwards a manager coroutine
 * keeps the connection alive (ping heartbeat, exponential-backoff reconnect) and replays every live
 * subscription and presence room on each new connection. [tokens] is called on every (re)connect.
 *
 * A redial rejected with `UNAUTHORIZED` or `FORBIDDEN` (or a bare `4401` close) is terminal: the
 * client stops reconnecting, every live flow fails with that [RtDbException], and later flows and
 * requests throw it. Build a new client with a valid credential. Any other `authErr` code is retried
 * with backoff, and so is a redial whose handshake exceeds [WsOptions.authTimeoutMs].
 *
 * A request, subscription or presence state whose frame exceeds the server's 64 KiB cap is refused
 * with `BAD_REQUEST` before it is sent; an oversize auth frame is terminal.
 *
 * The server closes a connection that sends more than 200 frames in 10 s. The client counts every
 * frame it sends, and once 150 went out in the last 11 s further calls wait, in call order, until the
 * window frees; heartbeats never wait. A redial replays its registrations ahead of new calls under the
 * same budget. A waiting call is cancellable, and one still waiting when the connection drops throws a
 * [WsClosedException] without having been sent.
 *
 * Request methods throw [RtDbException] for server errors and [WsClosedException] when the
 * connection is down. They do not time out by themselves: wrap them in `withTimeout` when needed.
 */
class RtDbWsClient(
    private val wsUrl: String,
    private val db: String,
    private val tokens: suspend () -> String,
    private val options: WsOptions = WsOptions(),
    private val transport: WsTransport = JdkTransport(),
) {
    /** JVM convenience: runs over the given `java.net.http` client. */
    constructor(wsUrl: String, db: String, tokens: suspend () -> String, options: WsOptions, http: HttpClient) :
        this(wsUrl, db, tokens, options, JdkTransport(http))

    private class Sub(val id: String, val query: Query, val updates: Channel<JsonElement>) {
        var serverLast: JsonElement? = null
        var optimisticLast: JsonElement? = null
        val overlays = linkedMapOf<String, Transaction>()
        var sentOn: WsSession? = null
        /** A refused subscribe waiting out its backoff, and the refusals in a row. */
        var retry: Job? = null
        var retries = 0
    }

    private class Room(val name: String, var state: JsonElement?) {
        /** When [state] runs out, if it was set with a ttl. */
        var expiresAt: TimeSource.Monotonic.ValueTimeMark? = null
        val fold = PresenceFold()
        val collectors = LinkedHashSet<Channel<List<PresenceMember>>>()
        var last: List<PresenceMember>? = null
        /** The server answered this session's join with a snapshot. */
        var confirmed = false
        var sentOn: WsSession? = null
    }

    private class Feed(val id: String, val tables: List<String>, var epoch: String?, var lastSeq: Long?, val batches: Channel<ChangeFeedBatch>) {
        var sentOn: WsSession? = null
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val lock = Any()
    /** Puts outbound frames in order; a frame's content is decided while it is held. */
    private val gate = Mutex()
    private val logger = System.getLogger("dev.parrtdb.ws.RtDbWsClient")
    private var conn: WsSession? = null
    /** The pacing state of [conn]. */
    private var pacer: Pacer? = null
    /** A field so tests can shorten the pacing window. */
    internal var replayWindowMs = REPLAY_WINDOW_MS
    private var closed = false
    private var rejected: RtDbException? = null
    private var manager: Job? = null
    private val subs = HashMap<String, Sub>()
    private val rooms = HashMap<String, Room>()
    private val feeds = HashMap<String, Feed>()
    private val pending = HashMap<String, CompletableDeferred<ServerMessage>>()

    /** Dials, authenticates and starts the manager. Throws [RtDbException] on authErr and [WsClosedException] when the handshake times out. */
    suspend fun connect() {
        synchronized(lock) { check(!closed) { "client is closed" }; check(manager == null) { "already connected" } }
        val c = establish()
        val replaying = publish(c)
        if (replaying == null) {
            withContext(NonCancellable) { c.close() }
            error("client is closed")
        }
        synchronized(lock) { if (!closed) manager = scope.launch { run(c, replaying) } }
    }

    /**
     * Makes [c] the live connection and starts its replay, which holds the send gate so that calls
     * made meanwhile queue behind it. Returns null when the client has closed.
     */
    private suspend fun publish(c: WsSession): Job? {
        gate.lock()
        val pace =
            synchronized(lock) {
                if (closed) {
                    null
                } else {
                    conn = c
                    Pacer(replayWindowMs).also { pacer = it }
                }
            }
        if (pace == null) {
            gate.unlock()
            return null
        }
        // UNDISPATCHED: the gate is released even if the scope is cancelled before the job is dispatched.
        return scope.launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                replay(c, pace)
            } finally {
                gate.unlock()
            }
        }
    }

    /** Closes the connection, ends every subscription flow normally and cancels the manager. */
    suspend fun close() {
        val (c, subList, roomList, waiting) =
            synchronized(lock) {
                if (closed) return
                closed = true
                pacer?.end()
                val c = conn
                conn = null
                Quad(c, subs.values.toList(), rooms.values.toList(), pending.values.toList())
            }
        val feedList = synchronized(lock) { feeds.values.toList() }
        waiting.forEach { it.completeExceptionally(WsClosedException(1000, "client closed")) }
        subList.forEach { it.updates.close() }
        feedList.forEach { it.batches.close() }
        roomList.forEach { r -> r.collectors.toList().forEach { it.close() } }
        scope.cancel()
        c?.close()
    }

    // ---- connection lifecycle ------------------------------------------------------------

    private data class Quad<A, B, C, D>(val a: A, val b: B, val c: C, val d: D)

    /** One handshake (token, dial, auth) bounded by [WsOptions.authTimeoutMs]; a failed one leaves no socket open. */
    private suspend fun establish(): WsSession {
        var session: WsSession? = null
        try {
            return withTimeoutOrNull(options.authTimeoutMs) {
                val token = tokens()
                val c = transport.connect(wsUrl)
                session = c
                authenticate(c, token)
                c
            } ?: throw WsClosedException(1006, "handshake timed out after ${options.authTimeoutMs} ms")
        } catch (e: Throwable) {
            session?.let { withContext(NonCancellable) { it.close() } }
            if (e !is CancellationException) throw e
            // Only the caller's own cancellation propagates; one raised by tokens() or the transport is a failed handshake.
            currentCoroutineContext().ensureActive()
            throw WsClosedException(1006, "handshake cancelled: ${e.message}", e)
        }
    }

    private suspend fun authenticate(c: WsSession, token: String) {
        val auth =
            try {
                encode(ClientMessage.Auth(token, db, PROTOCOL_VERSION))
            } catch (e: RtDbException) {
                // No redial can deliver it, so treat it as a rejected credential.
                throw CredentialRejected(e.code, "auth ${e.message}")
            }
        c.send(auth)
        val first =
            try {
                c.incoming.receive()
            } catch (e: WsClosedException) {
                if (e.code != CLOSE_AUTH_FAILED) throw e
                throw CredentialRejected(ErrorCode.UNAUTHORIZED, "connection closed during the auth handshake (4401)")
            }
        when (val m = ServerMessage.fromJson(WireJson.parse(first))) {
            is ServerMessage.AuthOk -> return
            is ServerMessage.AuthErr -> {
                val e = m.error.toException()
                if (e.code != ErrorCode.UNAUTHORIZED && e.code != ErrorCode.FORBIDDEN) throw e
                throw CredentialRejected(e.code, e.message, e.retryAfter)
            }
            else -> throw WsClosedException(1002, "unexpected frame before authOk")
        }
    }

    private suspend fun run(first: WsSession, firstReplay: Job) {
        var c: WsSession = first
        var replaying = firstReplay
        val base = options.backoffBaseMs
        var wait = base
        while (scope.isActive) {
            val established = TimeSource.Monotonic.markNow()
            val hb = scope.launch { heartbeat() }
            val reason = pump(c)
            hb.cancel()
            val waiting =
                synchronized(lock) {
                    if (closed) return
                    conn = null
                    pacer?.end()
                    pacer = null
                    // The replay on the next session resubscribes everything.
                    subs.values.forEach { it.retry?.cancel() }
                    pending.values.toList().also { pending.clear() }
                }
            waiting.forEach { it.completeExceptionally(WsClosedException(1006, "connection lost")) }
            options.onError?.invoke(reason)
            c.close()
            replaying.cancelAndJoin()
            // A server that accepts auth and then drops must not be redialed at full speed.
            if (established.elapsedNow() >= STABLE_UPTIME) wait = base
            while (true) {
                delay(wait)
                wait = (wait * 2).coerceAtMost(options.backoffMaxMs)
                if (synchronized(lock) { closed }) return
                try {
                    c = establish()
                    val started = publish(c)
                    if (started == null) {
                        withContext(NonCancellable) { c.close() }
                        return
                    }
                    replaying = started
                    break
                } catch (e: CredentialRejected) {
                    failRejected(e)
                    return
                } catch (e: Exception) {
                    currentCoroutineContext().ensureActive()
                    options.onError?.invoke(e)
                }
            }
        }
    }

    /** Ends every live flow with [e], since no redial will ever serve them. */
    private fun failRejected(e: RtDbException) {
        val (subList, feedList, collectors) =
            synchronized(lock) {
                if (closed) return
                rejected = e
                Triple(subs.values.toList(), feeds.values.toList(), rooms.values.flatMap { it.collectors })
            }
        subList.forEach { it.updates.close(e) }
        feedList.forEach { it.batches.close(e) }
        collectors.forEach { it.close(e) }
        options.onError?.invoke(e)
    }

    /** Reads frames until the socket ends; returns the loss reason. */
    private suspend fun pump(c: WsSession): Throwable {
        val silenceMs = (options.heartbeatMs.coerceAtMost(Long.MAX_VALUE / SILENT_BEATS) * SILENT_BEATS).coerceAtLeast(MIN_SILENCE_MS)
        try {
            while (true) {
                // Every ping is answered, so this much silence means the peer is gone.
                val frame =
                    if (options.heartbeatMs <= 0) c.incoming.receiveCatching()
                    else withTimeoutOrNull(silenceMs) { c.incoming.receiveCatching() }
                        ?: return WsClosedException(1006, "no frame from the server in $silenceMs ms")
                val text = frame.getOrNull() ?: return frame.exceptionOrNull() ?: WsClosedException(1006, "connection closed")
                val msg = try { ServerMessage.fromJson(WireJson.parse(text)) } catch (e: Exception) { undecodable(text); continue }
                dispatch(msg)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            return e
        }
    }

    /**
     * Fails whatever waits on a reply that strict decoding refused (a newer server's error code or
     * field). Unknown types and ids are ignored.
     */
    private suspend fun undecodable(text: String) {
        val frame = runCatching { WireJson.parse(text) as? JsonObject }.getOrNull() ?: return
        fun JsonObject.string(name: String) = (this[name] as? JsonPrimitive)?.takeIf { it.isString }?.content
        val detail = frame["error"] as? JsonObject
        val message =
            if (detail != null) "${detail.string("code")}: ${detail.string("message")}"
            else "the reply could not be decoded; the call may have been applied"
        val error = ErrorEnvelope(ErrorCode.INTERNAL.name, message)
        when (frame.string("type")) {
            "mutateOk", "mutateErr" -> frame.string("mutId")?.let { dispatch(ServerMessage.MutateErr(it, error)) }
            "scheduleOk", "scheduleErr", "scheduleAck", "listSchedulesOk" ->
                frame.string("scheduleId")?.let { dispatch(ServerMessage.ScheduleErr(it, error)) }
            "startWorkflowOk", "startWorkflowErr", "workflowAck", "listWorkflowsOk" ->
                frame.string("workflowId")?.let { dispatch(ServerMessage.StartWorkflowErr(it, error)) }
            "feedErr" -> frame.string("feedId")?.let { dispatch(ServerMessage.FeedErr(it, error)) }
            // Dispatched as a SubscribeErr this would be retried.
            "subscribeErr" ->
                frame.string("queryId")?.let { id -> synchronized(lock) { subs[id] }?.updates?.close(error.toException()) }
        }
    }

    private suspend fun heartbeat() {
        // With pings disabled the socket is still polled: that sends nothing.
        val pings = options.heartbeatMs > 0
        while (true) {
            delay(if (pings) options.heartbeatMs else LIVENESS_POLL_MS)
            val (c, pace) = synchronized(lock) { conn to pacer }
            if (c == null) continue
            c.checkAlive()
            if (pings) {
                pace?.note()
                runCatching { c.send(encode(ClientMessage.Ping)) }
                    .onFailure { logger.log(System.Logger.Level.DEBUG, "best-effort ping send failed", it) }
            }
        }
    }

    /** Re-sends every live registration, paced. A failed write closes the connection. */
    private suspend fun replay(c: WsSession, pace: Pacer) {
        val (subList, roomList, feedList) =
            synchronized(lock) { Triple(subs.values.toList(), rooms.values.toList(), feeds.values.toList()) }
        // Each entry is checked again when its frame goes out: it may have closed since the lists were taken.
        suspend fun write(build: () -> ClientMessage?) {
            pace.awaitRoom()
            val msg = synchronized(lock) { build() } ?: return
            pace.note()
            c.send(encode(msg))
        }
        try {
            for (f in feedList) {
                try {
                    write { feedFrame(f, c) }
                } catch (e: RtDbException) {
                    // A cursor can push the frame over the server's cap; no redial could deliver it.
                    synchronized(lock) { feeds.remove(f.id) }?.batches?.close(e)
                }
            }
            for (s in subList) write { subscribeFrame(s, c) }
            for (r in roomList) {
                var owed = false
                write { joinFrame(r, c).also { owed = it != null && r.expiresAt != null } }
                if (owed) write { ttlFrame(r) }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.log(System.Logger.Level.DEBUG, "replay send failed", e)
            c.close()
        }
    }

    // ---- frame dispatch ------------------------------------------------------------------

    private suspend fun dispatch(msg: ServerMessage) {
        when (msg) {
            is ServerMessage.QueryUpdate -> synchronized(lock) {
                subs[msg.queryId]?.let { sub ->
                    sub.retries = 0
                    sub.serverLast = msg.result
                    sub.optimisticLast = null
                    sub.overlays.clear()
                    sub.updates.trySend(msg.result)
                }
            }
            is ServerMessage.SubscribeErr -> subscribeError(msg.queryId, msg.error)
            is ServerMessage.MutateOk -> {
                // The server pushes before it replies, so an overlay that no
                // queryUpdate cleared will never be reconciled.
                if (options.optimisticUpdates) rollbackOptimistic(msg.mutId)
                reply(msg.mutId, msg)
            }
            is ServerMessage.MutateErr -> reply(msg.mutId, msg)
            is ServerMessage.ScheduleOk -> reply(msg.scheduleId, msg)
            is ServerMessage.ScheduleErr -> reply(msg.scheduleId, msg)
            is ServerMessage.ScheduleAck -> reply(msg.scheduleId, msg)
            is ServerMessage.ListSchedulesOk -> reply(msg.scheduleId, msg)
            is ServerMessage.StartWorkflowOk -> reply(msg.workflowId, msg)
            is ServerMessage.StartWorkflowErr -> reply(msg.workflowId, msg)
            is ServerMessage.WorkflowAck -> reply(msg.workflowId, msg)
            is ServerMessage.ListWorkflowsOk -> reply(msg.workflowId, msg)
            is ServerMessage.PresenceSnapshot -> presenceFrame(msg.room) { it.confirmed = true; it.fold.snapshot(msg) }
            is ServerMessage.PresenceDelta -> presenceFrame(msg.room) { it.fold.delta(msg) }
            is ServerMessage.PresenceErr -> presenceError(msg)
            is ServerMessage.FeedEvents -> feedEvents(msg)
            is ServerMessage.FeedErr -> synchronized(lock) { feeds.remove(msg.feedId) }?.batches?.close(msg.error.toException())
            // ProtocolErr is terminal (the server closes right after it).
            is ServerMessage.AuthOk,
            is ServerMessage.AuthErr,
            is ServerMessage.ProtocolErr,
            ServerMessage.Pong -> Unit
        }
    }

    /**
     * A transient refusal keeps the registration and re-sends the subscribe on the same session after
     * the reconnect backoff (a subscribe is a read, so repeating it is safe). Any other code ends the
     * flow.
     */
    private fun subscribeError(id: String, error: ErrorEnvelope) {
        synchronized(lock) {
            val sub = subs[id] ?: return
            // The raw code: an unknown one reads as INTERNAL once converted, and must stay terminal.
            if (ErrorCode.fromWire(error.code) !in TRANSIENT_SUBSCRIBE_ERRORS) {
                sub.updates.close(error.toException())
                return
            }
            val c = conn ?: return
            var wait = options.backoffBaseMs
            repeat(sub.retries) { wait = (wait * 2).coerceAtMost(options.backoffMaxMs) }
            sub.retries++
            sub.retry?.cancel()
            sub.retry =
                scope.launch {
                    delay(wait / 2 + Random.nextLong(wait / 2 + 1))
                    runCatching {
                        transmit { s ->
                            if (s !== c) return@transmit null
                            sub.sentOn = null
                            subscribeFrame(sub, s)
                        }
                    }.onFailure { logger.log(System.Logger.Level.DEBUG, "subscribe retry failed", it) }
                }
        }
    }

    private suspend fun feedEvents(msg: ServerMessage.FeedEvents) {
        var ackSeq: Long? = null
        synchronized(lock) {
            val f = feeds[msg.feedId] ?: return
            if (f.epoch != msg.feedEpoch) {
                // A different epoch is a different log: its seqs are not comparable with the old cursor.
                f.epoch = msg.feedEpoch
                f.lastSeq = null
            }
            val floor = f.lastSeq
            val fresh = if (floor == null) msg.ops else msg.ops.filter { it.seq > floor }
            if (fresh.isNotEmpty()) {
                f.lastSeq = fresh.maxOf { it.seq }
                f.batches.trySend(ChangeFeedBatch(msg.feedEpoch, fresh, msg.head))
            } else {
                if (msg.ops.isNotEmpty()) ackSeq = msg.ops.maxOf { it.seq }
                // An empty frame: nothing up to head is for this feed, so a reconnect may resume there.
                if (msg.ops.isEmpty()) f.lastSeq = maxOf(f.lastSeq ?: msg.head, msg.head)
            }
        }
        // Fully duplicate frames never reach the collector, so release the server's window here.
        ackSeq?.let { s -> sendLater("feedAck") { ClientMessage.FeedAck(msg.feedId, s) } }
    }

    private fun reply(corr: String, msg: ServerMessage) {
        synchronized(lock) { pending.remove(corr) }?.complete(msg)
    }

    /**
     * Before the first member list the error may answer the join or an update sent behind it: the
     * room's flows end, and a leave covers a join the server did accept. Afterwards the membership
     * stands: the error is reported and the member list kept.
     */
    private suspend fun presenceError(msg: ServerMessage.PresenceErr) {
        val e = msg.error.toException()
        val ended = ArrayList<Pair<String, List<Channel<List<PresenceMember>>>>>()
        var reported = 0
        synchronized(lock) {
            for (name in presenceErrRooms(msg.room, e)) {
                val room = rooms[name] ?: continue
                if (room.confirmed) {
                    reported++
                } else {
                    ended += name to room.collectors.toList()
                    rooms.remove(name)
                }
            }
        }
        for ((name, collectors) in ended) {
            collectors.forEach { it.close(e) }
            sendLater("leavePresence") { if (name in rooms) null else ClientMessage.LeavePresence(name) }
        }
        repeat(reported) {
            runCatching { options.onError?.invoke(e) }
                .onFailure { logger.log(System.Logger.Level.DEBUG, "onError failed", it) }
        }
    }

    /**
     * The rooms a `presenceErr` that echoes [echoed] answers. The server cuts an oversize room name to
     * its cap, so a join refused for its name is echoed under a shorter one. A frame for a room that is
     * not joined, or a name refusal for one that is, answers every joined room without a snapshot on
     * this session whose name is longer and starts with the echo; with none, it answers the room it
     * names. Every other frame answers only that room. Called under the state lock.
     */
    private fun presenceErrRooms(echoed: String, e: RtDbException): List<String> {
        val named = echoed in rooms
        val nameRefusal = e.code == ErrorCode.BAD_REQUEST && e.message == "invalid room name"
        if (echoed.isNotEmpty() && (!named || nameRefusal)) {
            val longer =
                rooms.keys.filter { name ->
                    rooms[name]?.confirmed == false && name.length > echoed.length && name.startsWith(echoed)
                }
            if (longer.isNotEmpty()) return longer
        }
        return if (named) listOf(echoed) else emptyList()
    }

    private suspend fun presenceFrame(name: String, fold: (Room) -> PresenceFold.Outcome) {
        var resync = false
        var targets: List<Channel<List<PresenceMember>>> = emptyList()
        var members: List<PresenceMember>? = null
        synchronized(lock) {
            val room = rooms[name] ?: return
            when (val o = fold(room)) {
                is PresenceFold.Outcome.Emit -> { room.last = o.members; members = o.members; targets = room.collectors.toList() }
                PresenceFold.Outcome.Drop -> Unit
                PresenceFold.Outcome.Resync -> resync = true
            }
        }
        members?.let { m -> targets.forEach { it.trySend(m) } }
        if (resync) {
            // Re-joining is idempotent server-side and makes the next broadcast a full snapshot.
            var owed = false
            sendLater("presence", then = { if (owed) rooms[name]?.let(::ttlFrame) else null }) {
                rooms[name]?.let { r -> join(r).also { owed = r.expiresAt != null } }
            }
        }
    }

    // ---- sending -------------------------------------------------------------------------

    private suspend fun send(msg: ClientMessage) = transmit { msg }

    // Each returns null when the entry has gone or its frame already went out on [c]: a flow's own
    // send and the replay can both cover it. All run under the state lock.
    private fun subscribeFrame(s: Sub, c: WsSession): ClientMessage? {
        if (subs[s.id] !== s || s.sentOn === c) return null
        s.sentOn = c
        return ClientMessage.Subscribe(s.id, s.query)
    }

    private fun feedFrame(f: Feed, c: WsSession): ClientMessage? {
        if (feeds[f.id] !== f || f.sentOn === c) return null
        f.sentOn = c
        return ClientMessage.FeedSubscribe(f.id, f.lastSeq, f.epoch, f.tables)
    }

    private fun joinFrame(r: Room, c: WsSession): ClientMessage? {
        if (rooms[r.name] !== r || r.sentOn === c) return null
        r.sentOn = c
        r.confirmed = false
        return join(r)
    }

    // A join frame carries no ttl, so a cached state that has one is joined as null and set again:
    // losing the second frame leaves null, not a stuck state.
    private fun join(r: Room): ClientMessage {
        val expires = r.expiresAt ?: return ClientMessage.Presence(r.name, r.state)
        if (expires.hasPassedNow()) {
            r.state = null
            r.expiresAt = null
        }
        return ClientMessage.Presence(r.name, null)
    }

    /** What follows a join: the cached state with the time it has left. */
    private fun ttlFrame(r: Room): ClientMessage? {
        if (rooms[r.name] !== r) return null
        val left = -(r.expiresAt ?: return null).elapsedNow()
        val state = r.state ?: return null
        if (!left.isPositive()) return null
        return ClientMessage.PresenceState(r.name, state, left.inWholeMilliseconds.coerceAtLeast(1))
    }

    /**
     * Sends the frame [build] returns, in call order; null sends nothing. [build] runs under the send
     * gate and the state lock, so it can drop a frame the state no longer calls for.
     */
    private suspend fun transmit(build: (WsSession) -> ClientMessage?) {
        val (c, pace) =
            synchronized(lock) {
                val c = conn ?: throw rejected ?: WsClosedException(1006, "not connected")
                c to pacer!!
            }
        gate.withLock { write(c, pace, build) }
    }

    /** Waits for room, then sends what [build] returns. The caller holds the send gate. */
    private suspend fun write(c: WsSession, pace: Pacer, build: (WsSession) -> ClientMessage?) {
        try {
            pace.awaitRoom()
        } catch (e: WsClosedException) {
            // close() ends its flows itself; a queued frame is simply dropped.
            if (synchronized(lock) { closed }) return
            throw e
        }
        val msg = synchronized(lock) { build(c) } ?: return
        pace.note()
        c.send(encode(msg))
    }

    /**
     * Sends a frame nothing waits on (unsubscribe, leave, ack, resync) without holding the caller,
     * which may be the reader: it goes out at once when nothing is queued and the window has room, and
     * otherwise follows the queue. Its builder re-checks the state, so sending it late is safe.
     */
    private suspend fun sendLater(
        kind: String,
        then: ((WsSession) -> ClientMessage?)? = null,
        build: (WsSession) -> ClientMessage?,
    ) {
        fun failed(e: Throwable) = logger.log(System.Logger.Level.DEBUG, "best-effort $kind send failed", e)
        val (c, pace) = synchronized(lock) { conn to pacer }
        if (c == null || pace == null) return
        var sent = false
        if (gate.tryLock()) {
            try {
                if (pace.hasRoom()) {
                    // Not through write(): a ping may fill the window meanwhile, and this must not wait.
                    runCatching {
                        synchronized(lock) { build(c) }?.let {
                            pace.note()
                            c.send(encode(it))
                        }
                    }.onFailure(::failed)
                    sent = true
                }
            } finally {
                gate.unlock()
            }
        }
        if (sent) {
            then?.let { sendLater(kind, build = it) }
            return
        }
        // One coroutine for both, so that [then] stays behind [build].
        scope.launch {
            runCatching {
                transmit(build)
                then?.let { transmit(it) }
            }.onFailure(::failed)
        }
    }

    private suspend fun request(corr: String, frame: ClientMessage): ServerMessage {
        val d = CompletableDeferred<ServerMessage>()
        synchronized(lock) { pending[corr] = d }
        try {
            send(frame)
            return d.await()
        } finally {
            synchronized(lock) { pending.remove(corr) }
        }
    }

    // ---- subscriptions -------------------------------------------------------------------

    /**
     * Subscribes on collect and emits each `queryUpdate` result; the subscription is unsubscribed when
     * collection is cancelled. A `subscribeErr` with `RATE_LIMITED`, `INTERNAL` or `OVERLOADED` is
     * retried with the reconnect backoff; any other code ends the flow with an [RtDbException]. Updates are
     * buffered (64, oldest dropped) so a slow collector never blocks the read loop. Live
     * subscriptions are replayed after a reconnect.
     */
    fun subscribe(query: Query): Flow<JsonElement> =
        flow {
            val id = newCorrelationId()
            encode(ClientMessage.Subscribe(id, query))
            val sub = Sub(id, query, Channel(64, BufferOverflow.DROP_OLDEST))
            synchronized(lock) {
                check(!closed) { "client is closed" }
                rejected?.let { throw it }
                subs[id] = sub
            }
            try {
                // A failed send is fine while reconnecting: the replay re-sends the subscribe frame.
                try { transmit { subscribeFrame(sub, it) } } catch (e: IOException) { if (synchronized(lock) { closed }) throw e }
                for (v in sub.updates) emit(v)
            } finally {
                synchronized(lock) { subs.remove(id)?.retry?.cancel() }
                withContext(NonCancellable) { sendLater("unsubscribe") { ClientMessage.Unsubscribe(id) } }
            }
        }

    // ---- change feed ---------------------------------------------------------------------

    /**
     * Streams the durable change feed on collect (`feedSubscribe`). [since] = null starts at the
     * current head, otherwise ops with `seq > since` are streamed; [feedEpoch] (the HTTP feed's
     * `logId`) guards the resume. The client remembers the last delivered `(feedEpoch, seq)`, resumes
     * from it on every reconnect, drops already-seen ops and acks each emitted batch. A `feedErr`
     * ends the flow with an [RtDbException] (`CURSOR_EXPIRED` means: resync over the HTTP changes path)
     * and is never retried. Cancelling collection sends `feedUnsubscribe`. Delivery is at-least-once
     * across epochs; dedupe key is `(feedEpoch, seq)`.
     */
    fun watchChanges(tables: List<String> = emptyList(), since: Long? = null, feedEpoch: String? = null): Flow<ChangeFeedBatch> =
        flow {
            val id = newCorrelationId()
            val feed = Feed(id, tables.toList(), feedEpoch, since, Channel(Channel.UNLIMITED))
            encode(ClientMessage.FeedSubscribe(id, since, feedEpoch, feed.tables))
            synchronized(lock) {
                check(!closed) { "client is closed" }
                rejected?.let { throw it }
                feeds[id] = feed
            }
            try {
                try {
                    transmit { feedFrame(feed, it) }
                } catch (e: IOException) {
                    if (synchronized(lock) { closed }) throw e
                }
                for (b in feed.batches) {
                    emit(b)
                    sendLater("feedAck") { ClientMessage.FeedAck(id, b.ops.maxOf { it.seq }) }
                }
            } finally {
                val live = synchronized(lock) { feeds.remove(id) != null }
                if (live) withContext(NonCancellable) { sendLater("feedUnsubscribe") { ClientMessage.FeedUnsubscribe(id) } }
            }
        }

    // ---- mutations, schedules, workflows ------------------------------------------------

    /** Runs a transaction over the socket; correlates `mutateOk` / `mutateErr` by mutId. */
    suspend fun mutate(txn: Transaction, idempotencyKey: String? = null): List<StepResult> {
        val id = newCorrelationId()
        val frame = ClientMessage.Mutate(id, txn, idempotencyKey?.takeIf { it.isNotEmpty() })
        encode(frame)
        if (options.optimisticUpdates) applyOptimistic(id, txn)
        return try {
            when (val m = request(id, frame)) {
                is ServerMessage.MutateOk -> m.results.map { StepResult.fromJson(it) }
                is ServerMessage.MutateErr -> throw m.error.toException()
                else -> throw unexpected("mutate")
            }
        } catch (e: Throwable) {
            if (options.optimisticUpdates) rollbackOptimistic(id)
            throw e
        }
    }

    private fun applyOptimistic(mutId: String, txn: Transaction) = synchronized(lock) {
        for (sub in subs.values) {
            val base = sub.optimisticLast ?: sub.serverLast ?: continue
            val projection = projectOptimisticUpdate(sub.query, base, txn)
            if (projection.overlaid && projection.value != null) {
                sub.overlays[mutId] = txn
                sub.optimisticLast = projection.value
                sub.updates.trySend(projection.value)
            }
        }
    }

    private fun rollbackOptimistic(mutId: String) = synchronized(lock) {
        for (sub in subs.values) {
            if (sub.overlays.remove(mutId) == null) continue
            var value = sub.serverLast ?: continue
            for (txn in sub.overlays.values) {
                val projection = projectOptimisticUpdate(sub.query, value, txn)
                if (projection.overlaid && projection.value != null) value = projection.value
            }
            sub.optimisticLast = value.takeUnless { it == sub.serverLast }
            sub.updates.trySend(value)
        }
    }

    /** Creates a scheduled job and returns its id. */
    suspend fun schedule(whenSpec: ScheduleWhen, txn: Transaction, external: Boolean = false): String {
        val id = newCorrelationId()
        return when (val m = request(id, ClientMessage.Schedule(id, whenSpec, txn, if (external) true else null))) {
            is ServerMessage.ScheduleOk -> m.id
            is ServerMessage.ScheduleErr -> throw m.error.toException()
            else -> throw unexpected("schedule")
        }
    }

    suspend fun listSchedules(): List<ScheduleInfo> {
        val id = newCorrelationId()
        return when (val m = request(id, ClientMessage.ListSchedules(id))) {
            is ServerMessage.ListSchedulesOk -> m.schedules
            is ServerMessage.ScheduleErr -> throw m.error.toException()
            else -> throw unexpected("listSchedules")
        }
    }

    /** Cancels a job; false = unknown or already terminal. */
    suspend fun cancelSchedule(scheduleId: String): Boolean = scheduleAck { ClientMessage.CancelSchedule(it, scheduleId) }

    suspend fun pauseSchedule(scheduleId: String): Boolean = scheduleAck { ClientMessage.PauseSchedule(it, scheduleId) }

    suspend fun resumeSchedule(scheduleId: String): Boolean = scheduleAck { ClientMessage.ResumeSchedule(it, scheduleId) }

    private suspend fun scheduleAck(build: (String) -> ClientMessage): Boolean {
        val corr = newCorrelationId()
        return when (val m = request(corr, build(corr))) {
            is ServerMessage.ScheduleAck -> m.error?.let { throw it.toException() } ?: m.ok
            is ServerMessage.ScheduleErr -> throw m.error.toException()
            else -> throw unexpected("schedule ack")
        }
    }

    /** Starts a workflow run and returns its id. */
    suspend fun startWorkflow(spec: WorkflowSpec): String {
        val corr = newCorrelationId()
        return when (val m = request(corr, ClientMessage.StartWorkflow(corr, spec))) {
            is ServerMessage.StartWorkflowOk -> m.info.id
            is ServerMessage.StartWorkflowErr -> throw m.error.toException()
            else -> throw unexpected("startWorkflow")
        }
    }

    suspend fun cancelWorkflow(id: String): Boolean = workflowAck { ClientMessage.CancelWorkflow(it, id) }

    /** Delivers a named signal to a waiting run; false = not delivered. */
    suspend fun signalWorkflow(id: String, name: String, payload: JsonElement? = null): Boolean =
        workflowAck { ClientMessage.SignalWorkflow(it, id, name, payload) }

    private suspend fun workflowAck(build: (String) -> ClientMessage): Boolean {
        val corr = newCorrelationId()
        return when (val m = request(corr, build(corr))) {
            is ServerMessage.WorkflowAck -> m.error?.let { throw it.toException() } ?: m.ok
            is ServerMessage.StartWorkflowErr -> throw m.error.toException()
            else -> throw unexpected("workflow ack")
        }
    }

    suspend fun listWorkflows(status: WorkflowStatus? = null): List<WorkflowInfo> {
        val corr = newCorrelationId()
        return when (val m = request(corr, ClientMessage.ListWorkflows(corr, status))) {
            is ServerMessage.ListWorkflowsOk -> m.workflows
            is ServerMessage.StartWorkflowErr -> throw m.error.toException()
            else -> throw unexpected("listWorkflows")
        }
    }

    private fun unexpected(what: String) = RtDbException(ErrorCode.INTERNAL, "unexpected reply to $what")

    // ---- presence ------------------------------------------------------------------------

    /**
     * Joins [room] with [state] on collect and emits the room's full member list on every change
     * (a snapshot replaces it, a delta is folded in). Leaves the room when the last collector of that
     * room is cancelled. A `presenceErr` before the first member list ends the flow with an
     * [RtDbException] and leaves the room, since the join itself may have been accepted; a later one, such as a rate-limited update, goes to
     * [WsOptions.onError] and the room stays joined. The server cuts the room name an error echoes
     * to its cap, so a join refused for an oversize name is reported on this room, by its start.
     */
    fun presence(room: String, state: JsonElement? = null): Flow<List<PresenceMember>> =
        flow {
            val ch = Channel<List<PresenceMember>>(64, BufferOverflow.DROP_OLDEST)
            var first = false
            var replay: List<PresenceMember>? = null
            val joined: Room
            encode(ClientMessage.Presence(room, state))
            synchronized(lock) {
                check(!closed) { "client is closed" }
                rejected?.let { throw it }
                val r = rooms.getOrPut(room) { first = true; Room(room, state) }
                if (first) r.state = state else replay = r.last
                r.collectors += ch
                joined = r
            }
            replay?.let { ch.trySend(it) }
            try {
                // As in subscribe: a failed join send is fine while reconnecting, the replay re-sends it.
                if (first) try {
                    // Only a join built from a state with a ttl owes a second frame.
                    var owed = false
                    transmit { c -> joinFrame(joined, c).also { owed = it != null && joined.expiresAt != null } }
                    if (owed) transmit { ttlFrame(joined) }
                } catch (e: IOException) { if (synchronized(lock) { closed }) throw e }
                for (v in ch) emit(v)
            } finally {
                val lastOut = synchronized(lock) {
                    // A refused join removes its room, and a newer one may have taken the name.
                    val r = rooms[room]?.takeIf { it === joined }
                    r?.collectors?.remove(ch)
                    if (r != null && r.collectors.isEmpty()) { rooms.remove(room); true } else false
                }
                // Another collector may rejoin before the leave is sent, and the leave must not follow its join.
                withContext(NonCancellable) {
                    if (lastOut) {
                        sendLater("leavePresence") { if (room in rooms) null else ClientMessage.LeavePresence(room) }
                    } else {
                        // This collector may have been the one still waiting to send the room's join.
                        var owed = false
                        sendLater("presence", then = { if (owed) ttlFrame(joined) else null }) { c ->
                            joinFrame(joined, c).also { owed = it != null && joined.expiresAt != null }
                        }
                    }
                }
            }
        }

    /**
     * Updates this connection's state in a joined room; [ttlMs] makes it expire server-side. A ttl
     * that is not positive is refused before anything is cached or sent, as the server refuses it on
     * every call: the error goes to [WsOptions.onError] and the cached state and its expiry stay as
     * they were.
     */
    suspend fun setPresenceState(room: String, state: JsonElement, ttlMs: Long? = null) {
        if (ttlMs != null && ttlMs <= 0) {
            runCatching { options.onError?.invoke(badRequest("ttl must be positive")) }
                .onFailure { logger.log(System.Logger.Level.DEBUG, "onError failed", it) }
            return
        }
        encode(ClientMessage.PresenceState(room, state, ttlMs))
        synchronized(lock) {
            rooms[room]?.let {
                it.state = state
                it.expiresAt = ttlMs?.let { ms -> TimeSource.Monotonic.markNow() + ms.milliseconds }
            }
        }
        send(ClientMessage.PresenceState(room, state, ttlMs))
    }
}
