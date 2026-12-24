package dev.parrtdb.ws

import dev.parrtdb.errors.ErrorCode
import dev.parrtdb.errors.RtDbException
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
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonElement

/** One `feedEvents` frame's new ops (already deduplicated, in seq order) with the server's log head. */
data class ChangeFeedBatch(val feedEpoch: String, val ops: List<ChangeOp>, val head: Long)

/** Tunables for [RtDbWsClient]. A connection with no inbound frame for three [heartbeatMs] (at least 500 ms) is redialed. */
data class WsOptions(
    val backoffBaseMs: Long = 500,
    val backoffMaxMs: Long = 15_000,
    val heartbeatMs: Long = 20_000,
    /** Bounds one whole handshake: token fetch, dial and auth reply. */
    val authTimeoutMs: Long = 10_000,
    /**
     * Observes connection-loss and reconnect-failure reasons. A terminal credential rejection
     * arrives here as an [RtDbException] (`UNAUTHORIZED` or `FORBIDDEN`), after which there are no more.
     */
    val onError: ((Throwable) -> Unit)? = null,
    /** Enables conservative local overlays for already-delivered subscriptions. */
    val optimisticUpdates: Boolean = false,
)

internal fun newCorrelationId(): String = UUID.randomUUID().toString().replace("-", "")

internal fun ErrorEnvelope.toException(): RtDbException = RtDbException(ErrorCode.fromWire(code) ?: ErrorCode.INTERNAL, message, retryAfter)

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
    }

    private class Room(val name: String, var state: JsonElement?) {
        val fold = PresenceFold()
        val collectors = LinkedHashSet<Channel<List<PresenceMember>>>()
        var last: List<PresenceMember>? = null
    }

    private class Feed(val id: String, val tables: List<String>, var epoch: String?, var lastSeq: Long?, val batches: Channel<ChangeFeedBatch>)

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val lock = Any()
    private val logger = System.getLogger("dev.parrtdb.ws.RtDbWsClient")
    private var conn: WsSession? = null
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
        val closedMeanwhile =
            synchronized(lock) {
                if (!closed) {
                    conn = c
                    manager = scope.launch { run(c) }
                }
                closed
            }
        if (closedMeanwhile) {
            withContext(NonCancellable) { c.close() }
            error("client is closed")
        }
    }

    /** Closes the connection, ends every subscription flow normally and cancels the manager. */
    suspend fun close() {
        val (c, subList, roomList, waiting) =
            synchronized(lock) {
                if (closed) return
                closed = true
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
        c.send(ClientMessage.Auth(token, db, PROTOCOL_VERSION).toJson().let { WireJson.encode(it) })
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

    private suspend fun run(first: WsSession) {
        var c: WsSession = first
        val base = options.backoffBaseMs
        while (scope.isActive) {
            val hb = scope.launch { heartbeat() }
            val reason = pump(c)
            hb.cancel()
            val waiting =
                synchronized(lock) {
                    if (closed) return
                    conn = null
                    pending.values.toList().also { pending.clear() }
                }
            waiting.forEach { it.completeExceptionally(WsClosedException(1006, "connection lost")) }
            options.onError?.invoke(reason)
            c.close()
            var wait = base
            while (true) {
                delay(wait)
                if (synchronized(lock) { closed }) return
                try {
                    c = establish()
                    val closedMeanwhile = synchronized(lock) { if (!closed) conn = c; closed }
                    if (closedMeanwhile) {
                        withContext(NonCancellable) { c.close() }
                        return
                    }
                    replay(c)
                    break
                } catch (e: CredentialRejected) {
                    failRejected(e)
                    return
                } catch (e: Exception) {
                    currentCoroutineContext().ensureActive()
                    options.onError?.invoke(e)
                    wait = (wait * 2).coerceAtMost(options.backoffMaxMs)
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
                val frame = withTimeoutOrNull(silenceMs) { c.incoming.receiveCatching() }
                    ?: return WsClosedException(1006, "no frame from the server in $silenceMs ms")
                val text = frame.getOrNull() ?: return frame.exceptionOrNull() ?: WsClosedException(1006, "connection closed")
                val msg = try { ServerMessage.fromJson(WireJson.parse(text)) } catch (e: Exception) { continue }
                dispatch(msg)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            return e
        }
    }

    private suspend fun heartbeat() {
        while (true) {
            delay(options.heartbeatMs)
            val c = synchronized(lock) { conn } ?: continue
            c.checkAlive()
            sendBestEffort("ping", ClientMessage.Ping)
        }
    }

    private suspend fun replay(c: WsSession) {
        val (subList, roomList, feedFrames) =
            synchronized(lock) {
                Triple(
                    subs.values.toList(),
                    rooms.values.toList(),
                    feeds.values.map { ClientMessage.FeedSubscribe(it.id, it.lastSeq, it.epoch, it.tables) },
                )
            }
        for (f in feedFrames) sendBestEffort("feedSubscribe", f, c)
        for (s in subList) sendBestEffort("subscribe", ClientMessage.Subscribe(s.id, s.query), c)
        for (r in roomList) sendBestEffort("presence", ClientMessage.Presence(r.name, r.state), c)
    }

    // ---- frame dispatch ------------------------------------------------------------------

    private suspend fun dispatch(msg: ServerMessage) {
        when (msg) {
            is ServerMessage.QueryUpdate -> synchronized(lock) {
                subs[msg.queryId]?.let { sub ->
                    sub.serverLast = msg.result
                    sub.optimisticLast = null
                    sub.overlays.clear()
                    sub.updates.trySend(msg.result)
                }
            }
            is ServerMessage.SubscribeErr -> synchronized(lock) { subs[msg.queryId] }?.updates?.close(msg.error.toException())
            is ServerMessage.MutateOk -> {
                if (options.optimisticUpdates) synchronized(lock) {
                    for (sub in subs.values) sub.overlays.remove(msg.mutId)
                }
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
            is ServerMessage.PresenceSnapshot -> presenceFrame(msg.room) { it.fold.snapshot(msg) }
            is ServerMessage.PresenceDelta -> presenceFrame(msg.room) { it.fold.delta(msg) }
            is ServerMessage.PresenceErr ->
                synchronized(lock) { rooms[msg.room]?.collectors?.toList() }?.forEach { it.close(msg.error.toException()) }
            is ServerMessage.FeedEvents -> feedEvents(msg)
            is ServerMessage.FeedErr -> synchronized(lock) { feeds.remove(msg.feedId) }?.batches?.close(msg.error.toException())
            // ProtocolErr is terminal (the server closes right after it).
            is ServerMessage.AuthOk,
            is ServerMessage.AuthErr,
            is ServerMessage.ProtocolErr,
            ServerMessage.Pong -> Unit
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
                // Confirmation frame of a live-tail subscribe: pin the cursor so a reconnect resumes here.
                if (msg.ops.isEmpty() && f.lastSeq == null) f.lastSeq = msg.head
            }
        }
        // Fully duplicate frames never reach the collector, so release the server's window here.
        ackSeq?.let { s -> sendBestEffort("feedAck", ClientMessage.FeedAck(msg.feedId, s)) }
    }

    private fun reply(corr: String, msg: ServerMessage) {
        synchronized(lock) { pending.remove(corr) }?.complete(msg)
    }

    private suspend fun presenceFrame(name: String, fold: (Room) -> PresenceFold.Outcome) {
        var resync: JsonElement? = null
        var targets: List<Channel<List<PresenceMember>>> = emptyList()
        var members: List<PresenceMember>? = null
        synchronized(lock) {
            val room = rooms[name] ?: return
            when (val o = fold(room)) {
                is PresenceFold.Outcome.Emit -> { room.last = o.members; members = o.members; targets = room.collectors.toList() }
                PresenceFold.Outcome.Drop -> Unit
                PresenceFold.Outcome.Resync -> resync = room.state ?: kotlinx.serialization.json.JsonNull
            }
        }
        members?.let { m -> targets.forEach { it.trySend(m) } }
        if (resync != null) {
            // Re-joining is idempotent server-side and makes the next broadcast a full snapshot.
            val state = if (resync is kotlinx.serialization.json.JsonNull) null else resync
            sendBestEffort("presence", ClientMessage.Presence(name, state))
        }
    }

    // ---- sending -------------------------------------------------------------------------

    private suspend fun send(msg: ClientMessage) {
        val c = synchronized(lock) { conn ?: throw rejected ?: WsClosedException(1006, "not connected") }
        c.send(WireJson.encode(msg.toJson()))
    }

    /**
     * Sends a frame whose failure the caller cannot act on (heartbeat, ack, unsubscribe, replay), so it
     * is logged at debug level instead of surfacing. [session] targets one connection (replay);
     * otherwise the current one is used.
     */
    @Suppress("RETURN_VALUE_NOT_USED")
    private suspend fun sendBestEffort(kind: String, msg: ClientMessage, session: WsSession? = null) {
        runCatching { if (session != null) session.send(WireJson.encode(msg.toJson())) else send(msg) }
            .onFailure { logger.log(System.Logger.Level.DEBUG, "best-effort $kind send failed", it) }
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
     * collection is cancelled. A `subscribeErr` ends the flow with an [RtDbException]. Updates are
     * buffered (64, oldest dropped) so a slow collector never blocks the read loop. Live
     * subscriptions are replayed after a reconnect.
     */
    fun subscribe(query: Query): Flow<JsonElement> =
        flow {
            val id = newCorrelationId()
            val sub = Sub(id, query, Channel(64, BufferOverflow.DROP_OLDEST))
            synchronized(lock) {
                check(!closed) { "client is closed" }
                rejected?.let { throw it }
                subs[id] = sub
            }
            try {
                // A failed send is fine while reconnecting: the replay re-sends the subscribe frame.
                try { send(ClientMessage.Subscribe(id, query)) } catch (e: IOException) { if (synchronized(lock) { closed }) throw e }
                for (v in sub.updates) emit(v)
            } finally {
                synchronized(lock) { subs.remove(id) }
                withContext(NonCancellable) { sendBestEffort("unsubscribe", ClientMessage.Unsubscribe(id)) }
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
            synchronized(lock) {
                check(!closed) { "client is closed" }
                rejected?.let { throw it }
                feeds[id] = feed
            }
            try {
                try {
                    send(ClientMessage.FeedSubscribe(id, since, feedEpoch, feed.tables))
                } catch (e: IOException) {
                    if (synchronized(lock) { closed }) throw e
                }
                for (b in feed.batches) {
                    emit(b)
                    sendBestEffort("feedAck", ClientMessage.FeedAck(id, b.ops.maxOf { it.seq }))
                }
            } finally {
                val live = synchronized(lock) { feeds.remove(id) != null }
                if (live) withContext(NonCancellable) { sendBestEffort("feedUnsubscribe", ClientMessage.FeedUnsubscribe(id)) }
            }
        }

    // ---- mutations, schedules, workflows ------------------------------------------------

    /** Runs a transaction over the socket; correlates `mutateOk` / `mutateErr` by mutId. */
    suspend fun mutate(txn: Transaction, idempotencyKey: String? = null): List<StepResult> {
        val id = newCorrelationId()
        if (options.optimisticUpdates) applyOptimistic(id, txn)
        return try {
            when (val m = request(id, ClientMessage.Mutate(id, txn, idempotencyKey?.takeIf { it.isNotEmpty() }))) {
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
            else -> throw unexpected("listWorkflows")
        }
    }

    private fun unexpected(what: String) = RtDbException(ErrorCode.INTERNAL, "unexpected reply to $what")

    // ---- presence ------------------------------------------------------------------------

    /**
     * Joins [room] with [state] on collect and emits the room's full member list on every change
     * (a snapshot replaces it, a delta is folded in). Leaves the room when the last collector of that
     * room is cancelled. A `presenceErr` ends the flow with an [RtDbException].
     */
    fun presence(room: String, state: JsonElement? = null): Flow<List<PresenceMember>> =
        flow {
            val ch = Channel<List<PresenceMember>>(64, BufferOverflow.DROP_OLDEST)
            var first = false
            var replay: List<PresenceMember>? = null
            synchronized(lock) {
                check(!closed) { "client is closed" }
                rejected?.let { throw it }
                val r = rooms.getOrPut(room) { first = true; Room(room, state) }
                if (first) r.state = state else replay = r.last
                r.collectors += ch
            }
            replay?.let { ch.trySend(it) }
            try {
                // As in subscribe: a failed join send is fine while reconnecting, the replay re-sends it.
                if (first) try { send(ClientMessage.Presence(room, state)) } catch (e: IOException) { if (synchronized(lock) { closed }) throw e }
                for (v in ch) emit(v)
            } finally {
                val lastOut = synchronized(lock) {
                    val r = rooms[room]
                    r?.collectors?.remove(ch)
                    if (r != null && r.collectors.isEmpty()) { rooms.remove(room); true } else false
                }
                if (lastOut) withContext(NonCancellable) { sendBestEffort("leavePresence", ClientMessage.LeavePresence(room)) }
            }
        }

    /** Updates this connection's state in a joined room; [ttlMs] makes it expire server-side. */
    suspend fun setPresenceState(room: String, state: JsonElement, ttlMs: Long? = null) {
        synchronized(lock) { rooms[room]?.state = state }
        send(ClientMessage.PresenceState(room, state, ttlMs))
    }
}
