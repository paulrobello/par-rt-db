"""Reactive WebSocket client for par-rt-db (the ``[ws]`` extra).

Async client over the ``/sync`` endpoint: one multiplexed connection, live
subscriptions (``async for value in client.subscribe(query)``), at-most-once
mutations, and schedule ops. Mirrors ``ts-client/src/client.ts`` and
``rust-client/src/ws.rs``. ``websockets`` is imported lazily inside the default
``connect`` factory so this module imports without the ``[ws]`` extra installed.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import functools
import json
import logging
import random as _random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal, NoReturn, Protocol, overload

from pydantic import TypeAdapter, ValidationError

from .errors import ErrorCode, RtDbError
from .mutation import StepResult, Transaction
from .optimistic import project as _project_optimistic
from .query import _dump_query, _terminal_of, parse_result
from .wire import (
    AuthedUser,
    ChangeOp,
    PresenceMember,
    ScheduleInfo,
    ScheduleWhen,
    ServerMessage,
    WorkflowInfo,
    WorkflowSpec,
    WorkflowStatus,
    _ClientCancelSchedule,
    _ClientCancelWorkflow,
    _ClientFeedAck,
    _ClientFeedSubscribe,
    _ClientFeedUnsubscribe,
    _ClientLeavePresence,
    _ClientListSchedules,
    _ClientListWorkflows,
    _ClientMutate,
    _ClientPauseSchedule,
    _ClientPresence,
    _ClientPresenceState,
    _ClientResumeSchedule,
    _ClientSchedule,
    _ClientSignalWorkflow,
    _ClientStartWorkflow,
)

_logger = logging.getLogger(__name__)


def _sync_url(url: str) -> str:
    """Flip http(s)→ws(s), strip trailing slashes, append ``/sync``."""
    u = url.strip()
    if u.startswith("https://"):
        u = "wss://" + u[len("https://") :]
    elif u.startswith("http://"):
        u = "ws://" + u[len("http://") :]
    return u.rstrip("/") + "/sync"


def _canonical_key(query_dict: dict[str, Any]) -> str:
    """Stable dedup key for a query's wire dict (order-independent)."""
    return json.dumps(query_dict, sort_keys=True, separators=(",", ":"))


def _backoff_delay(attempt: int, base: float, max_delay: float, rand: float) -> float:
    """Jittered exponential backoff: ``min(max, base * 2**attempt) * (0.5 + rand*0.5)``."""
    raw = min(max_delay, base * (2**attempt))
    return raw * (0.5 + rand * 0.5)


def _check_frame_size(frame: str) -> None:
    """Refuse a frame the server would not accept, before it is registered or
    queued: a queued copy would be resent on every reconnect."""
    size = len(frame.encode())
    if size > _MAX_FRAME_BYTES:
        raise RtDbError(
            ErrorCode.BAD_REQUEST,
            f"frame too large: {size} bytes exceeds the limit of {_MAX_FRAME_BYTES}",
        )


# --- Connection core: driver, handshake, reconnect, heartbeat -----------------

_SERVER = TypeAdapter[Any](ServerMessage)
_STEP_RESULT_ADAPTER = TypeAdapter(StepResult)

_AUTH_FAILED_CODE = 4401
#: The ``authErr`` codes that condemn the credential (the server's 4401 set).
_CREDENTIAL_CODES = (ErrorCode.UNAUTHORIZED, ErrorCode.FORBIDDEN)
#: The server closes a connection that sends a larger text frame.
_MAX_FRAME_BYTES = 64 * 1024
_AUTH_DEADLINE = 15.0
#: How long a session must last for the reconnect backoff to restart.
_STABLE_SESSION = 5.0
#: Frames sent per window while replaying a session. The server closes a
#: connection that sends more than 200 frames in any rolling 10 s.
_REPLAY_BURST = 150
#: The server's 10 s, plus slack for frames that bunch up in transit.
_REPLAY_WINDOW = 11.0


class ConnectionState(StrEnum):
    """Driver connection state machine: ``IDLE`` → ``CONNECTING`` → ``CONNECTED``
    (or ``RECONNECTING`` on a drop) → ``CLOSED``."""

    IDLE = "idle"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    CLOSED = "closed"


@dataclass
class ClientStatus:
    """Snapshot of the driver state returned by :meth:`RtDbClient.status`."""

    state: ConnectionState
    user: AuthedUser | None = None


class Connection(Protocol):
    """The socket surface the driver depends on. ``FakeConn`` in tests; ``_RealConn`` in prod."""

    async def send(self, data: str) -> None: ...
    async def recv(self) -> str: ...
    async def close(self, code: int = 1000, reason: str = "") -> None: ...


# The field that correlates each reply frame with what waits on it.
_REPLY_ID = {
    "mutateOk": "mutId",
    "mutateErr": "mutId",
    "scheduleOk": "scheduleId",
    "scheduleErr": "scheduleId",
    "scheduleAck": "scheduleId",
    "listSchedulesOk": "scheduleId",
    "startWorkflowOk": "workflowId",
    "startWorkflowErr": "workflowId",
    "workflowAck": "workflowId",
    "listWorkflowsOk": "workflowId",
    "subscribeErr": "queryId",
    "feedErr": "feedId",
}


def _wire_error(envelope: Any) -> RtDbError:
    """An error frame's envelope as an exception. A code from a newer server
    becomes ``INTERNAL`` with the raw code kept in the message."""
    body = envelope.model_dump(by_alias=True)
    if body["code"] not in ErrorCode:
        body["message"] = f"{body['code']}: {body['message']}"
    return RtDbError.from_envelope(body)


class _PeerClosed(Exception):
    """Translated socket-close: carries the peer's close code."""

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"peer closed: {code} {reason}")
        self.code = code
        self.reason = reason


@dataclass
class _Sub:
    """Internal per-shape subscription state, shared by all ``Subscription`` handles.

    ``refcount`` tracks live handles; ``cond`` wakes the async iterator. ``value``/
    ``error``/``version`` are mutated under ``cond`` by the inbound-message handlers
    (which run inside the driver's read loop); the iterator re-checks ``version``
    under the cond before awaiting so a wake between reads is never missed.
    """

    query_id: str
    key: tuple[str, type]
    frame: str
    terminal: str
    model: type
    refcount: int = 0
    value: Any = None
    error: RtDbError | None = None
    version: int = 0
    subscribed: bool = False
    closed: bool = False
    retries: int = 0  # consecutive transient ``subscribeErr``s, for the backoff
    retry: asyncio.Task[None] | None = None
    cond: asyncio.Condition = field(default_factory=asyncio.Condition)
    # Optimistic-overlay bookkeeping (only read when the client is constructed
    # with ``optimistic_updates=True``). ``query`` is the wire dict (the
    # projection input); ``server_last`` is the raw authoritative result (the
    # projection base, updated on each ``queryUpdate``); ``optimistic_active`` is
    # true while an overlay is currently covering ``value``, and ``overlaid`` is
    # then that overlay's raw result, which the next one projects onto.
    query: dict[str, Any] = field(default_factory=dict)
    server_last: Any = None
    optimistic_active: bool = False
    overlaid: Any = None


@dataclass
class _MutPending:
    """One in-flight or queued mutation, keyed by its correlation id (``mut-{n}``)."""

    future: asyncio.Future
    frame: str
    id: str = ""  # the mutId correlation key; ``_reject_inflight`` pops by this
    sent: bool = False  # True once claimed for sending (set before the send await)


@dataclass
class _SchedPending:
    """One in-flight or queued schedule op, keyed by its correlation id (``sch-{n}``)."""

    future: asyncio.Future
    frame: str
    id: str = ""  # the scheduleId correlation key; popped by this on drop
    kind: str = ""  # "schedule" | "cancel" | "pause" | "resume" | "list"
    sent: bool = False


@dataclass
class _WfPending:
    """One in-flight or queued workflow op, keyed by its correlation id
    (``wf-{n}``). Mirrors :class:`_SchedPending` (FM-29)."""

    future: asyncio.Future
    frame: str
    id: str = ""  # the workflowId correlation key; popped by this on drop
    kind: str = ""  # "start" | "cancel" | "list"
    sent: bool = False


@dataclass
class _PresenceRoom:
    """Internal per-room presence state (ENH-015), shared by every ``Presence``
    handle on that room. Mirrors ``_Sub``: ``cond`` wakes the async iterator;
    ``members``/``error``/``version`` mutate under ``cond`` from the inbound
    handlers. ``join_state`` is the latest state this connection advertised in
    the room — the source of truth for reconnect replay (a ``presenceState``
    update advances it so the replay carries the freshest value, not the stale
    join value). ``handle_count`` is the live ``Presence`` handle count; a room
    with no handles and no explicit ``leave_presence`` stays joined (parity with
    ts-client/rust-client), but ``leave_presence`` clears it."""

    room: str
    join_state: Any | None = None
    #: When ``join_state`` runs out (the client's monotonic clock), if it has a ttl.
    expires_at: float | None = None
    members: list[PresenceMember] | None = None
    error: RtDbError | None = None
    version: int = 0
    closed: bool = False
    handle_count: int = 0
    joined: bool = False  # join frame claimed on the current session
    confirmed: bool = False  # a snapshot arrived on the current session
    #: A ``presenceErr`` came before any snapshot, refusing the join or only a
    #: frame behind it: kept, not replayed, and joined afresh by the next join.
    failed: bool = False
    #: Counts those errors, so an iterator waiting through one still ends when
    #: the next join has already cleared ``failed``.
    failures: int = 0
    failure: RtDbError | None = None
    #: Last ``presenceDelta`` ``seq`` folded into ``members`` (``None`` = no
    #: delta applied since the latest snapshot). A gap signals a missed delta:
    #: the folded list is dropped and the room re-joined to force a fresh
    #: snapshot, mirroring the server's per-room seq contract.
    last_seq: int | None = None
    cond: asyncio.Condition = field(default_factory=asyncio.Condition)


@dataclass
class _Feed:
    """Internal per-feed state for ``watch_changes``. ``last_seq`` is the
    dedupe watermark within ``epoch`` (advanced on frame arrival) and the
    ``since`` replayed on reconnect. ``queue`` carries ``ChangeBatch`` items
    and, terminally, an ``RtDbError``."""

    feed_id: str
    tables: list[str]
    last_seq: int | None = None
    epoch: str | None = None
    closed: bool = False
    joined: bool = False  # feedSubscribe claimed on the current session
    queue: asyncio.Queue[ChangeBatch | RtDbError | None] = field(default_factory=asyncio.Queue)


@dataclass(frozen=True)
class ChangeBatch:
    """One batch of change-feed ops yielded by :class:`ChangeFeed`, after
    dedupe. ``feed_epoch`` equals the HTTP feed's ``logId``; ``head`` is the log
    head when the frame was produced."""

    ops: list[ChangeOp]
    feed_epoch: str
    head: int


class RtDbClient:
    """Reactive par-rt-db client.

    One background task (``_drive``) owns the socket: it opens the connection,
    handshakes, and runs a read loop + heartbeat per epoch. Reconnectable closes
    back off and reopen. A credential rejection (a 4401 close, or a handshake
    ``authErr`` with ``UNAUTHORIZED``/``FORBIDDEN``) is terminal; an ``authErr``
    with any other code is retried with backoff. After a terminal rejection,
    :meth:`connect` starts a new attempt. ``close()``
    cancels the driver and sets state ``CLOSED``.
    """

    def __init__(
        self,
        url: str,
        db: str,
        get_token: Callable[[], Awaitable[str | None]],
        *,
        heartbeat: float = 20.0,
        backoff_base: float = 0.5,
        backoff_max: float = 15.0,
        connect: Callable[[str], Awaitable[Connection]] | None = None,
        now: Callable[[], float] = time.monotonic,
        random: Callable[[], float] = _random.random,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        optimistic_updates: bool = False,
    ) -> None:
        self._url = _sync_url(url)
        self._db = db
        self._get_token = get_token
        self._heartbeat = heartbeat
        self._backoff_base = backoff_base
        self._backoff_max = backoff_max
        self._connect = connect or _default_connect
        self._now = now
        self._random = random
        self._sleep = sleep
        self._optimistic = optimistic_updates

        self._state = ConnectionState.IDLE
        self._user: AuthedUser | None = None
        self._generation = 0  # bumped on every (re)open and on close()
        self._closed = False
        self._attempt = 0
        self._authed_at: float | None = None  # set for the session just authenticated
        self._task: asyncio.Task[None] | None = None
        self._send_lock = asyncio.Lock()
        self._ws: Connection | None = None
        self._last_pong = 0.0
        #: The code calls fail with when the server rejects the credential.
        self._rejection = ErrorCode.UNAUTHORIZED
        #: Jobs waiting for the rate window: the post-auth replay, or live
        #: frames once the window filled, plus everything asked for behind
        #: them; ``None`` once drained. A job returns its frame, or ``None``
        #: when there is no longer anything to send.
        self._replay: collections.deque[Callable[[], str | None]] | None = None
        self._queued = asyncio.Event()  # wakes the drain task
        #: Live frames cleared to send that are not yet stamped in ``_sent_at``.
        self._admitted = 0
        #: The ``presenceState`` frame waiting per room, which a newer one replaces.
        self._waiting_state: dict[str, list[str]] = {}
        #: Send times on this socket within the last ``_REPLAY_WINDOW``.
        self._sent_at: collections.deque[float] = collections.deque()
        # Populated by Tasks 3-4 (subscriptions, mutations, schedules):
        self._subs_by_key: dict[tuple[str, type], _Sub] = {}
        self._subs_by_id: dict[str, _Sub] = {}
        self._counter = 0
        self._pending_mut: dict[str, Any] = {}
        self._pending_sched: dict[str, Any] = {}
        self._pending_wf: dict[str, Any] = {}
        # Reverse index (mut_id -> query_ids) for optimistic-overlay rollback;
        # only populated when ``optimistic_updates`` is on.
        self._overlays: dict[str, set[str]] = {}
        # ENH-015 presence: one entry per joined room, keyed by room name.
        self._presence_by_room: dict[str, _PresenceRoom] = {}
        # Change-feed push channels (``watch_changes``), keyed by feed id.
        self._feeds: dict[str, _Feed] = {}

    def status(self) -> ClientStatus:
        """Return the current connection state and authenticated user (``None``
        before the first ``authOk``)."""
        return ClientStatus(self._state, self._user)

    async def connect(self) -> None:
        """Start (or resume) the driver. Idempotent while the driver is running.

        A driver that stopped on a credential rejection is replaced, so call
        this again once ``get_token`` returns a valid token. Calls still queued
        from before are rejected first: they were made under the rejected
        credential.
        """
        # A cancelled task belongs to an in-progress close(), which still owns
        # it, and a closed client stays closed.
        starts = self._task is None or (self._task.done() and not self._task.cancelled())
        if starts and self._state is not ConnectionState.CLOSED:
            if self._task is not None:
                self._reject_all_pending("connection reset for re-authentication")
                self._attempt = 0
                self._authed_at = None
            self._closed = False
            self._task = asyncio.create_task(self._drive())

    async def close(self) -> None:
        """Cancel the driver and mark the client ``CLOSED``. Rejects all pending
        mutations and schedule ops and tears down the socket. Idempotent."""
        self._closed = True
        self._generation += 1
        self._ws = None
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
            self._task = None
        self._set_state(ConnectionState.CLOSED)
        self._reject_all_pending("client closed")
        self._end_streams()

    def _end_streams(self) -> None:
        """Finish every subscription, presence and change-feed iterator."""
        for sub in list(self._subs_by_id.values()):
            self._cancel_retry(sub)
            sub.closed = True
            self._notify(sub)
        self._subs_by_key.clear()
        self._subs_by_id.clear()
        for room in list(self._presence_by_room.values()):
            room.closed = True
            self._notify_presence(room)
        self._presence_by_room.clear()
        for feed in list(self._feeds.values()):
            self._close_feed(feed)

    # --- driver ---------------------------------------------------------

    async def _drive(self) -> None:
        while not self._closed:
            try:
                token = await self._get_token()
            except Exception:
                _logger.exception("get_token failed; will retry")
                await self._schedule_reconnect(self._generation)
                continue
            if self._closed:
                return
            if token is None:
                # No token yet: back off with the same jittered exponential delay
                # the reconnect path uses (_schedule_reconnect), rather than
                # busy-spinning on asyncio.sleep(0). _attempt is reset to 0 after
                # a stable session (see _schedule_reconnect).
                self._set_state(ConnectionState.IDLE)
                delay = _backoff_delay(
                    self._attempt, self._backoff_base, self._backoff_max, self._random()
                )
                self._attempt += 1
                await self._sleep(delay)
                continue
            gen = self._generation
            await self._epoch(token, gen)

    async def _epoch(self, token: str, gen: int) -> None:
        self._set_state(ConnectionState.CONNECTING)
        try:
            ws = await self._connect(self._url)
        except Exception:
            # Broad catch is intentional: any failure to establish the socket
            # (DNS, TCP, TLS, timeout, handshake) is a reconnect signal, not a
            # crash. Log at info (not error) because reconnects are expected
            # under transient network conditions; logger.exception preserves the
            # traceback for debugging (QA-005).
            _logger.exception("ws connect failed; scheduling reconnect (gen=%s)", gen)
            await self._schedule_reconnect(gen)
            return
        if gen != self._generation or self._closed:
            await _safe_close(ws)
            return
        try:
            try:
                await self._serve(ws, token, gen)
            finally:
                # close() can cancel mid-handshake, before self._ws is set.
                self._ws = None
                await _safe_close(ws)
        except _PeerClosed as e:
            await self._on_peer_closed(e.code, gen)
        except Exception:
            # Broad catch is intentional: a transient decode error, network
            # hiccup, or unexpected server frame should trigger reconnect
            # rather than tear down the client. logger.exception surfaces the
            # traceback so a real defect isn't silently swallowed (QA-005).
            _logger.exception("ws session error; scheduling reconnect (gen=%s)", gen)
            self._ws = None
            self._reject_inflight("connection closed before acknowledgment")
            await self._schedule_reconnect(gen)

    async def _serve(self, ws: Connection, token: str, gen: int) -> None:
        """Handshake on an open socket, then run the session until it drops."""
        self._replay = None
        self._rejection = ErrorCode.UNAUTHORIZED  # what a bare 4401 means
        self._waiting_state.clear()
        self._sent_at.clear()
        auth = _auth_frame(token, self._db)
        try:
            _check_frame_size(auth)
        except RtDbError:
            # No redial can deliver it, so treat it as a rejected credential.
            _logger.error("ws auth frame exceeds the frame limit")
            outcome = "terminal"
        else:
            await self._send_raw(ws, auth)
            outcome = await self._await_auth(ws, gen)
        if outcome != "authOk":
            await _safe_close(ws)
            if outcome == "terminal":
                self._set_state(ConnectionState.IDLE)
                self._reject_all_pending("authentication failed", self._rejection)
                self._closed = True  # terminal: stop the loop
            else:
                await self._schedule_reconnect(gen)
            return
        self._ws = ws
        self._reset_session_marks()
        # Built before CONNECTED, so that a call made from here on queues behind it.
        self._replay = self._replay_jobs()
        self._set_state(ConnectionState.CONNECTED)
        self._authed_at = self._now()
        self._last_pong = self._now()
        await self._run_session(ws, gen)

    async def _await_auth(self, ws: Connection, gen: int) -> str:
        deadline = self._now() + _AUTH_DEADLINE
        while True:
            remaining = deadline - self._now()
            if remaining <= 0:
                return "reconnect"
            try:
                raw = await asyncio.wait_for(ws.recv(), remaining)
            except TimeoutError:
                return "reconnect"
            except _PeerClosed as e:
                return "terminal" if e.code == _AUTH_FAILED_CODE else "reconnect"
            msg = _SERVER.validate_json(raw)
            tag = _tag(msg)
            if tag == "authOk":
                self._user = msg.user
                return "authOk"
            if tag == "authErr":
                # The server answers every pre-auth rejection with ``authErr``;
                # only these codes condemn the credential (its 4401 close set).
                if msg.error.code in _CREDENTIAL_CODES:
                    self._rejection = ErrorCode(msg.error.code)
                    return "terminal"
                _logger.info("ws handshake rejected with %s; will retry", msg.error.code)
                return "reconnect"
            # Tolerate non-auth frames during the handshake window (e.g. pong).
            self._dispatch(msg)

    async def _run_session(self, ws: Connection, gen: int) -> None:
        self._last_pong = self._now()
        reader = asyncio.create_task(self._read_loop(ws, gen))
        heartbeat = asyncio.create_task(self._heartbeat_loop(ws, gen))
        flush = asyncio.create_task(self._flush_on_auth(ws))
        code = 1000
        try:
            done, pending = await asyncio.wait(
                {reader, heartbeat, flush}, return_when=asyncio.FIRST_COMPLETED
            )
            for t in pending:
                t.cancel()
            for t in done:
                # The drain task only ever finishes by raising.
                code = t.result() if not t.cancelled() else code
        finally:
            # Guarantee no leaked subtasks on any exit, including close() cancellation.
            for t in (reader, heartbeat, flush):
                if not t.done():
                    t.cancel()
            for t in (reader, heartbeat, flush):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t
            await _safe_close(ws)
            self._ws = None
        await self._on_peer_closed(code, gen)

    async def _read_loop(self, ws: Connection, gen: int) -> int:
        try:
            while gen == self._generation and not self._closed:
                raw = await ws.recv()
                try:
                    msg = _SERVER.validate_json(raw)
                except ValidationError:
                    # An unrecognized `type` (e.g. a newer server sending a
                    # frame this client predates) is tolerated, matching the
                    # other four clients — skip the frame, keep the session.
                    _logger.debug("undecodable server frame: %s", raw)
                    self._on_undecodable(raw)
                    continue
                self._dispatch(msg)
        except _PeerClosed as e:
            return e.code
        return 1000

    async def _heartbeat_loop(self, ws: Connection, gen: int) -> int:
        if self._heartbeat <= 0:
            return await asyncio.Future()  # sleeps forever (cancelled)
        while gen == self._generation and not self._closed:
            await self._sleep(self._heartbeat)
            if self._now() - self._last_pong >= self._heartbeat * 2:
                await _safe_close(ws, 4000)
                return 4000
            # Not queued behind a paced replay.
            if self._ws is not None:
                await self._send_raw(self._ws, _ping_frame())
        return 1000

    async def _schedule_reconnect(self, gen: int) -> None:
        if self._closed or gen != self._generation:
            return
        self._set_state(ConnectionState.RECONNECTING)
        # A server that accepts and then drops would otherwise be redialed at
        # the base delay forever.
        if self._authed_at is not None and self._now() - self._authed_at >= _STABLE_SESSION:
            self._attempt = 0
        self._authed_at = None
        delay = _backoff_delay(self._attempt, self._backoff_base, self._backoff_max, self._random())
        self._attempt += 1
        await self._sleep(delay)
        # the outer _drive loop re-enters _epoch on the next iteration

    async def _on_peer_closed(self, code: int, gen: int) -> None:
        self._ws = None
        rejected = code == _AUTH_FAILED_CODE
        self._reject_inflight(
            "connection closed before acknowledgment",
            self._rejection if rejected else ErrorCode.INTERNAL,
        )
        if rejected:
            self._set_state(ConnectionState.IDLE)
            self._closed = True  # terminal
        else:
            await self._schedule_reconnect(gen)

    # --- sends ----------------------------------------------------------

    def _window_open(self) -> bool:
        """Whether a live frame may go out now, ahead of nothing."""
        if self._replay is not None:
            return False
        self._prune_sent_at()
        return len(self._sent_at) + self._admitted < _REPLAY_BURST

    def _hold(self, job: Callable[[], str | None]) -> None:
        if self._replay is None:
            self._replay = collections.deque()
        self._replay.append(job)
        self._queued.set()

    async def _send(self, frame: str) -> None:
        if not self._window_open():
            self._hold(lambda: frame)
            return
        ws = self._ws
        if ws is None:
            return
        self._admitted += 1
        await self._send_raw(ws, frame, admitted=True)

    def _post(self, frame: str) -> None:
        """Send from synchronous code, keeping call order."""
        if not self._window_open():
            self._hold(lambda: frame)
            return
        ws = self._ws
        if ws is None:
            return
        # Counted now: a burst would otherwise all see the same empty window.
        self._admitted += 1
        asyncio.get_running_loop().create_task(self._send_raw(ws, frame, admitted=True))

    def _post_state(self, room: str, frame: str) -> None:
        if self._window_open():
            self._post(frame)
            return
        slot = self._waiting_state.get(room)
        if slot is not None:
            slot[0] = frame
            return
        slot = [frame]
        self._waiting_state[room] = slot

        def job() -> str:
            if self._waiting_state.get(room) is slot:
                del self._waiting_state[room]
            return slot[0]

        self._hold(job)

    def _post_membership(self, room: str, frame: str) -> None:
        """Send a join or leave, which no later state update may move ahead of."""
        self._waiting_state.pop(room, None)
        self._post(frame)

    async def _send_raw(self, ws: Connection, frame: str, *, admitted: bool = False) -> None:
        try:
            await self._send_lock.acquire()
        finally:
            if admitted:
                self._admitted -= 1
        try:
            self._prune_sent_at()
            self._sent_at.append(self._now())
            # A peer that stops reading would otherwise hold the lock, and with
            # it the heartbeat's dead-peer check, forever.
            limit = self._heartbeat * 2 if self._heartbeat > 0 else None
            try:
                async with asyncio.timeout(limit):
                    await ws.send(frame)
            except TimeoutError:
                _logger.warning("ws send stalled; dropping the connection")
                await _safe_close(ws, 4000)
            except _PeerClosed:
                pass  # the read loop drives reconnection
        finally:
            self._send_lock.release()

    def _prune_sent_at(self) -> None:
        cutoff = self._now() - _REPLAY_WINDOW
        while self._sent_at and self._sent_at[0] <= cutoff:
            self._sent_at.popleft()

    def _reset_session_marks(self) -> None:
        for sub in self._subs_by_id.values():
            # The new session resubscribes everything.
            self._cancel_retry(sub)
            sub.subscribed = False
        for room in self._presence_by_room.values():
            room.joined = False
            room.confirmed = False
        for feed in self._feeds.values():
            feed.joined = False

    def _replay_jobs(self) -> collections.deque[Callable[[], str | None]]:
        """One job per frame the new session is owed: every live query, queued
        call, joined room and change feed."""
        jobs: collections.deque[Callable[[], str | None]] = collections.deque()
        for sub in self._subs_by_id.values():
            jobs.append(functools.partial(self._replay_sub, sub))
        for table in (self._pending_mut, self._pending_sched, self._pending_wf):
            jobs.extend(functools.partial(self._claim_call, key, table) for key in table)
        # ENH-015: one join per joined room.
        for room in self._presence_by_room.values():
            jobs.append(functools.partial(self._replay_room, room))
        # Resume every change feed from its last processed seq.
        for feed in self._feeds.values():
            jobs.append(functools.partial(self._replay_feed, feed))
        return jobs

    # A job claims its entry only when it runs: by then it may have been
    # dropped, or sent by its caller.

    def _replay_sub(self, sub: _Sub) -> str | None:
        if self._subs_by_id.get(sub.query_id) is not sub or sub.subscribed:
            return None
        sub.subscribed = True
        return sub.frame

    def _claim_call(self, key: str, table: dict[str, Any]) -> str | None:
        entry = table.get(key)
        if entry is None or entry.sent:
            return None
        entry.sent = True
        return entry.frame

    def _replay_room(self, room: _PresenceRoom) -> str | None:
        current = self._presence_by_room.get(room.room)
        if current is not room or room.joined or room.failed:
            return None
        room.joined = True
        frame = self._join_frame(room)
        if room.expires_at is not None and self._replay is not None:
            # Next in line, and timed when it goes out.
            self._replay.appendleft(functools.partial(self._ttl_frame, room))
        return frame

    # A join frame carries no ttl, so a cached state that has one is joined as
    # null and set again: losing the second frame leaves null, not a stuck state.

    def _join_frame(self, rm: _PresenceRoom) -> str:
        """The join of a room, from its cached state."""
        if rm.expires_at is None:
            return _presence_join_frame(rm.room, rm.join_state)
        if rm.expires_at <= self._now():
            rm.join_state = rm.expires_at = None
        return _presence_join_frame(rm.room, None)

    def _ttl_frame(self, rm: _PresenceRoom) -> str | None:
        """What follows a join: the cached state with the time it has left."""
        if self._presence_by_room.get(rm.room) is not rm or rm.expires_at is None:
            return None
        left = rm.expires_at - self._now()
        if left <= 0:
            return None
        ttl_ms = max(1, round(left * 1000))
        return _ClientPresenceState(
            room=rm.room, state=rm.join_state, ttl_ms=ttl_ms
        ).model_dump_json(by_alias=True)

    def _post_join(self, rm: _PresenceRoom) -> None:
        self._post_membership(rm.room, self._join_frame(rm))
        if rm.expires_at is None:
            return
        if not self._window_open():
            # Built when it goes out, so the time left is current.
            self._hold(functools.partial(self._ttl_frame, rm))
            return
        frame = self._ttl_frame(rm)
        if frame is not None:
            self._post(frame)

    def _replay_feed(self, feed: _Feed) -> str | None:
        if self._feeds.get(feed.feed_id) is not feed or feed.joined:
            return None
        feed.joined = True
        return _feed_subscribe_frame(feed)

    async def _flush_on_auth(self, ws: Connection) -> NoReturn:
        """Drain the queue for the life of the session, pausing whenever the
        server's rate window is full."""
        while True:
            jobs = self._replay
            if not jobs:
                self._replay = None
                self._queued.clear()
                await self._queued.wait()
                continue
            self._prune_sent_at()
            if len(self._sent_at) >= _REPLAY_BURST:
                await self._sleep(self._sent_at[0] + _REPLAY_WINDOW - self._now())
                continue
            if len(self._sent_at) + self._admitted >= _REPLAY_BURST:
                # Frames cleared before the queue formed go first.
                async with self._send_lock:
                    pass
                await asyncio.sleep(0)
                continue
            frame = jobs.popleft()()
            if frame is not None:
                await self._send_raw(ws, frame)

    # --- dispatch (forward-compatible; Tasks 3-4 fill the maps) --------

    def _dispatch(self, msg: Any) -> None:
        tag = _tag(msg)
        if tag == "pong":
            self._last_pong = self._now()
        elif tag == "queryUpdate":
            self._on_query_update(msg)
        elif tag == "subscribeErr":
            self._on_subscribe_err(msg)
        elif tag == "mutateOk":
            self._on_mutate_ok(msg)
        elif tag == "mutateErr":
            self._on_mutate_err(msg)
        elif tag in ("scheduleOk", "scheduleErr", "scheduleAck", "listSchedulesOk"):
            self._on_sched(msg)
        elif tag in ("startWorkflowOk", "startWorkflowErr", "workflowAck", "listWorkflowsOk"):
            self._on_workflow(msg)
        elif tag == "presenceSnapshot":
            self._on_presence_snapshot(msg)
        elif tag == "presenceDelta":
            self._on_presence_delta(msg)
        elif tag == "presenceErr":
            self._on_presence_err(msg)
        elif tag == "feedEvents":
            self._on_feed_events(msg)
        elif tag == "feedErr":
            self._on_feed_err(msg)
        elif tag == "authErr" and msg.error.code in _CREDENTIAL_CODES:
            # Mid-session: the 4401 close that follows rejects the calls.
            self._rejection = ErrorCode(msg.error.code)
        # authOk and the handshake's authErr are handled in _await_auth; unknown tags ignored.

    # --- subscriptions (Task 3) ----------------------------------------

    def subscribe(self, query: Any, *, model: type = dict) -> Subscription:
        """Register a live query and return a ``Subscription`` handle.

        Identical query shapes (by canonical wire dict) with the same ``model``
        dedup to a single server-side subscription via refcount. When connected, the subscribe
        frame is sent immediately (scheduled on the loop); otherwise it is
        flushed on the next ``authOk`` via ``_flush_on_auth``.

        Args:
            query: The built ``Query`` or a ``TableQuery`` (built automatically).
            model: Narrows each document (``dict`` default; a pydantic
                ``BaseModel`` subclass validates each update).

        Returns:
            An async-context ``Subscription`` yielding the query's current
            result on entry and every change thereafter.
        """
        from .query import TableQuery

        built = query.build() if isinstance(query, TableQuery) else query
        qd = _dump_query(built)
        # A subscription validates into one model, so each model needs its own.
        key = (_canonical_key(qd), model)
        terminal = _terminal_of(built)
        sub = self._subs_by_key.get(key)
        if sub is None:
            self._counter += 1
            qid = f"sub-{self._counter}"
            from .wire import _ClientSubscribe

            frame = _ClientSubscribe(query_id=qid, query=qd).model_dump_json(by_alias=True)
            _check_frame_size(frame)
            sub = _Sub(query_id=qid, key=key, frame=frame, terminal=terminal, model=model, query=qd)
            if self._state is ConnectionState.CLOSED:
                sub.closed = True
                return Subscription(self, sub)
            self._subs_by_key[key] = sub
            self._subs_by_id[qid] = sub
            if self._state is ConnectionState.CONNECTED:
                sub.subscribed = True
                self._post(frame)
        sub.refcount += 1
        return Subscription(self, sub)

    def _decref(self, sub: _Sub) -> None:
        """Drop one handle on a subscription; send ``unsubscribe`` when the last leaves."""
        # A dead shape may have been re-subscribed under the same key.
        if self._subs_by_key.get(sub.key) is not sub:
            return
        sub.refcount -= 1
        if sub.refcount <= 0:
            self._subs_by_key.pop(sub.key, None)
            self._subs_by_id.pop(sub.query_id, None)
            self._cancel_retry(sub)
            sub.closed = True
            self._notify(sub)
            if sub.subscribed and self._state is ConnectionState.CONNECTED:
                from .wire import _ClientUnsubscribe

                frame = _ClientUnsubscribe(query_id=sub.query_id).model_dump_json(by_alias=True)
                self._post(frame)

    def _on_query_update(self, msg: Any) -> None:
        sub = self._subs_by_id.get(msg.query_id)
        if sub is None:
            return
        # Reconcile: the authoritative result supersedes any in-flight overlay;
        # record it as the new projection base (raw — pre-model-validation).
        sub.optimistic_active = False
        sub.overlaid = None
        # No mutation may roll this subscription back past this value.
        for qids in self._overlays.values():
            qids.discard(sub.query_id)
        sub.retries = 0
        try:
            value = parse_result(sub.model, sub.terminal, msg.result)
        except Exception as e:
            # One subscription's model mismatch must not tear down the shared
            # session. No projection base until a result validates again.
            _logger.warning("ws result for %s rejected by its model", sub.query_id, exc_info=True)
            sub.server_last = None
            sub.error = RtDbError(ErrorCode.INTERNAL, f"result rejected by model: {e}")
        else:
            sub.server_last = msg.result
            sub.error = None
            sub.value = value
            sub.version += 1
        self._notify(sub)

    def _on_subscribe_err(self, msg: Any) -> None:
        sub = self._subs_by_id.get(msg.query_id)
        if sub is None:
            return
        if msg.error.code in (ErrorCode.RATE_LIMITED, ErrorCode.INTERNAL, ErrorCode.OVERLOADED):
            self._retry_subscribe(sub)
            return
        self._end_sub(sub, _wire_error(msg.error))

    def _end_sub(self, sub: _Sub, error: RtDbError) -> None:
        self._cancel_retry(sub)
        sub.error = error
        # The shape is dead: drop it so a reconnect never re-subscribes it.
        self._subs_by_key.pop(sub.key, None)
        self._subs_by_id.pop(sub.query_id, None)
        self._notify(sub)

    def _retry_subscribe(self, sub: _Sub) -> None:
        self._cancel_retry(sub)
        sub.subscribed = False  # the server holds no subscription now
        delay = _backoff_delay(sub.retries, self._backoff_base, self._backoff_max, self._random())
        sub.retries += 1
        ws = self._ws

        async def _resubscribe() -> None:
            await self._sleep(delay)
            sub.retry = None
            if self._subs_by_id.get(sub.query_id) is sub and self._ws is ws and ws is not None:
                sub.subscribed = True
                self._post(sub.frame)

        sub.retry = asyncio.get_running_loop().create_task(_resubscribe())

    @staticmethod
    def _cancel_retry(sub: _Sub) -> None:
        if sub.retry is not None:
            sub.retry.cancel()
            sub.retry = None

    @staticmethod
    def _notify(sub: _Sub) -> None:
        """Wake any async iterator parked on ``sub.cond``.

        Runs inside the driver's read loop (no iterator awaits there), so the
        wake is scheduled as a task that acquires the cond and ``notify_all``s.
        """

        async def _wake() -> None:
            async with sub.cond:
                sub.cond.notify_all()

        # No running loop (defensive): the iterator's version check still
        # observes the new value/error on its next acquire.
        with contextlib.suppress(RuntimeError):
            asyncio.get_running_loop().create_task(_wake())

    # --- mutations + schedule ops (Task 4) -----------------------------
    #
    # At-most-once: each call registers a future keyed by its correlation id
    # (``mut-{n}`` / ``sch-{n}``). When CONNECTED the entry is claimed
    # (``sent=True``) and then sent, never resent; when not connected the
    # entry stays ``sent=False`` (queued) and ``_flush_on_auth`` sends it on the
    # next ``authOk``. A reconnectable drop rejects only in-flight entries; a
    # ``close()`` rejects all of them.

    async def mutate(
        self, txn: Transaction, *, idempotency_key: str | None = None
    ) -> list[StepResult]:
        """Submit ``txn`` for at-most-once execution.

        Sends immediately when connected, otherwise queues and flushes on the
        next ``authOk``. With ``optimistic_updates=True`` each matching
        subscription is overlaid before dispatch and reconciled by the next
        ``queryUpdate``; a ``mutateOk`` that none preceded reverts it.

        Args:
            txn: The transaction to apply atomically.
            idempotency_key: Opts into server-side dedup of a retried mutate.

        Returns:
            The per-step results, in step order.

        Raises:
            RtDbError: The server's ``mutateErr`` envelope, or rejection when
                the client is closed.
        """
        self._raise_if_closed()
        self._counter += 1
        mid = f"mut-{self._counter}"
        txn_dict = txn.model_dump(by_alias=True, mode="json")
        frame = _ClientMutate(
            mut_id=mid,
            idempotency_key=idempotency_key,
            txn=txn_dict,
        ).model_dump_json(by_alias=True)
        _check_frame_size(frame)
        if self._optimistic:
            self._apply_optimistic(mid, txn_dict)
        fut = asyncio.get_running_loop().create_future()
        self._pending_mut[mid] = _MutPending(fut, frame, id=mid)
        return await self._send_and_wait(mid, self._pending_mut, fut)

    def _raise_if_closed(self) -> None:
        # Nothing flushes or rejects a call registered after close().
        if self._state is ConnectionState.CLOSED:
            raise RtDbError(ErrorCode.INTERNAL, "client closed")

    async def _send_and_wait(
        self, key: str, table: dict[str, Any], fut: asyncio.Future[Any]
    ) -> Any:
        """Dispatch a registered call and await its reply. Cancelling the caller
        withdraws a call that has not been sent; one already sent stays recorded
        until its reply or the drop."""
        try:
            await self._dispatch_send(key, table)
            return await fut
        except asyncio.CancelledError:
            fut.cancel()
            entry = table.get(key)
            if entry is not None and not entry.sent:
                del table[key]
                self._revert_overlays_for(key)
            raise

    async def _dispatch_send(self, key: str, table: dict[str, Any]) -> None:
        entry = table[key]
        waits = self._replay is not None or (
            self._state is ConnectionState.CONNECTED and not self._window_open()
        )
        if waits:
            self._hold(functools.partial(self._claim_call, key, table))
        elif self._state is ConnectionState.CONNECTED and not entry.sent:
            # Claimed before the await: the flush must not send it a second
            # time, and a drop while blocked in send must reject it.
            entry.sent = True
            await self._send(entry.frame)
        # else: queued; ``_flush_on_auth`` sends it on the next authOk.

    async def schedule(
        self,
        txn: Transaction,
        when: ScheduleWhen,
        *,
        external: bool = False,
    ) -> str:
        """Schedule ``txn`` to run at ``when`` (a one-shot deadline, a cron
        expression, or a fixed ``everyMs`` interval). Returns the new schedule's
        id. ``external=True`` creates an external-claim job — never executed by
        the server's internal scheduler; a worker claims it via the HTTP
        ``POST /api/schedule/claim`` surface with a fencing token."""
        return await self._sched_op("schedule", txn=txn, when=when, external=external)

    async def cancel_schedule(self, id: str) -> bool:
        """Cancel the scheduled job with ``id``. ``True`` when a pending job
        was cancelled; ``False`` when it was missing or already terminal."""
        return await self._sched_op("cancel", id=id)

    async def pause_schedule(self, id: str) -> bool:
        """Pause the scheduled job with ``id`` (resumed via
        :meth:`resume_schedule`). ``False`` when the id was unknown."""
        return await self._sched_op("pause", id=id)

    async def resume_schedule(self, id: str) -> bool:
        """Resume a previously paused scheduled job by ``id``. ``False`` when
        the id was unknown."""
        return await self._sched_op("resume", id=id)

    async def list_schedules(self) -> list[ScheduleInfo]:
        """List the scheduled jobs on this database."""
        return await self._sched_op("list")

    # --- workflows (FM-29) ---------------------------------------------

    async def start_workflow(self, spec: WorkflowSpec) -> WorkflowInfo:
        """Start a workflow run from ``spec``. Returns the inserted run's info
        projection (pending, step 0)."""
        return await self._wf_op("start", spec=spec)

    async def cancel_workflow(self, id: str) -> bool:
        """Cancel the workflow run ``id``. ``True`` when a pending/running run
        was cancelled; ``False`` when it was missing or already terminal."""
        return await self._wf_op("cancel", id=id)

    async def signal_workflow(self, id: str, name: str, payload: Any | None = None) -> bool:
        """Deliver a named signal to a run parked at an ``awaitSignal`` step.
        ``True`` when delivered (the payload lands in the step outcome's
        ``signal``; the run wakes on its next advance). ``NOT_FOUND`` for an
        unknown run; ``CONFLICT`` when the run is not waiting or is waiting on
        a different name."""
        return await self._wf_op("signal", id=id, name=name, payload=payload)

    async def list_workflows(self, status: WorkflowStatus | None = None) -> list[WorkflowInfo]:
        """List workflow runs on this database, newest first. ``status``
        filters to that lifecycle state."""
        return await self._wf_op("list", status=status)

    @overload
    async def _wf_op(self, kind: Literal["start"], *, spec: WorkflowSpec) -> WorkflowInfo: ...
    @overload
    async def _wf_op(self, kind: Literal["cancel"], *, id: str) -> bool: ...
    @overload
    async def _wf_op(
        self, kind: Literal["signal"], *, id: str, name: str, payload: Any | None = ...
    ) -> bool: ...
    @overload
    async def _wf_op(
        self, kind: Literal["list"], *, status: WorkflowStatus | None = ...
    ) -> list[WorkflowInfo]: ...
    async def _wf_op(self, kind: str, **fields: Any) -> Any:
        self._raise_if_closed()
        self._counter += 1
        wid = f"wf-{self._counter}"
        frame = _build_wf_frame(kind, wid, fields)
        _check_frame_size(frame)
        fut = asyncio.get_running_loop().create_future()
        self._pending_wf[wid] = _WfPending(fut, frame, id=wid, kind=kind)
        return await self._send_and_wait(wid, self._pending_wf, fut)

    @overload
    async def _sched_op(
        self,
        kind: Literal["schedule"],
        *,
        txn: Transaction,
        when: ScheduleWhen,
        external: bool = ...,
    ) -> str: ...
    @overload
    async def _sched_op(self, kind: Literal["cancel", "pause", "resume"], *, id: str) -> bool: ...
    @overload
    async def _sched_op(self, kind: Literal["list"]) -> list[ScheduleInfo]: ...
    async def _sched_op(self, kind: str, **fields: Any) -> Any:
        self._raise_if_closed()
        self._counter += 1
        sid = f"sch-{self._counter}"
        frame = _build_sched_frame(kind, sid, fields)
        _check_frame_size(frame)
        fut = asyncio.get_running_loop().create_future()
        self._pending_sched[sid] = _SchedPending(fut, frame, id=sid, kind=kind)
        return await self._send_and_wait(sid, self._pending_sched, fut)

    def _on_mutate_ok(self, msg: Any) -> None:
        mp = self._pending_mut.pop(msg.mut_id, None)
        if mp is not None and not mp.future.done():
            # The entry is already popped: a raise here would leave the
            # caller waiting with nothing left to reject it.
            try:
                results = [_STEP_RESULT_ADAPTER.validate_python(r) for r in msg.results]
            except ValidationError as e:
                mp.future.set_exception(RtDbError(ErrorCode.INTERNAL, f"invalid step result: {e}"))
            else:
                mp.future.set_result(results)
        # The server pushes before it replies, so an overlay that no
        # queryUpdate cleared (a replayed key, a no-op write) will never be
        # reconciled.
        self._revert_overlays_for(msg.mut_id)

    def _on_mutate_err(self, msg: Any) -> None:
        mp = self._pending_mut.pop(msg.mut_id, None)
        if mp is not None and not mp.future.done():
            mp.future.set_exception(_wire_error(msg.error))
        self._revert_overlays_for(msg.mut_id)

    def _on_sched(self, msg: Any) -> None:
        sp = self._pending_sched.pop(msg.schedule_id, None)
        if sp is None or sp.future.done():
            return
        tag = _tag(msg)
        if tag == "scheduleOk":
            sp.future.set_result(msg.id)
        elif tag == "listSchedulesOk":
            sp.future.set_result(list(msg.schedules))
        elif tag == "scheduleErr":
            sp.future.set_exception(_wire_error(msg.error))
        elif tag == "scheduleAck":
            if msg.ok:
                sp.future.set_result(True)
            elif msg.error is not None:
                sp.future.set_exception(_wire_error(msg.error))
            else:
                # Bare ok:false = unknown/terminal job id: a no-op, not a
                # failure. The server sends no error envelope for a legit
                # no-op cancel/pause/resume (ws.rs maps the scheduler's
                # Ok(bool) => (ok, None)).
                sp.future.set_result(False)

    def _on_workflow(self, msg: Any) -> None:
        wp = self._pending_wf.pop(msg.workflow_id, None)
        if wp is None or wp.future.done():
            return
        tag = _tag(msg)
        if tag == "startWorkflowOk":
            wp.future.set_result(msg.info)
        elif tag == "listWorkflowsOk":
            wp.future.set_result(list(msg.workflows))
        elif tag == "startWorkflowErr":
            # Also carries listWorkflows failures — the server types list
            # errors as this frame (no distinct list-error frame exists).
            wp.future.set_exception(_wire_error(msg.error))
        elif tag == "workflowAck":
            if msg.ok:
                wp.future.set_result(True)
            elif msg.error is not None:
                wp.future.set_exception(_wire_error(msg.error))
            else:
                # Bare ok:false = unknown/terminal run: a no-op, not a failure.
                # The server sends no error envelope for a legit no-op cancel
                # (ws.rs maps workflows::cancel Ok(ok) => (ok, None)).
                wp.future.set_result(False)

    # --- presence (ENH-015) -------------------------------------------
    #
    # Join a presence room, broadcast state updates, and leave. Mirrors how
    # ``subscribe`` gates sends on the auth state: the join is recorded locally
    # (in ``_presence_by_room``) and the wire frame is sent ONLY when CONNECTED.
    # A pre-auth call buffers the join so ``_flush_on_auth`` replays it on the
    # next ``authOk`` — exactly how ``_subs_by_id`` replays ``subscribe`` frames
    # (parity with the ts-client fix, T10). One room = one connection-side join;
    # multiple ``Presence`` handles on the same room share one ``_PresenceRoom``.

    def presence(self, room: str, state: Any | None = None) -> Presence:
        """Join presence room ``room`` with optional initial ``state`` and return
        a :class:`Presence` handle. The first ``presenceSnapshot`` (the server
        sends one on join) resolves the handle's ``current()`` from ``None``.

        Identical rooms share one server-side join via handle count. The join is
        sent only when authenticated; otherwise it buffers and ``_flush_on_auth``
        replays it on ``authOk``. Handle ``.unsubscribe()`` only detaches the
        listener; call :meth:`leave_presence` to actually leave the room. The
        server cuts the room name an error echoes to its cap, so a join refused
        for an oversize name is reported on this room, by its start.
        """
        if self._state is ConnectionState.CLOSED:
            return Presence(self, _PresenceRoom(room=room, closed=True))
        _check_frame_size(_presence_join_frame(room, state))
        rm = self._presence_by_room.get(room)
        join = rm is None or rm.failed
        if rm is None:
            rm = _PresenceRoom(room=room, join_state=state)
            self._presence_by_room[room] = rm
        elif state is not None:
            # Refresh the cached join state so a reconnect replays the freshest
            # value (parity with rust-client/ts-client on re-join).
            rm.join_state = state
            rm.expires_at = None
        if join:
            # A marked room keeps its entry: earlier handles share the new join.
            rm.failed = rm.joined = False
            rm.error = None
            if self._state is ConnectionState.CONNECTED:
                rm.joined = True
                self._post_join(rm)
        rm.handle_count += 1
        return Presence(self, rm)

    def update_presence(self, room: str, state: Any, ttl_ms: int | None = None) -> None:
        """Broadcast updated ``state`` for this connection in ``room``. Also
        advances the cached join state so a reconnect/``authOk`` replay carries
        the latest value. The wire frame is sent ONLY when authenticated — a
        pre-auth update just advances the cached state of the buffered join.

        ``ttl_ms`` (ENH-015 follow-up) arms a per-state expiry on the server
        (forwarded as ``ttlMs``; omitted when ``None``); the server clears this
        connection's ``state`` to ``null`` ``ttl_ms`` after the last refresh and
        the member stays listed. A later re-join keeps what is left of it. A
        ``ttl_ms`` that is not a positive integer is refused before anything is
        cached or sent, as the server refuses it on every call: it raises
        ``RtDbError`` and the cached state and its expiry stay as they were."""
        rm = self._presence_by_room.get(room)
        if rm is None:
            return  # not joined — mirrors the live server ignoring a non-member
        if ttl_ms is not None and not _positive_int(ttl_ms):
            raise RtDbError(ErrorCode.BAD_REQUEST, "ttl must be positive")
        frame = _ClientPresenceState(room=room, state=state, ttl_ms=ttl_ms).model_dump_json(
            by_alias=True
        )
        _check_frame_size(frame)
        rm.join_state = state
        rm.expires_at = None if ttl_ms is None else self._now() + ttl_ms / 1000
        # The server rejects a non-member's update; an unsent join carries the state.
        if rm.joined and self._state is ConnectionState.CONNECTED:
            self._post_state(room, frame)

    def leave_presence(self, room: str) -> None:
        """Leave presence room ``room``: drops local state and (when
        authenticated) sends ``leavePresence``. Local state is cleared regardless
        of auth so a buffered pre-auth join does not replay after the caller has
        already left — parity with the ts-client fix (T10).

        It names only the room, so it releases every handle on it, including a
        join made after yours was refused. A caller that shares a room, or whose
        join may have been refused, uses :meth:`Presence.leave` instead."""
        rm = self._presence_by_room.pop(room, None)
        if rm is None:
            return
        rm.closed = True
        self._notify_presence(rm)
        if rm.joined and self._state is ConnectionState.CONNECTED:
            frame = _ClientLeavePresence(room=room).model_dump_json(by_alias=True)
            self._post_membership(room, frame)

    def _on_presence_snapshot(self, msg: Any) -> None:
        rm = self._presence_by_room.get(msg.room)
        if rm is None:
            return
        rm.members = list(msg.members)
        rm.confirmed = True
        rm.failed = False
        rm.error = None
        rm.last_seq = None
        rm.version += 1
        self._notify_presence(rm)

    def _on_presence_delta(self, msg: Any) -> None:
        """Fold a ``presenceDelta`` into the room's member list (public API
        stays "full member list"). ``seq``-gap detection is the defensive
        contract for a missed delta: rather than apply it to a stale baseline,
        the folded list is dropped and the room re-joined — a join resets the
        server's per-room ``caught_up`` bookkeeping, so the next flush is a
        full ``presenceSnapshot``."""
        rm = self._presence_by_room.get(msg.room)
        if rm is None or rm.members is None:
            return
        if rm.last_seq is not None:
            if msg.seq <= rm.last_seq:
                # Stale duplicate/replay: already reflected, ignore.
                return
            if msg.seq > rm.last_seq + 1:
                rm.members = None
                rm.last_seq = None
                if self._state is ConnectionState.CONNECTED:
                    self._post_join(rm)
                return
        members = {m.connection_id: m for m in rm.members}
        for member in msg.joined:
            members[member.connection_id] = member
        for connection_id in msg.left:
            members.pop(connection_id, None)
        for member in msg.state_changed:
            members[member.connection_id] = member
        rm.members = list(members.values())
        rm.last_seq = msg.seq
        rm.version += 1
        self._notify_presence(rm)

    def _on_presence_err(self, msg: Any) -> None:
        error = _wire_error(msg.error)
        for rm in self._presence_err_rooms(msg.room, error):
            rm.error = error
            if rm.confirmed:
                # The membership stands (a rate-limited update, say): report only.
                _logger.warning("ws presence error for room %s: %s", rm.room, rm.error)
                continue
            rm.failed = True
            rm.failures += 1
            rm.failure = rm.error
            self._notify_presence(rm)

    def _presence_err_rooms(self, echoed: str, error: RtDbError) -> list[_PresenceRoom]:
        """The joined rooms a ``presenceErr`` that echoes ``echoed`` answers.

        The server cuts an oversize room name to its cap, so a join refused for
        its name is echoed under a shorter one. A frame for a room that is not
        joined, or a name refusal for one that is, answers every joined room
        without a snapshot on this session whose name is longer and starts with
        the echo; with none, it answers the room it names. Every other frame
        answers only that room.
        """
        named = self._presence_by_room.get(echoed)
        name_refusal = error.code is ErrorCode.BAD_REQUEST and error.message == "invalid room name"
        if echoed and (named is None or name_refusal):
            longer = [
                room
                for name, room in self._presence_by_room.items()
                if not room.confirmed and len(name) > len(echoed) and name.startswith(echoed)
            ]
            if longer:
                return longer
        return [named] if named is not None else []

    def _decref_presence(self, room: _PresenceRoom) -> None:
        """Drop one ``Presence`` handle on a room. Listener-only: the room stays
        joined (and snapshots keep routing to remaining handles) until
        ``leave_presence`` is called explicitly — parity with ts-client and
        rust-client. The unsubscribed handle is closed via its own ``closed`` flag."""
        # A handle of a refused or left room must not count against a later one.
        if self._presence_by_room.get(room.room) is room:
            room.handle_count -= 1

    @staticmethod
    def _notify_presence(rm: _PresenceRoom) -> None:
        """Wake any async iterator parked on ``rm.cond``."""

        async def _wake() -> None:
            async with rm.cond:
                rm.cond.notify_all()

        with contextlib.suppress(RuntimeError):
            asyncio.get_running_loop().create_task(_wake())

    # --- change feed (WebSocket push of the HTTP changes log) -------------

    def watch_changes(
        self,
        *,
        tables: list[str] | None = None,
        since: int | None = None,
        feed_epoch: str | None = None,
    ) -> ChangeFeed:
        """Stream committed document ops as ``async for batch in
        client.watch_changes(...)`` (each ``batch`` is a :class:`ChangeBatch`).

        ``since=None`` starts at the current head; ``since=N`` streams ops with
        ``seq > N``. ``feed_epoch`` (the HTTP feed's ``logId``) makes the server
        reject a cursor from a replaced database. Delivery is at-least-once: the
        client drops replays (``seq <= last seq`` within the epoch), re-sends
        ``feedSubscribe`` with the last seq on every reconnect, and acks a batch
        when the consumer asks for the next one. A server ``feedErr`` (e.g.
        ``CURSOR_EXPIRED``) raises :class:`RtDbError` from the iterator and is
        NOT retried; resync over the HTTP changes path. Closing the handle sends
        ``feedUnsubscribe``.
        """
        self._counter += 1
        feed = _Feed(
            feed_id=f"feed-{self._counter}",
            tables=list(tables or []),
            last_seq=since,
            epoch=feed_epoch,
        )
        _check_frame_size(_feed_subscribe_frame(feed))
        if self._state is ConnectionState.CLOSED:
            self._close_feed(feed)
            return ChangeFeed(self, feed)
        self._feeds[feed.feed_id] = feed
        if self._state is ConnectionState.CONNECTED:
            feed.joined = True
            self._post(_feed_subscribe_frame(feed))
        return ChangeFeed(self, feed)

    def _close_feed(self, feed: _Feed) -> None:
        if feed.closed:
            return
        feed.closed = True
        feed.queue.put_nowait(None)
        if (
            self._feeds.pop(feed.feed_id, None) is not None
            and feed.joined
            and self._state is ConnectionState.CONNECTED
        ):
            frame = _ClientFeedUnsubscribe(feed_id=feed.feed_id).model_dump_json(by_alias=True)
            with contextlib.suppress(RuntimeError):
                self._post(frame)

    def _on_feed_events(self, msg: Any) -> None:
        feed = self._feeds.get(msg.feed_id)
        if feed is None or feed.closed:
            return
        if feed.epoch is not None and feed.epoch != msg.feed_epoch:
            # Seqs from a different log are not comparable: restart the watermark.
            feed.last_seq = None
        feed.epoch = msg.feed_epoch
        floor = feed.last_seq
        ops = [op for op in msg.ops if floor is None or op.seq > floor]
        if ops:
            feed.last_seq = max(op.seq for op in ops)
            feed.queue.put_nowait(ChangeBatch(ops=ops, feed_epoch=msg.feed_epoch, head=msg.head))
        elif not msg.ops and (floor is None or msg.head > floor):
            # An empty frame (the subscribe confirmation, or a quiet page) means
            # nothing matching exists up to ``head``: pin the resume cursor so a
            # reconnect does not restart at a later head and skip the gap.
            feed.last_seq = msg.head

    def _on_feed_err(self, msg: Any) -> None:
        self._end_feed(msg.feed_id, _wire_error(msg.error))

    def _end_feed(self, feed_id: str, error: RtDbError) -> None:
        feed = self._feeds.pop(feed_id, None)
        if feed is None or feed.closed:
            return
        # Terminal: dropped from the registry so a reconnect never re-subscribes.
        feed.closed = True
        feed.queue.put_nowait(error)

    def _on_undecodable(self, raw: str | bytes) -> None:
        """Fail whatever waits on a reply that strict decoding refused (a newer
        server's error code or field). Unknown types and ids are ignored."""
        try:
            frame = json.loads(raw)
            tag = frame["type"]
            corr = frame[_REPLY_ID[tag]]
        except (ValueError, TypeError, KeyError):
            return
        if not isinstance(corr, str):
            return
        detail = frame.get("error")
        if isinstance(detail, dict):
            message = f"{detail.get('code')}: {detail.get('message')}"
        else:
            message = "the reply could not be decoded; the call may have been applied"
        error = RtDbError(ErrorCode.INTERNAL, message)
        if tag == "subscribeErr":
            sub = self._subs_by_id.get(corr)
            if sub is not None:
                self._end_sub(sub, error)
            return
        if tag == "feedErr":
            self._end_feed(corr, error)
            return
        pending: _MutPending | _SchedPending | _WfPending | None
        if _REPLY_ID[tag] == "mutId":
            pending = self._pending_mut.pop(corr, None)
            self._revert_overlays_for(corr)
        elif _REPLY_ID[tag] == "scheduleId":
            pending = self._pending_sched.pop(corr, None)
        else:
            pending = self._pending_wf.pop(corr, None)
        if pending is not None and not pending.future.done():
            pending.future.set_exception(error)

    def _reject_inflight(self, reason: str, code: ErrorCode = ErrorCode.INTERNAL) -> None:
        # Only in-flight (sent) entries die on a reconnectable drop; queued
        # entries survive so ``_flush_on_auth`` can resend them on reconnect.
        # Each rejected mutation's overlays are reverted too (a sent-but-unacked
        # mutate never gets a mutateOk/mutateErr, so the rollback must happen
        # here).
        for mp in list(self._pending_mut.values()):
            if mp.sent:
                self._pending_mut.pop(mp.id, None)
                self._revert_overlays_for(mp.id)
                if not mp.future.done():
                    mp.future.set_exception(RtDbError(code, reason))
        for sp in list(self._pending_sched.values()):
            if sp.sent:
                self._pending_sched.pop(sp.id, None)
                if not sp.future.done():
                    sp.future.set_exception(RtDbError(code, reason))
        for wp in list(self._pending_wf.values()):
            if wp.sent:
                self._pending_wf.pop(wp.id, None)
                if not wp.future.done():
                    wp.future.set_exception(RtDbError(code, reason))

    def _reject_all_pending(self, reason: str, code: ErrorCode = ErrorCode.INTERNAL) -> None:
        for mp in list(self._pending_mut.values()):
            if not mp.future.done():
                # Queued mutates also had overlays applied (the apply hook runs
                # in ``mutate`` before the entry is dispatched), so revert them.
                self._revert_overlays_for(mp.id)
                mp.future.set_exception(RtDbError(code, reason))
        self._pending_mut.clear()
        for sp in list(self._pending_sched.values()):
            if not sp.future.done():
                sp.future.set_exception(RtDbError(code, reason))
        self._pending_sched.clear()
        for wp in list(self._pending_wf.values()):
            if not wp.future.done():
                wp.future.set_exception(RtDbError(code, reason))
        self._pending_wf.clear()

    # --- optimistic updates -------------------------------------------
    #
    # When ``optimistic_updates=True``, a ``mutate`` overlays each matching
    # subscription's cached value BEFORE the frame is dispatched (caller-side,
    # so subscribers in other tasks see it before the caller awaits). The next
    # authoritative ``queryUpdate`` reconciles (server-wins, overlay cleared);
    # ``mutateOk`` without one, ``mutateErr``, a reconnectable drop and
    # ``close()`` roll the overlay back to ``server_last``. Off (the default) ⇒
    # byte-for-byte the pre-optimistic behavior: none of these hooks mutate
    # ``_Sub`` in a way a caller can observe.

    def _apply_optimistic(self, mut_id: str, txn_dict: dict[str, Any]) -> None:
        """For each live subscription whose projection base is known, project
        ``txn_dict`` onto the result it shows; for each non-decline projection, push the overlaid
        value through the sub immediately and record its ``query_id`` under
        ``mut_id`` in ``_overlays`` so a later rollback can find it."""
        now_ms = int(time.time() * 1000)
        steps = txn_dict.get("steps") or []
        touched: set[str] = set()
        for sub in self._subs_by_id.values():
            # By the flag: an overlay on a point read can itself be null.
            if sub.optimistic_active:
                base = sub.overlaid
            elif sub.server_last is not None:
                base = sub.server_last
            else:
                continue
            overlaid, did = _project_optimistic(sub.query, base, steps, now_ms)
            if not did:
                continue
            sub.optimistic_active = True
            sub.overlaid = overlaid
            sub.value = _reproject(sub, overlaid)
            sub.version += 1
            self._notify(sub)
            touched.add(sub.query_id)
        if touched:
            self._overlays[mut_id] = touched

    def _revert_overlay(self, query_id: str) -> None:
        """Revert one subscription's overlay: if one is active and a projection
        base exists, push the base back through the sub and clear the flag. No-op
        when no overlay is active (e.g. a ``queryUpdate`` already reconciled)."""
        sub = self._subs_by_id.get(query_id)
        if sub is None:
            return
        if sub.optimistic_active and sub.server_last is not None:
            sub.optimistic_active = False
            sub.overlaid = None
            sub.value = _reproject(sub, sub.server_last)
            sub.version += 1
            self._notify(sub)

    def _revert_overlays_for(self, mut_id: str) -> None:
        """Reverse-index revert: drop ``mut_id``'s entry from ``_overlays`` and
        revert every subscription it had overlaid. Called from ``mutateOk``,
        ``mutateErr`` and the reject paths."""
        qids = self._overlays.pop(mut_id, None)
        if not qids:
            return
        for qid in qids:
            self._revert_overlay(qid)

    def _set_state(self, state: ConnectionState) -> None:
        self._state = state


class Subscription:
    """A live query handle: latest value (``current()``), error (``error()``),
    and an async iterator that yields each new value as it arrives.

    Mirrors the TS/Rust clients' ``Subscription``. Unsubscribe via
    ``.unsubscribe()`` or by closing the async context manager. Multiple
    ``Subscription`` handles on the same query shape share one ``_Sub``; the
    server-side subscription lives until the last handle unsubscribes.
    """

    def __init__(self, client: RtDbClient, sub: _Sub) -> None:
        self._client = client
        self._sub = sub
        self._iter_version = 0
        self._released = False

    def current(self) -> Any | None:
        """Most recently delivered value, or ``None`` before the first update."""
        return self._sub.value

    def error(self) -> RtDbError | None:
        """The terminal error if ``subscribeErr`` arrived, else ``None``."""
        return self._sub.error

    def unsubscribe(self) -> None:
        """Drop this handle; sends the server ``unsubscribe`` when the last one leaves."""
        if self._released:
            return
        self._released = True
        self._client._decref(self._sub)

    async def __aenter__(self) -> Subscription:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.unsubscribe()

    def __aiter__(self) -> Subscription:
        # Reset so the iterator yields the current value (if any) first, then
        # each subsequent update.
        self._iter_version = 0
        return self

    async def __anext__(self) -> Any:
        sub = self._sub
        async with sub.cond:
            while sub.version <= self._iter_version and sub.error is None and not sub.closed:
                await sub.cond.wait()
        if sub.closed:
            raise StopAsyncIteration
        if sub.error is not None:
            raise sub.error
        self._iter_version = sub.version
        return sub.value


class Presence:
    """A presence-room handle (ENH-015): latest member list (``current()``),
    terminal error (``error()``), and an async iterator that yields each fresh
    snapshot. Mirrors :class:`Subscription`'s shape.

    ``unsubscribe()`` only detaches this listener — the room stays joined and
    subsequent snapshots keep routing to remaining handles. Call :meth:`leave`
    to release this join, or :meth:`RtDbClient.leave_presence` to leave the room
    for every handle (parity with
    the ts-client and rust-client). Closing the async context manager
    detaches the listener.
    """

    def __init__(self, client: RtDbClient, room: _PresenceRoom) -> None:
        self._client = client
        self._room = room
        self._iter_version = 0
        self._closed = False
        self._left = False

    def current(self) -> list[PresenceMember] | None:
        """Latest member list, or ``None`` before the first ``presenceSnapshot``."""
        return self._room.members

    def error(self) -> RtDbError | None:
        """The latest ``presenceErr``, else ``None``, cleared by the next
        snapshot. One that arrives before the first snapshot may have refused
        the join: an iterator waiting then raises it and releases this handle's
        join."""
        return self._room.error

    def unsubscribe(self) -> None:
        """Detach this listener; the room stays joined until ``leave_presence``."""
        if self._closed:
            return
        self._closed = True
        self._client._decref_presence(self._room)

    def leave(self) -> None:
        """Detach this listener and release its join, once. The room is left
        when no other live handle holds it. After a refused join this does
        nothing to a later join of the same room."""
        if self._left:
            return
        self._left = True
        self.unsubscribe()
        room = self._room
        if room.handle_count <= 0 and self._client._presence_by_room.get(room.room) is room:
            self._client.leave_presence(room.room)

    async def __aenter__(self) -> Presence:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.unsubscribe()

    def __aiter__(self) -> Presence:
        self._iter_version = 0
        return self

    async def __anext__(self) -> list[PresenceMember]:
        room = self._room
        if self._closed:
            raise StopAsyncIteration
        async with room.cond:
            failures = room.failures
            while (
                not self._closed
                and room.version <= self._iter_version
                and room.failures == failures
                and not room.failed
                and not room.closed
            ):
                await room.cond.wait()
        if self._closed or room.closed:
            raise StopAsyncIteration
        error = room.error if room.failed else None
        if room.failures != failures:
            error = room.failure
        if error is not None:
            # The server may still hold the membership: ending must release it.
            self.leave()
            raise error
        self._iter_version = room.version
        # current() is non-None here because version advanced past 0.
        return room.members or []


class ChangeFeed:
    """Handle returned by :meth:`RtDbClient.watch_changes`: an async iterator of
    :class:`ChangeBatch` and an async context manager. The previous batch is
    acked (``feedAck`` with its max seq) when the next one is requested, so a
    consumer that dies mid-batch gets it replayed. Closing sends
    ``feedUnsubscribe``."""

    def __init__(self, client: RtDbClient, feed: _Feed) -> None:
        self._client = client
        self._feed = feed
        self._pending_ack: int | None = None

    def close(self) -> None:
        """Stop the feed and send ``feedUnsubscribe`` (idempotent)."""
        self._client._close_feed(self._feed)

    unsubscribe = close

    async def __aenter__(self) -> ChangeFeed:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.close()

    def __aiter__(self) -> ChangeFeed:
        return self

    async def __anext__(self) -> ChangeBatch:
        feed = self._feed
        if self._pending_ack is not None:
            seq, self._pending_ack = self._pending_ack, None
            if not feed.closed and self._client._state is ConnectionState.CONNECTED:
                frame = _ClientFeedAck(feed_id=feed.feed_id, seq=seq).model_dump_json(by_alias=True)
                await self._client._send(frame)
        while True:
            item = await feed.queue.get()
            if item is None:
                feed.queue.put_nowait(None)  # keep later calls terminating
                raise StopAsyncIteration
            if isinstance(item, RtDbError):
                raise item
            self._pending_ack = max(op.seq for op in item.ops)
            return item


def _feed_subscribe_frame(feed: _Feed) -> str:
    return _ClientFeedSubscribe(
        feed_id=feed.feed_id,
        since=feed.last_seq,
        feed_epoch=feed.epoch,
        tables=feed.tables,
    ).model_dump_json(by_alias=True)


def _tag(msg: Any) -> str:
    return getattr(msg, "type", "")


def _positive_int(value: object) -> bool:
    """Whether ``value`` is an ``int`` above zero (``True`` is an ``int`` too)."""
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _presence_join_frame(room: str, state: Any | None) -> str:
    """Serialize a ``{type:"presence", room, state?}`` join frame (``state``
    omitted when ``None`` — the wire model's serializer drops it)."""
    return _ClientPresence(room=room, state=state).model_dump_json(by_alias=True)


def _reproject(sub: _Sub, overlaid: Any) -> Any:
    """Re-validate a raw overlaid value through the sub's ``model`` / ``terminal``
    so the overlay matches what ``_on_query_update`` would produce — typed model
    instances for a custom model, fresh dict copies for the default ``model=dict``
    (so a caller mutating ``sub.current()`` cannot corrupt the projection base).
    The try/except falls back to the raw value if a custom model rejects the
    overlaid doc (shouldn't happen, since the overlay derives from the same base
    the server validated). The broad catch is documented here and logged at
    exception level so a real pydantic-schema mismatch surfaces in logs rather
    than degrading silently to the raw value (QA-005)."""
    try:
        return parse_result(sub.model, sub.terminal, overlaid)
    except Exception:
        _logger.exception(
            "ws _reproject fallback: parse_result rejected an overlaid doc "
            "(terminal=%s); returning raw value",
            sub.terminal,
        )
        return overlaid


async def _safe_close(ws: Connection, code: int = 1000) -> None:
    with contextlib.suppress(Exception):
        await ws.close(code, "")


def _auth_frame(token: str, db: str) -> str:
    from .wire import PROTOCOL_VERSION, _ClientAuth

    return _ClientAuth(token=token, db=db, protocol_version=PROTOCOL_VERSION).model_dump_json(
        by_alias=True
    )


def _ping_frame() -> str:
    from .wire import _ClientPing

    return _ClientPing().model_dump_json(by_alias=True)


def _build_sched_frame(kind: str, sid: str, fields: dict[str, Any]) -> str:
    """Serialize a schedule-op frame for correlation id ``sid`` (``sch-{n}``)."""
    if kind == "schedule":
        return _ClientSchedule(
            schedule_id=sid,
            when=fields["when"],
            txn=fields["txn"].model_dump(by_alias=True, mode="json"),
            external=fields.get("external") or None,
        ).model_dump_json(by_alias=True)
    if kind == "cancel":
        return _ClientCancelSchedule(schedule_id=sid, id=fields["id"]).model_dump_json(
            by_alias=True
        )
    if kind == "pause":
        return _ClientPauseSchedule(schedule_id=sid, id=fields["id"]).model_dump_json(by_alias=True)
    if kind == "resume":
        return _ClientResumeSchedule(schedule_id=sid, id=fields["id"]).model_dump_json(
            by_alias=True
        )
    return _ClientListSchedules(schedule_id=sid).model_dump_json(by_alias=True)


def _build_wf_frame(kind: str, wid: str, fields: dict[str, Any]) -> str:
    """Serialize a workflow-op frame for correlation id ``wid`` (``wf-{n}``)."""
    if kind == "start":
        return _ClientStartWorkflow(workflow_id=wid, spec=fields["spec"]).model_dump_json(
            by_alias=True
        )
    if kind == "cancel":
        return _ClientCancelWorkflow(workflow_id=wid, id=fields["id"]).model_dump_json(
            by_alias=True
        )
    if kind == "signal":
        return _ClientSignalWorkflow(
            workflow_id=wid, id=fields["id"], name=fields["name"], payload=fields.get("payload")
        ).model_dump_json(by_alias=True)
    return _ClientListWorkflows(workflow_id=wid, status=fields.get("status")).model_dump_json(
        by_alias=True
    )


async def _default_connect(url: str) -> Connection:
    try:
        import websockets
        from websockets.exceptions import ConnectionClosed
    except ImportError as e:  # pragma: no cover
        raise ImportError(
            "websockets is required for RtDbClient: install with `pip install par-rt-db[ws]`"
        ) from e
    # The library default is 1 MiB; the server sends results up to 16 MiB, and a
    # refused frame would be refetched on every reconnect.
    raw = await websockets.connect(url, max_size=64 * 2**20)
    return _RealConn(raw, ConnectionClosed)


class _RealConn:
    """Adapts a ``websockets`` connection to the ``Connection`` protocol,
    translating ``ConnectionClosed`` into ``_PeerClosed``."""

    def __init__(self, raw: Any, closed_exc: type[BaseException]) -> None:
        self._raw = raw
        self._closed = closed_exc

    async def send(self, data: str) -> None:
        try:
            await self._raw.send(data)
        except self._closed as e:
            raise _PeerClosed(_ws_close_code(e), "") from e

    async def recv(self) -> str:
        try:
            return await self._raw.recv()
        except self._closed as e:
            raise _PeerClosed(_ws_close_code(e), "") from e

    async def close(self, code: int = 1000, reason: str = "") -> None:
        with contextlib.suppress(self._closed):
            await self._raw.close(code, reason)


def _ws_close_code(exc: BaseException) -> int:
    return int(getattr(exc, "code", 1000) or 1000)
