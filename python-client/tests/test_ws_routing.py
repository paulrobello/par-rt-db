"""No-socket unit tests for the reactive WS client (framing, backoff, dedup, routing)."""

import asyncio
import json

import pytest

from par_rt_db import AfterMs, Mutation, TableQuery, Transaction
from par_rt_db.errors import ErrorCode
from par_rt_db.wire import WorkflowSpec, WorkflowStepSpec
from par_rt_db.ws_client import (
    ConnectionState,
    RtDbClient,
    RtDbError,
    _backoff_delay,
    _canonical_key,
    _PeerClosed,
    _sync_url,
)


def test_sync_url_flips_scheme_and_appends_sync():
    assert _sync_url("http://localhost:8300") == "ws://localhost:8300/sync"
    assert _sync_url("https://rtdb.example.com") == "wss://rtdb.example.com/sync"
    assert _sync_url("ws://localhost:8300/") == "ws://localhost:8300/sync"
    assert _sync_url("wss://rtdb.example.com///") == "wss://rtdb.example.com/sync"


def test_canonical_key_is_order_independent():
    a = {"table": "items", "index": "by_x", "eq": [1]}
    b = {"index": "by_x", "eq": [1], "table": "items"}
    assert _canonical_key(a) == _canonical_key(b)


def test_canonical_key_distinguishes_different_shapes():
    assert _canonical_key({"table": "a"}) != _canonical_key({"table": "b"})


def test_backoff_delay_is_bounded_and_jittered():
    base, top = 0.5, 15.0
    # rand = 0.5 -> multiplier (0.5 + 0.5*0.5) = 0.75 of the raw cap.
    assert _backoff_delay(0, base, top, 0.5) == 0.375
    # attempt grows exponentially until capped at `top`; jitter in [0.5, 1.0] of raw.
    raw = min(top, base * (2**5))
    lo, hi = raw * 0.5, raw * 1.0
    assert lo <= _backoff_delay(5, base, top, 0.0) <= hi
    # never exceeds `top`.
    assert _backoff_delay(50, base, top, 1.0) <= top


# --- Connection-core tests (driver, handshake, reconnect, heartbeat) ----------
#
# Timing is driven with REAL asyncio timers + small config values + wait_for,
# not a fake clock. connect is injectable (FakeConn); random is injectable
# (deterministic jitter). sleep/now default to the stdlib implementations.


class FakeConn:
    """Stand-in Connection: records sent frames, lets tests feed inbound frames.

    Putting ``None`` on the inbox makes the next ``recv`` raise ``_PeerClosed``
    with this connection's ``close_code`` (how tests simulate a peer drop).
    """

    def __init__(self) -> None:
        self.sent: list[str] = []
        self._inbox: asyncio.Queue[str | None] = asyncio.Queue()
        self.close_code: int | None = None

    async def send(self, data: str) -> None:
        self.sent.append(data)

    async def recv(self) -> str:
        item = await self._inbox.get()
        if item is None:
            raise _PeerClosed(self.close_code or 1000, "")
        return item

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.close_code = code
        await self._inbox.put(None)

    async def deliver(self, frame: str) -> None:
        await self._inbox.put(frame)


async def _const_token() -> str:
    return "tok"


def make_client(conn: FakeConn, *, rand: float = 0.5, **kw: object) -> tuple[RtDbClient, list[str]]:
    """Wire a client to ``conn`` with small timers; returns (client, connect_calls)."""
    calls: list[str] = []

    async def _connect(url: str) -> FakeConn:
        calls.append(url)
        return conn

    defaults: dict[str, object] = {"heartbeat": 10.0, "backoff_base": 0.01, "backoff_max": 0.05}
    defaults.update(kw)
    client = RtDbClient(
        "http://x",
        "db",
        get_token=_const_token,
        connect=_connect,
        random=lambda: rand,
        **defaults,  # type: ignore[arg-type]
    )
    return client, calls


async def _drain(n: int = 16) -> None:
    """Yield to the event loop so the driver task makes progress."""
    for _ in range(n):
        await asyncio.sleep(0)


async def _wait_until(pred: object, timeout: float = 2.0) -> None:
    """Poll ``pred`` every ~5ms until truthy or ``timeout`` (raises on timeout)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():  # type: ignore[operator]
        if loop.time() >= deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(0.005)


async def test_connect_sends_auth_then_marks_connected():
    conn = FakeConn()
    client, _ = make_client(conn)
    try:
        await client.connect()
        await _drain()
        # The very first frame is the auth handshake.
        # ARC-013: the client now also sends `protocolVersion` on connect.
        assert json.loads(conn.sent[0]) == {
            "type": "auth",
            "token": "tok",
            "db": "db",
            "protocolVersion": 3,
        }
        assert client.status().state is ConnectionState.CONNECTING
        await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _drain()
        assert client.status().state is ConnectionState.CONNECTED
        status = client.status()
        assert status.user is not None
        assert status.user.kind == "machine"
    finally:
        await client.close()


@pytest.mark.parametrize("code", ["UNAUTHORIZED", "FORBIDDEN"])
async def test_credential_autherr_is_terminal_no_reconnect(code: str):
    conn = FakeConn()
    client, calls = make_client(conn)
    try:
        await client.connect()
        await conn.deliver(f'{{"type":"authErr","error":{{"code":"{code}","message":"no"}}}}')
        # The driver task exiting proves no redial can follow.
        assert client._task is not None
        await asyncio.wait_for(asyncio.shield(client._task), 2.0)
        assert client.status().state is ConnectionState.IDLE
        assert len(calls) == 1
    finally:
        await client.close()


async def test_non_credential_autherr_backs_off_then_redials():
    conn1 = FakeConn()
    conn2 = FakeConn()
    conns = [conn1, conn2]
    dials: list[int] = []
    sleeps: list[float] = []

    async def _connect(url: str) -> FakeConn:
        dials.append(len(sleeps))  # backoff waits seen before this dial
        return conns[len(dials) - 1]

    async def _sleep(delay: float) -> None:
        sleeps.append(delay)
        await asyncio.sleep(0)

    client = RtDbClient(
        "http://x",
        "db",
        get_token=_const_token,
        connect=_connect,
        random=lambda: 0.5,
        sleep=_sleep,
        heartbeat=0,  # the heartbeat loop shares ``sleep``
    )
    try:
        await client.connect()
        client.subscribe(TableQuery("items").collect())
        await conn1.deliver('{"type":"authErr","error":{"code":"RATE_LIMITED","message":"slow"}}')
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        assert dials == [0, 1]
        assert sleeps[0] > 0
        assert conn1.close_code is not None

        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"subscribe"' in f for f in conn2.sent))
        assert client.status().state is ConnectionState.CONNECTED
    finally:
        await client.close()


async def test_silent_handshake_times_out_and_redials(monkeypatch: pytest.MonkeyPatch):
    """A socket that stays open and never answers ``auth`` is a transient failure."""
    monkeypatch.setattr("par_rt_db.ws_client._AUTH_DEADLINE", 0.2)
    conn1 = FakeConn()
    conn2 = FakeConn()
    conns = [conn1, conn2]
    dials: list[str] = []
    sleeps: list[float] = []

    async def _connect(url: str) -> FakeConn:
        dials.append(url)
        return conns[len(dials) - 1]

    async def _sleep(delay: float) -> None:
        sleeps.append(delay)
        await asyncio.sleep(0)

    # Queued up front: the short deadline also applies to the second handshake.
    await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
    client = RtDbClient(
        "http://x",
        "db",
        get_token=_const_token,
        connect=_connect,
        random=lambda: 0.5,
        sleep=_sleep,
        heartbeat=0,  # the heartbeat loop shares ``sleep``
    )
    try:
        await client.connect()
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED, timeout=1.0)
        assert len(dials) == 2
        assert len(sleeps) == 1 and sleeps[0] > 0
        assert conn1.close_code is not None
    finally:
        await client.close()


@pytest.mark.parametrize("rejection", ["authErr", "close4401"])
async def test_connect_revives_driver_after_credential_rejection(rejection: str):
    conn1 = FakeConn()
    conn2 = FakeConn()
    conns = [conn1, conn2]
    dials: list[str] = []
    token = "bad"

    async def _get_token() -> str:
        return token

    async def _connect(url: str) -> FakeConn:
        dials.append(url)
        return conns[len(dials) - 1]

    client = RtDbClient("http://x", "db", get_token=_get_token, connect=_connect)
    try:
        await client.connect()
        client.subscribe(TableQuery("items").collect())
        if rejection == "authErr":
            await conn1.deliver('{"type":"authErr","error":{"code":"UNAUTHORIZED","message":"no"}}')
        else:
            await conn1.deliver('{"type":"authOk","user":{"kind":"machine"}}')
            await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
            conn1.close_code = 4401
            await conn1._inbox.put(None)
        assert client._task is not None
        await asyncio.wait_for(asyncio.shield(client._task), 2.0)
        assert client.status().state is ConnectionState.IDLE

        token = "good"
        await client.connect()
        await _wait_until(lambda: len(conn2.sent) >= 1)
        assert json.loads(conn2.sent[0])["token"] == "good"
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"subscribe"' in f for f in conn2.sent))
        assert client.status().state is ConnectionState.CONNECTED

        # A running driver makes connect() a no-op.
        await client.connect()
        await _drain()
        assert len(dials) == 2
    finally:
        await client.close()


async def test_revival_rejects_calls_queued_under_the_rejected_credential():
    """Nothing queued before the revival is sent under the credential that
    replaces the rejected one."""
    conn1 = FakeConn()
    conn2 = FakeConn()
    conns = [conn1, conn2]
    dials: list[str] = []
    token = "bad"

    async def _get_token() -> str:
        return token

    async def _connect(url: str) -> FakeConn:
        dials.append(url)
        return conns[len(dials) - 1]

    client = RtDbClient("http://x", "db", get_token=_get_token, connect=_connect)
    try:
        await client.connect()
        await conn1.deliver('{"type":"authErr","error":{"code":"UNAUTHORIZED","message":"no"}}')
        assert client._task is not None
        await asyncio.wait_for(asyncio.shield(client._task), 2.0)

        # Made while the driver is stopped, so it is queued unsent.
        queued = asyncio.create_task(client.mutate(_insert_txn()))
        await _drain()
        assert not queued.done()

        token = "good"
        await client.connect()
        with pytest.raises(RtDbError) as ei:
            await asyncio.wait_for(queued, 1.0)
        assert ei.value.message == "connection reset for re-authentication"
        await _wait_until(lambda: len(conn2.sent) >= 1)
        assert json.loads(conn2.sent[0])["token"] == "good"
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _drain()
        assert not any('"type":"mutate"' in f for f in conn2.sent)
    finally:
        await client.close()


async def test_connect_after_close_keeps_the_client_closed():
    """``close()`` is final: ``connect()`` does not revive a closed client."""
    conn1 = FakeConn()
    dials: list[str] = []

    async def _connect(url: str) -> FakeConn:
        dials.append(url)
        return conn1

    client = RtDbClient("http://x", "db", get_token=_const_token, connect=_connect)
    await client.connect()
    await _drain()
    assert len(dials) == 1
    await client.close()
    assert client.status().state is ConnectionState.CLOSED

    await client.connect()
    await _drain()
    assert len(dials) == 1
    assert client.status().state is ConnectionState.CLOSED


async def test_reconnectable_close_schedules_backoff():
    conn1 = FakeConn()
    conn2 = FakeConn()
    client, calls = make_client(conn1, rand=0.5)
    try:
        await client.connect()
        await _drain()
        await conn1.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _drain()
        assert client.status().state is ConnectionState.CONNECTED

        # Swap the connect factory so the reconnect opens a fresh socket.
        async def _connect2(url: str) -> FakeConn:
            calls.append(url)
            return conn2

        client._connect = _connect2

        # Peer drops with a reconnectable (non-4401) close code.
        conn1.close_code = 4000
        await conn1._inbox.put(None)
        await _wait_until(lambda: client.status().state is ConnectionState.RECONNECTING)
        # A new auth frame eventually appears on the second socket (reconnect worked).
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        assert len(calls) == 2
    finally:
        await client.close()


async def test_unauthenticated_drive_backs_off_not_busy_spins():
    """While get_token returns None, _drive applies backoff, not sleep(0).

    Regression guard for ARC-128: the unauthenticated _drive path previously
    called asyncio.sleep(0) in a tight loop while the token was None, instead
    of using the same jittered exponential backoff the reconnect path uses.
    """
    sleeps: list[float] = []

    async def _recording_sleep(delay: float) -> None:
        sleeps.append(delay)
        await asyncio.sleep(0)

    async def _always_none() -> str | None:
        return None

    conn = FakeConn()
    calls: list[str] = []

    async def _connect(url: str) -> FakeConn:
        calls.append(url)
        return conn

    client = RtDbClient(
        "http://x",
        "db",
        get_token=_always_none,
        heartbeat=10.0,
        backoff_base=0.01,
        backoff_max=0.05,
        connect=_connect,
        random=lambda: 0.5,
        sleep=_recording_sleep,
    )
    await client.connect()
    await _drain(20)
    await client.close()

    # The driver never opened a socket (no token), but it did sleep with
    # backoff on each iteration — never sleep(0).
    assert len(sleeps) >= 2, f"expected >=2 backoff sleeps, got {sleeps}"
    assert all(d > 0 for d in sleeps), f"expected backoff > 0, got {sleeps}"
    assert calls == [], "no socket should be opened while token is None"


async def test_pong_resets_liveness():
    conn = FakeConn()
    client, _ = make_client(conn, heartbeat=0.05)
    try:
        await client.connect()
        await _drain()
        await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _drain()
        assert client.status().state is ConnectionState.CONNECTED

        # A pong resets the liveness deadline; the first heartbeat ping fires.
        await conn.deliver('{"type":"pong"}')
        await _wait_until(lambda: any('"type":"ping"' in f for f in conn.sent))
        assert client.status().state is ConnectionState.CONNECTED

        # Refresh liveness and confirm a SECOND ping fires — without the pong
        # the heartbeat loop would have closed the socket at 2*heartbeat.
        await conn.deliver('{"type":"pong"}')
        await _wait_until(lambda: sum('"type":"ping"' in f for f in conn.sent) >= 2)
        assert client.status().state is ConnectionState.CONNECTED
    finally:
        await client.close()


async def test_unrecognized_frame_type_does_not_trigger_reconnect():
    """An unrecognized ServerMessage `type` is tolerated, matching the other
    four clients (ts/rust/swift/go all silently skip an unmatched frame).

    Regression guard: python-client's `_read_loop` previously let the
    pydantic `ValidationError` from an unknown discriminator propagate up
    through the broad outer `except Exception`, which scheduled a
    reconnect — so every additive, forward-compatible server frame this
    project ships puts an already-deployed python client into a reconnect
    loop on the next unrecognized frame.
    """
    conn = FakeConn()
    client = await _connected(conn)
    try:
        await conn.deliver('{"type":"somethingFuture","payload":{"x":1}}')
        await _drain()
        assert client.status().state is ConnectionState.CONNECTED

        # The read loop keeps processing later valid frames.
        await conn.deliver('{"type":"pong"}')
        await _drain()
        assert client.status().state is ConnectionState.CONNECTED
    finally:
        await client.close()


# --- Subscription tests (Task 3) ----------------------------------------
#
# Drive a connected client with ``await conn.deliver(frame)`` then ``_drain()``
# so the read loop progresses, then assert on ``sub.current()``/``sub.error()``
# or on frames recorded in ``conn.sent``.


async def _connected(conn: FakeConn) -> RtDbClient:
    """Make a client, connect, and complete the auth handshake."""
    client, _ = make_client(conn)
    await client.connect()
    await _drain()
    await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
    await _drain()
    assert client.status().state is ConnectionState.CONNECTED
    return client


def _qid(conn: FakeConn, typ: str) -> str:
    """Extract the queryId the client assigned from a recorded frame."""
    for f in conn.sent:
        d = json.loads(f)
        if d.get("type") == typ:
            return d["queryId"]
    raise AssertionError(f"no frame of type {typ}")


async def test_subscribe_sends_frame_and_delivers_first_value():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        sub = client.subscribe(TableQuery("items").collect())
        await _drain()
        # (1) subscribe() while connected sends exactly one subscribe frame.
        assert any('"type":"subscribe"' in f for f in conn.sent)
        # current() is None until the first queryUpdate lands.
        assert sub.current() is None

        qid = _qid(conn, "subscribe")
        await conn.deliver('{"type":"queryUpdate","queryId":"' + qid + '","result":[]}')
        await _drain()
        # An empty collect result parses to [].
        assert sub.current() == []

        # The async iterator yields that first value.
        got = None
        async for value in sub:
            got = value
            break
        assert got == []
    finally:
        await client.close()


async def test_subscribe_err_raises_from_iterator_and_exposes_error():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        sub = client.subscribe(TableQuery("items").collect())
        await _drain()
        qid = _qid(conn, "subscribe")
        await conn.deliver(
            '{"type":"subscribeErr","queryId":"'
            + qid
            + '","error":{"code":"BAD_REQUEST","message":"bad index"}}'
        )
        await _drain()

        # sub.error() is an RtDbError carrying the envelope.
        err = sub.error()
        assert isinstance(err, RtDbError)
        assert err.message == "bad index"

        # async-for over the sub raises RtDbError.
        with pytest.raises(RtDbError):
            async for _ in sub:
                pass

        # The shape is removed: a subsequent reconnect does NOT resend it.
        conn2 = FakeConn()

        async def _connect2(url: str) -> FakeConn:
            return conn2

        client._connect = _connect2
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
        await _drain(20)
        assert not any('"type":"subscribe"' in f for f in conn2.sent)
    finally:
        await client.close()


async def test_identical_queries_share_one_subscription():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        s1 = client.subscribe(TableQuery("items").collect())
        s2 = client.subscribe(TableQuery("items").collect())
        await _drain()
        # (3) Two identical shapes dedup to exactly one subscribe frame.
        subscribe_frames = [f for f in conn.sent if '"type":"subscribe"' in f]
        assert len(subscribe_frames) == 1

        s1.unsubscribe()
        await _drain()
        # First unsubscribe still leaves one listener -> no frame yet.
        assert not any('"type":"unsubscribe"' in f for f in conn.sent)

        s2.unsubscribe()
        await _drain()
        # The last unsubscribe sends the unsubscribe frame.
        assert any('"type":"unsubscribe"' in f for f in conn.sent)
    finally:
        await client.close()


async def test_reconnect_resubscribes_active_queries():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        client.subscribe(TableQuery("items").collect())
        await _drain()
        assert any('"type":"subscribe"' in f for f in conn.sent)

        # (4) Force a reconnectable drop; the active query is re-subscribed on
        # the new socket after the handshake completes.
        conn2 = FakeConn()

        async def _connect2(url: str) -> FakeConn:
            return conn2

        client._connect = _connect2
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"subscribe"' in f for f in conn2.sent))
        assert client.status().state is ConnectionState.CONNECTED
    finally:
        await client.close()


# --- Mutate + schedule ops (Task 4) -------------------------------------
#
# At-most-once contract: a mutate/schedule frame is sent once when connected
# (marked in-flight) and resolved by the matching server ack/ok/err. On a
# reconnectable drop only in-flight entries are rejected; queued entries
# (created while disconnected) survive and flush on the next authOk.


def _insert_txn() -> Transaction:
    """A trivial one-step insert transaction used across the mutate tests."""
    return Mutation.builder().insert("items", {"_id": "i1", "n": 1}).build()


def _id(conn: FakeConn, typ: str) -> str:
    """Read the correlation id (mutId / scheduleId) the client assigned."""
    key = {"mutate": "mutId", "schedule": "scheduleId", "cancelSchedule": "scheduleId"}[typ]
    for f in conn.sent:
        d = json.loads(f)
        if d.get("type") == typ:
            return d[key]
    raise AssertionError(f"no frame of type {typ}")


async def test_mutate_resolves_on_mutate_ok():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        task = asyncio.create_task(client.mutate(_insert_txn()))
        await _drain()
        mid = _id(conn, "mutate")
        # StepResult insert shape is ``{"id"}`` (no ``op`` — see http_client tests).
        await conn.deliver('{"type":"mutateOk","mutId":"' + mid + '","results":[{"id":"i1"}]}')
        await _drain()
        results = await asyncio.wait_for(task, 1.0)
        assert results[0] is not None
        assert results[0].model_dump()["id"] == "i1"
    finally:
        await client.close()


async def test_mutate_rejects_on_mutate_err():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        task = asyncio.create_task(client.mutate(_insert_txn()))
        await _drain()
        mid = _id(conn, "mutate")
        await conn.deliver(
            '{"type":"mutateErr","mutId":"'
            + mid
            + '","error":{"code":"NOT_FOUND","message":"no table"}}'
        )
        await _drain()
        with pytest.raises(RtDbError):
            await asyncio.wait_for(task, 1.0)
    finally:
        await client.close()


async def test_inflight_mutate_rejected_on_drop():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        # One in-flight mutate (sent), then a reconnectable drop.
        inflight = asyncio.create_task(client.mutate(_insert_txn()))
        await _drain()
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _drain()
        with pytest.raises(RtDbError):
            await asyncio.wait_for(inflight, 1.0)
    finally:
        await client.close()


async def test_queued_mutate_survives_drop_flushes_on_reconnect():
    conn1 = FakeConn()
    client, _ = make_client(conn1)
    try:
        await client.connect()
        await _drain()
        await conn1.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _drain()
        assert client.status().state is ConnectionState.CONNECTED

        # Swap to a gated connect so the reconnect parks inside _connect (state
        # CONNECTING) while we queue a mutate from a disconnected state.
        conn2 = FakeConn()
        gate = asyncio.Event()

        async def _gated_connect2(url: str) -> FakeConn:
            await gate.wait()
            return conn2

        client._connect = _gated_connect2
        conn1.close_code = 4000
        await conn1._inbox.put(None)
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTING)

        queued = asyncio.create_task(client.mutate(_insert_txn()))
        await _drain()
        # Not sent yet — the entry is queued (sent=False).
        assert not any('"type":"mutate"' in f for f in conn2.sent)

        # Release the reconnect; the queued frame flushes right after authOk.
        gate.set()
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"mutate"' in f for f in conn2.sent))
        mid = _id(conn2, "mutate")
        await conn2.deliver('{"type":"mutateOk","mutId":"' + mid + '","results":[{"id":"i1"}]}')
        results = await asyncio.wait_for(queued, 1.0)
        assert results[0] is not None
        assert results[0].model_dump()["id"] == "i1"
        assert client.status().state is ConnectionState.CONNECTED
    finally:
        await client.close()


async def test_schedule_lifecycle():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        # ScheduleWhen is a pydantic discriminated union (tagged on "type"),
        # not a tuple — build the afterMs variant directly.
        sch = asyncio.create_task(client.schedule(_insert_txn(), AfterMs(ms=100)))
        await _drain()
        sid = _id(conn, "schedule")
        await conn.deliver('{"type":"scheduleOk","scheduleId":"' + sid + '","id":"job-1"}')
        job_id = await asyncio.wait_for(sch, 1.0)
        assert job_id == "job-1"

        cancel = asyncio.create_task(client.cancel_schedule("job-1"))
        await _drain()
        ack_sid = _id(conn, "cancelSchedule")
        await conn.deliver('{"type":"scheduleAck","scheduleId":"' + ack_sid + '","ok":true}')
        assert await asyncio.wait_for(cancel, 1.0) is True
    finally:
        await client.close()


async def test_schedule_ack_error_envelope_rejects():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        cancel = asyncio.create_task(client.cancel_schedule("job-gone"))
        await _drain()
        await conn.deliver(
            '{"type":"scheduleAck","scheduleId":"'
            + _id(conn, "cancelSchedule")
            + '","ok":false,"error":{"code":"NOT_FOUND","message":"missing job"}}'
        )
        with pytest.raises(RtDbError) as ei:
            await asyncio.wait_for(cancel, 1.0)
        assert ei.value.code is ErrorCode.NOT_FOUND
    finally:
        await client.close()


async def test_schedule_ack_bare_no_op_resolves_false():
    # Bare ok:false (no error envelope) = unknown/terminal job id: the
    # server's legit no-op cancel (ws.rs maps the scheduler's Ok(bool) =>
    # (ok, None)). The future resolves False — it must NOT raise a synthetic
    # INTERNAL error.
    conn = FakeConn()
    client = await _connected(conn)
    try:
        cancel = asyncio.create_task(client.cancel_schedule("job-done"))
        await _drain()
        await conn.deliver(
            '{"type":"scheduleAck","scheduleId":"' + _id(conn, "cancelSchedule") + '","ok":false}'
        )
        assert await asyncio.wait_for(cancel, 1.0) is False
    finally:
        await client.close()


# --- FM-29: workflow frames ---------------------------------------------------


def _wf_id(conn: FakeConn, typ: str) -> str:
    """Read the correlation id (workflowId) the client assigned."""
    for f in conn.sent:
        d = json.loads(f)
        if d.get("type") == typ:
            return d["workflowId"]
    raise AssertionError(f"no frame of type {typ}")


def _wf_spec() -> WorkflowSpec:
    txn = _insert_txn()
    return WorkflowSpec(name="drip", steps=[WorkflowStepSpec(txn=txn.model_dump(by_alias=True))])


_WF_INFO = (
    '{"id":"wf-1","name":"drip","status":"pending","currentStep":0,'
    '"stepCount":1,"attempts":0,"createdAt":100,"updatedAt":100}'
)


async def test_workflow_lifecycle():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        start = asyncio.create_task(client.start_workflow(_wf_spec()))
        await _drain()
        # The startWorkflow frame carries the spec under "spec" (camelCase step
        # policy keys) with the client-assigned workflowId correlation key.
        sent = json.loads([f for f in conn.sent if '"startWorkflow"' in f][0])
        assert sent["workflowId"] == _wf_id(conn, "startWorkflow")
        assert sent["spec"]["name"] == "drip"
        assert sent["spec"]["steps"][0]["txn"]["steps"][0]["op"] == "insert"
        await conn.deliver(
            '{"type":"startWorkflowOk","workflowId":"'
            + _wf_id(conn, "startWorkflow")
            + '","info":'
            + _WF_INFO
            + "}"
        )
        info = await asyncio.wait_for(start, 1.0)
        assert info.id == "wf-1" and info.step_count == 1

        listed = asyncio.create_task(client.list_workflows())
        await _drain()
        await conn.deliver(
            '{"type":"listWorkflowsOk","workflowId":"'
            + _wf_id(conn, "listWorkflows")
            + '","workflows":['
            + _WF_INFO
            + "]}"
        )
        rows = await asyncio.wait_for(listed, 1.0)
        assert [r.id for r in rows] == ["wf-1"]

        cancel = asyncio.create_task(client.cancel_workflow("wf-1"))
        await _drain()
        await conn.deliver(
            '{"type":"workflowAck","workflowId":"' + _wf_id(conn, "cancelWorkflow") + '","ok":true}'
        )
        assert await asyncio.wait_for(cancel, 1.0) is True
    finally:
        await client.close()


async def test_list_workflows_with_status_sends_filter():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        listed = asyncio.create_task(client.list_workflows(status="failed"))
        await _drain()
        sent = json.loads([f for f in conn.sent if '"listWorkflows"' in f][0])
        assert sent["status"] == "failed"
        await conn.deliver(
            '{"type":"listWorkflowsOk","workflowId":"' + sent["workflowId"] + '","workflows":[]}'
        )
        assert await asyncio.wait_for(listed, 1.0) == []
    finally:
        await client.close()


async def test_workflow_ack_false_raises():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        cancel = asyncio.create_task(client.cancel_workflow("wf-gone"))
        await _drain()
        await conn.deliver(
            '{"type":"workflowAck","workflowId":"'
            + _wf_id(conn, "cancelWorkflow")
            + '","ok":false,"error":{"code":"NOT_FOUND","message":"no run"}}'
        )
        with pytest.raises(RtDbError) as ei:
            await asyncio.wait_for(cancel, 1.0)
        assert ei.value.code is ErrorCode.NOT_FOUND
    finally:
        await client.close()


async def test_workflow_ack_bare_no_op_resolves_false():
    # Bare ok:false (no error envelope) = unknown/terminal run: the server's
    # legit no-op cancel (ws.rs maps workflows::cancel Ok(ok) => (ok, None)).
    # The promise resolves False — it must NOT raise a synthetic error.
    conn = FakeConn()
    client = await _connected(conn)
    try:
        cancel = asyncio.create_task(client.cancel_workflow("wf-done"))
        await _drain()
        await conn.deliver(
            '{"type":"workflowAck","workflowId":"'
            + _wf_id(conn, "cancelWorkflow")
            + '","ok":false}'
        )
        assert await asyncio.wait_for(cancel, 1.0) is False
    finally:
        await client.close()


async def test_start_workflow_err_rejects():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        start = asyncio.create_task(client.start_workflow(_wf_spec()))
        await _drain()
        await conn.deliver(
            '{"type":"startWorkflowErr","workflowId":"'
            + _wf_id(conn, "startWorkflow")
            + '","error":{"code":"BAD_REQUEST","message":"empty steps"}}'
        )
        with pytest.raises(RtDbError) as ei:
            await asyncio.wait_for(start, 1.0)
        assert ei.value.code is ErrorCode.BAD_REQUEST
    finally:
        await client.close()


async def test_signal_workflow_sends_frame_and_resolves_on_ack():
    conn = FakeConn()
    client = await _connected(conn)
    try:
        signal = asyncio.create_task(client.signal_workflow("wf-1", "approve", {"ok": True}))
        await _drain()
        # The signalWorkflow frame's field spellings are load-bearing: the
        # correlation key, the run id, the signal name, and the payload (the
        # ack reuses workflowAck).
        sent = json.loads([f for f in conn.sent if '"signalWorkflow"' in f][0])
        assert sent["type"] == "signalWorkflow"
        assert sent["workflowId"] == _wf_id(conn, "signalWorkflow")
        assert sent["id"] == "wf-1"
        assert sent["name"] == "approve"
        assert sent["payload"] == {"ok": True}
        await conn.deliver(
            '{"type":"workflowAck","workflowId":"' + _wf_id(conn, "signalWorkflow") + '","ok":true}'
        )
        assert await asyncio.wait_for(signal, 1.0) is True

        # A bare-name signal omits the payload entirely (each call assigns a
        # fresh correlation id — ack the one THIS frame carried).
        bare = asyncio.create_task(client.signal_workflow("wf-1", "approve"))
        await _drain()
        sent_bare = json.loads([f for f in conn.sent if '"signalWorkflow"' in f][-1])
        assert "payload" not in sent_bare
        await conn.deliver(
            '{"type":"workflowAck","workflowId":"'
            + sent_bare["workflowId"]
            + '","ok":false,"error":{"code":"CONFLICT",'
            '"message":"workflow is not waiting for a signal"}}'
        )
        with pytest.raises(RtDbError) as ei:
            await asyncio.wait_for(bare, 1.0)
        assert ei.value.code is ErrorCode.CONFLICT
    finally:
        await client.close()


async def test_a_reply_that_cannot_be_decoded_fails_its_call_and_ends_its_subscription():
    conn = FakeConn()
    client, _ = make_client(conn, heartbeat=0)
    try:
        await client.connect()
        await _wait_until(lambda: conn.sent, timeout=60)
        await conn._inbox.put('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED, timeout=60)
        sub = client.subscribe(TableQuery("t"))
        calls = [
            asyncio.create_task(client.mutate(Mutation.builder().insert("t", {}).build()))
            for _ in range(2)
        ]
        await _wait_until(lambda: len(conn.sent) >= 4, timeout=60)
        ids = [f["mutId"] for f in map(json.loads, conn.sent) if f["type"] == "mutate"]
        qid = next(f["queryId"] for f in map(json.loads, conn.sent) if f["type"] == "subscribe")
        error = {"code": "BRAND_NEW_CODE", "message": "why"}
        for frame in (
            {"type": "brandNewFrame", "mutId": ids[0]},
            {"type": "mutateOk", "mutId": ids[0], "results": [], "newField": 1},
            {"type": "mutateErr", "mutId": ids[1], "error": error, "newField": 1},
            {"type": "subscribeErr", "queryId": qid, "error": error, "newField": 1},
        ):
            await conn._inbox.put(json.dumps(frame))
        ok, err = await asyncio.wait_for(asyncio.gather(*calls, return_exceptions=True), 60)
        assert isinstance(ok, RtDbError) and isinstance(err, RtDbError)
        assert ok.code == err.code == ErrorCode.INTERNAL
        assert "may have been applied" in ok.message
        assert err.message == "BRAND_NEW_CODE: why"
        with pytest.raises(RtDbError) as ended:
            await asyncio.wait_for(sub.__aiter__().__anext__(), 60)
        assert ended.value.message == "BRAND_NEW_CODE: why"
        assert client.status().state is ConnectionState.CONNECTED
    finally:
        await client.close()


@pytest.mark.parametrize(
    ("authed", "frame", "close", "code"),
    [
        (True, "FORBIDDEN", 4401, "FORBIDDEN"),
        (True, "UNAUTHORIZED", 4401, "UNAUTHORIZED"),
        (True, None, 4401, "UNAUTHORIZED"),
        (True, None, 4000, "INTERNAL"),
        (False, "FORBIDDEN", None, "FORBIDDEN"),
        (False, None, 4401, "UNAUTHORIZED"),
    ],
)
async def test_a_refused_call_names_the_rejection_code(
    authed: bool, frame: str | None, close: int | None, code: str
):
    conn = FakeConn()
    client, _ = make_client(conn)
    try:
        await client.connect()
        if authed:
            await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
            await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED, 30)
        task = asyncio.create_task(client.mutate(Mutation.builder().delete("items", "a").build()))
        await _wait_until(lambda: client._pending_mut, 30)
        if authed:
            await _wait_until(lambda: any('"type":"mutate"' in f for f in conn.sent), 30)
        if frame is not None:
            error = '{"code":"' + frame + '","message":"no"}'
            await conn.deliver('{"type":"authErr","error":' + error + "}")
        if close is not None:
            conn.close_code = close
            await conn._inbox.put(None)
        with pytest.raises(RtDbError) as refused:
            await asyncio.wait_for(task, 30)
        assert refused.value.code == code
    finally:
        await client.close()
