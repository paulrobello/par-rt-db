"""ENH-015 presence: wire round-trip + reactive ``RtDbClient`` method tests.

Mirrors ``tests/test_ws_routing.py``'s no-socket style (``FakeConn`` + injected
connect). Wire-shape tests assert the exact camelCase bytes the four clients
agree on (server ``protocol.rs`` is the source of truth).
"""

import asyncio
import json
from typing import Any

import pytest
from pydantic import TypeAdapter

from par_rt_db.wire import (
    ClientMessage,
    PresenceMember,
    ServerMessage,
)
from par_rt_db.ws_client import (
    ConnectionState,
    RtDbClient,
    RtDbError,
    _PeerClosed,
)

# --- Wire round-trip: client -> server --------------------------------------


def test_presence_join_omits_state_when_none() -> None:
    """`{type:"presence", room}` — `state` omitted when None (server parity)."""
    adapter = TypeAdapter(ClientMessage)
    msg = adapter.validate_python({"type": "presence", "room": "doc:1"})
    assert msg.model_dump(by_alias=True, mode="json") == {"type": "presence", "room": "doc:1"}


def test_presence_join_includes_state_when_present() -> None:
    """`{type:"presence", room, state}` — state carried when not None."""
    adapter = TypeAdapter(ClientMessage)
    msg = adapter.validate_python({"type": "presence", "room": "doc:1", "state": {"x": 3, "y": 4}})
    assert msg.model_dump(by_alias=True, mode="json") == {
        "type": "presence",
        "room": "doc:1",
        "state": {"x": 3, "y": 4},
    }


def test_presence_state_always_carries_state() -> None:
    adapter = TypeAdapter(ClientMessage)
    msg = adapter.validate_python(
        {"type": "presenceState", "room": "doc:1", "state": {"typing": True}}
    )
    assert msg.model_dump(by_alias=True, mode="json") == {
        "type": "presenceState",
        "room": "doc:1",
        "state": {"typing": True},
    }


def test_presence_state_ttl_omitted_when_none() -> None:
    """ENH-015 ttl follow-up: ``ttlMs`` is omitted from the wire when ``None``
    (mirrors the server's ``skip_serializing_if``). A bare ``presenceState``
    frame round-trips to exactly ``{type, room, state}``."""
    from par_rt_db.wire import _ClientPresenceState

    frame = _ClientPresenceState(room="doc:1", state={"typing": True})
    dumped = json.loads(frame.model_dump_json(by_alias=True))
    assert dumped == {"type": "presenceState", "room": "doc:1", "state": {"typing": True}}
    assert "ttlMs" not in dumped


def test_presence_state_ttl_carried_when_set() -> None:
    """ENH-015 ttl follow-up: ``ttl_ms=3000`` serializes as ``ttlMs: 3000``."""
    from par_rt_db.wire import _ClientPresenceState

    frame = _ClientPresenceState(room="doc:1", state={"typing": True}, ttl_ms=3000)
    dumped = json.loads(frame.model_dump_json(by_alias=True))
    assert dumped == {
        "type": "presenceState",
        "room": "doc:1",
        "state": {"typing": True},
        "ttlMs": 3000,
    }


def test_presence_state_ttl_accepts_camel_alias_on_parse() -> None:
    """``populate_by_name=True`` + ``alias_generator=to_camel`` lets the wire
    form ``ttlMs`` parse back into ``ttl_ms`` (round-trip parity)."""
    adapter = TypeAdapter(ClientMessage)
    msg = adapter.validate_python(
        {"type": "presenceState", "room": "doc:1", "state": {}, "ttlMs": 250}
    )
    assert msg.model_dump(by_alias=True, mode="json") == {
        "type": "presenceState",
        "room": "doc:1",
        "state": {},
        "ttlMs": 250,
    }


def test_leave_presence_is_room_only() -> None:
    adapter = TypeAdapter(ClientMessage)
    msg = adapter.validate_python({"type": "leavePresence", "room": "doc:1"})
    assert msg.model_dump(by_alias=True, mode="json") == {"type": "leavePresence", "room": "doc:1"}


# --- Wire round-trip: server -> client --------------------------------------


def test_presence_snapshot_round_trips_members() -> None:
    """`presenceSnapshot` carries `members: PresenceMember[]` (camelCase)."""
    adapter = TypeAdapter[Any](ServerMessage)
    raw = {
        "type": "presenceSnapshot",
        "room": "doc:1",
        "members": [
            {
                "connectionId": "c1",
                "user": {"kind": "user", "email": "a@b.com", "name": "A"},
                "state": {"x": 1},
            },
            {
                "connectionId": "c2",
                "user": {"kind": "machine"},
                "state": None,
            },
        ],
    }
    msg = adapter.validate_python(raw)
    dumped = msg.model_dump(by_alias=True, mode="json")
    assert dumped["type"] == "presenceSnapshot"
    assert dumped["room"] == "doc:1"
    assert dumped["members"][0] == {
        "connectionId": "c1",
        "user": {"kind": "user", "email": "a@b.com", "name": "A"},
        "state": {"x": 1},
    }
    # state is always present on the wire (None -> null), mirrors the server.
    assert dumped["members"][1] == {
        "connectionId": "c2",
        "user": {"kind": "machine", "email": None, "name": None},
        "state": None,
    }


def test_presence_err_round_trips_envelope() -> None:
    adapter = TypeAdapter[Any](ServerMessage)
    msg = adapter.validate_python(
        {
            "type": "presenceErr",
            "room": "doc:1",
            "error": {"code": "FORBIDDEN", "message": "presence not enabled"},
        }
    )
    assert msg.model_dump(by_alias=True, mode="json") == {
        "type": "presenceErr",
        "room": "doc:1",
        "error": {"code": "FORBIDDEN", "message": "presence not enabled"},
    }


def test_presence_member_rejects_unknown_fields() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        PresenceMember.model_validate(
            {"connectionId": "c1", "user": {"kind": "user"}, "state": None, "bogus": 1}
        )


# --- no-socket harness (mirrors tests/test_ws_routing.py) --------------------


class _FakeConn:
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


def _make_client(conn: _FakeConn) -> RtDbClient:
    async def _connect(url: str) -> _FakeConn:
        return conn

    return RtDbClient(
        "http://x",
        "db",
        get_token=_const_token,
        connect=_connect,
        heartbeat=10.0,
        backoff_base=0.01,
        backoff_max=0.05,
        random=lambda: 0.5,
    )


async def _drain(n: int = 16) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


async def _wait_until(pred: object, timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():  # type: ignore[operator]
        if loop.time() >= deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(0.005)


async def _connected(conn: _FakeConn) -> RtDbClient:
    client = _make_client(conn)
    await client.connect()
    await _drain()
    await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
    await _drain()
    assert client.status().state is ConnectionState.CONNECTED
    return client


# --- RtDbClient.presence / update_presence / leave_presence -----------------


async def test_presence_join_sends_frame_when_connected() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1")
        await _drain()
        assert any(json.loads(f) == {"type": "presence", "room": "doc:1"} for f in conn.sent)
    finally:
        await client.close()


async def test_presence_join_with_state_carries_state() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1", state={"cursor": 5})
        await _drain()
        assert json.loads(next(f for f in conn.sent if '"presence"' in f)) == {
            "type": "presence",
            "room": "doc:1",
            "state": {"cursor": 5},
        }
    finally:
        await client.close()


async def test_presence_snapshot_routes_to_room_handle() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        handle = client.presence("doc:1")
        await _drain()
        assert handle.current() is None  # before first snapshot

        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceSnapshot",
                    "room": "doc:1",
                    "members": [
                        {
                            "connectionId": "c1",
                            "user": {"kind": "user", "email": "a@b.com", "name": "A"},
                            "state": {"x": 1},
                        }
                    ],
                }
            )
        )
        await _drain()
        members = handle.current()
        assert members is not None
        assert len(members) == 1
        assert members[0].connection_id == "c1"
        assert members[0].user.email == "a@b.com"
        assert members[0].state == {"x": 1}

        # The async iterator yields the latest member list.
        got = None
        async for value in handle:
            got = value
            break
        assert got is not None and got[0].connection_id == "c1"
    finally:
        await client.close()


async def test_presence_err_sets_handle_error_and_drops_room() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        handle = client.presence("doc:1")
        await _drain()
        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceErr",
                    "room": "doc:1",
                    "error": {"code": "FORBIDDEN", "message": "presence not enabled"},
                }
            )
        )
        await _drain()
        err = handle.error()
        assert isinstance(err, RtDbError)
        assert err.message == "presence not enabled"

        # async-for raises the RtDbError (mirrors subscribeErr on Subscription).
        with pytest.raises(RtDbError):
            async for _ in handle:
                pass

        # Room dropped: a reconnect will not re-send the join.
        conn2 = _FakeConn()

        async def _connect2(url: str) -> _FakeConn:
            return conn2

        client._connect = _connect2
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
        await _drain(20)
        assert not any('"type":"presence"' in f for f in conn2.sent)
    finally:
        await client.close()


async def test_update_presence_sends_presence_state_when_connected() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1", state={"typing": False})
        await _drain()
        client.update_presence("doc:1", {"typing": True})
        await _drain()
        assert any(
            json.loads(f) == {"type": "presenceState", "room": "doc:1", "state": {"typing": True}}
            for f in conn.sent
        )
    finally:
        await client.close()


async def test_leave_presence_sends_leave_and_clears_room() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1")
        await _drain()
        client.leave_presence("doc:1")
        await _drain()
        assert any(json.loads(f) == {"type": "leavePresence", "room": "doc:1"} for f in conn.sent)
        # Room cleared: a reconnect will not re-send the join.
        conn2 = _FakeConn()

        async def _connect2(url: str) -> _FakeConn:
            return conn2

        client._connect = _connect2
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
        await _drain(20)
        assert not any('"type":"presence"' in f for f in conn2.sent)
    finally:
        await client.close()


# --- Auth-gating: pre-auth calls buffer and replay on authOk ----------------
#
# Mirrors the ts-client T10 regression: presence()/update_presence()/
# leave_presence() must NOT send before authOk — the join is buffered and
# replayed by _flush_on_auth, exactly how subscribe queues in _subs_by_id.


async def test_pre_auth_presence_buffers_and_replays_on_authOk() -> None:
    conn = _FakeConn()
    client = _make_client(conn)
    try:
        await client.connect()
        await _drain()
        # Pre-auth: state is CONNECTING, not CONNECTED.
        assert client.status().state is ConnectionState.CONNECTING
        client.presence("doc:1", state={"x": 1})
        await _drain()
        # No frame sent yet — buffered until authOk.
        assert not any('"type":"presence"' in f for f in conn.sent)

        # Complete auth; the buffered join replays.
        await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"presence"' in f for f in conn.sent))
        # Exactly one join, with the buffered state.
        joins = [json.loads(f) for f in conn.sent if json.loads(f).get("type") == "presence"]
        assert len(joins) == 1
        assert joins[0] == {"type": "presence", "room": "doc:1", "state": {"x": 1}}
    finally:
        await client.close()


async def test_pre_auth_update_updates_buffered_join_state() -> None:
    """update_presence before auth updates the buffered join's state so the
    replay carries the latest value (not a stale one)."""
    conn = _FakeConn()
    client = _make_client(conn)
    try:
        await client.connect()
        await _drain()
        client.presence("doc:1", state={"v": 1})
        await _drain()
        # Update before auth: the buffered join state moves to v=2.
        client.update_presence("doc:1", {"v": 2})
        await _drain()
        assert not any('"type":"presence"' in f for f in conn.sent)
        assert not any('"type":"presenceState"' in f for f in conn.sent)

        await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"presence"' in f for f in conn.sent))
        joins = [json.loads(f) for f in conn.sent if json.loads(f).get("type") == "presence"]
        assert joins[0]["state"] == {"v": 2}  # latest state, not the stale v=1
        # And no presenceState frame is sent for the pre-auth update.
        assert not any('"type":"presenceState"' in f for f in conn.sent)
    finally:
        await client.close()


async def test_pre_auth_leave_cancels_buffered_join() -> None:
    """leave_presence before auth clears the buffered join so authOk does NOT
    replay it — parity with the ts-client fix."""
    conn = _FakeConn()
    client = _make_client(conn)
    try:
        await client.connect()
        await _drain()
        client.presence("doc:1")
        await _drain()
        client.leave_presence("doc:1")
        await _drain()
        # No frames at all yet (buffered join cancelled, no leave to send pre-auth).
        assert not any('"type":"presence"' in f for f in conn.sent)
        assert not any('"type":"leavePresence"' in f for f in conn.sent)

        await conn.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
        await _drain(20)
        # The buffered join was cancelled: no presence frame on authOk.
        assert not any('"type":"presence"' in f for f in conn.sent)
        assert not any('"type":"leavePresence"' in f for f in conn.sent)
    finally:
        await client.close()


async def test_reconnect_replays_active_presence_join_with_latest_state() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1", state={"v": 1})
        await _drain()
        # Update the join state; the cached state moves so a reconnect replays
        # with the latest value.
        client.update_presence("doc:1", {"v": 2})
        await _drain()

        conn2 = _FakeConn()

        async def _connect2(url: str) -> _FakeConn:
            return conn2

        client._connect = _connect2
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"presence"' in f for f in conn2.sent))
        joins = [json.loads(f) for f in conn2.sent if json.loads(f).get("type") == "presence"]
        assert len(joins) == 1
        assert joins[0]["state"] == {"v": 2}
    finally:
        await client.close()


async def test_rejoin_with_state_refreshes_cached_join_state() -> None:
    """Re-joining an already-joined room with non-None state refreshes the
    cached join_state so a reconnect replays the freshest value (parity with
    rust-client/ts-client; regression for the silent state-drop bug)."""
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1", state={"v": 1})
        await _drain()
        # Re-join the same room with newer state. Before the fix this was
        # silently dropped; the cached join_state must move to v=2 so the
        # reconnect replay carries it.
        client.presence("doc:1", state={"v": 2})
        await _drain()

        conn2 = _FakeConn()

        async def _connect2(url: str) -> _FakeConn:
            return conn2

        client._connect = _connect2
        conn.close_code = 4000
        await conn._inbox.put(None)
        await _wait_until(lambda: any('"type":"auth"' in f for f in conn2.sent))
        await conn2.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await _wait_until(lambda: any('"type":"presence"' in f for f in conn2.sent))
        joins = [json.loads(f) for f in conn2.sent if json.loads(f).get("type") == "presence"]
        assert len(joins) == 1
        assert joins[0]["state"] == {"v": 2}  # refreshed, not the stale v=1
    finally:
        await client.close()


async def test_presence_handle_unsubscribe_does_not_leave_room() -> None:
    """A handle drop only removes the listener; the room stays joined until
    leave_presence is called (parity with ts-client/rust-client)."""
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        h1 = client.presence("doc:1")
        await _drain()
        h2 = client.presence("doc:1")  # second listener on the same room
        await _drain()
        # Only one join frame for two handles (room joined once).
        joins = [f for f in conn.sent if json.loads(f).get("type") == "presence"]
        assert len(joins) == 1

        h1.unsubscribe()
        await _drain()
        # No leave frame — the room is still joined (h2 + explicit leave contract).
        assert not any('"type":"leavePresence"' in f for f in conn.sent)

        # A snapshot still routes to the remaining handle.
        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceSnapshot",
                    "room": "doc:1",
                    "members": [
                        {
                            "connectionId": "c1",
                            "user": {"kind": "user"},
                            "state": {"k": 1},
                        }
                    ],
                }
            )
        )
        await _drain()
        h2_members = h2.current()
        assert h2_members is not None
        assert h2_members[0].connection_id == "c1"
        # The unsubscribed handle is closed: __anext__ raises StopAsyncIteration.
        # (``async for`` swallows StopAsyncIteration as loop-end, so test the hook
        # directly rather than wrapping the loop in pytest.raises.)
        h1_it = h1.__aiter__()
        with pytest.raises(StopAsyncIteration):
            await h1_it.__anext__()
    finally:
        await client.close()


# --- In-memory harness presence (mirrors rust-client/ts-client) -------------


def test_in_memory_presence_join_fires_initial_snapshot_with_self() -> None:
    from par_rt_db.in_memory import InMemoryRtDbClient, InMemoryRtDbClientOptions

    client = InMemoryRtDbClient(InMemoryRtDbClientOptions(connection_id="c1"))
    snaps: list[list] = []
    handle = client.presence("room:a", {"x": 1}, snaps.append)
    try:
        # Initial snapshot fires synchronously with just this connection.
        assert len(snaps) == 1
        assert len(snaps[0]) == 1
        assert snaps[0][0].connection_id == "c1"
        assert snaps[0][0].state == {"x": 1}
    finally:
        handle.unsubscribe()


def test_in_memory_presence_update_broadcasts_new_state() -> None:
    from par_rt_db.in_memory import InMemoryRtDbClient, InMemoryRtDbClientOptions

    client = InMemoryRtDbClient(InMemoryRtDbClientOptions(connection_id="c1"))
    snaps: list[list] = []
    handle = client.presence("room:a", {"v": 1}, snaps.append)
    try:
        snaps.clear()
        client.update_presence("room:a", {"v": 2})
        assert len(snaps) == 1
        assert snaps[0][0].state == {"v": 2}
    finally:
        handle.unsubscribe()


def test_in_memory_presence_update_noop_for_unjoined_room() -> None:
    from par_rt_db.in_memory import InMemoryRtDbClient

    client = InMemoryRtDbClient()
    snaps: list[list] = []
    handle = client.presence("room:a", None, snaps.append)
    try:
        snaps.clear()
        client.update_presence("room:b", {"v": 9})  # never joined
        assert snaps == []
    finally:
        handle.unsubscribe()


def test_in_memory_presence_leave_removes_member_and_drops_listeners() -> None:
    from par_rt_db.in_memory import (
        InMemoryRtDbClient,
        InMemoryRtDbClientOptions,
        PresenceRooms,
    )

    rooms = PresenceRooms()
    c1 = InMemoryRtDbClient(InMemoryRtDbClientOptions(connection_id="c1", presence_rooms=rooms))
    c2 = InMemoryRtDbClient(InMemoryRtDbClientOptions(connection_id="c2", presence_rooms=rooms))
    c1_snaps: list[int] = []
    h1 = c1.presence("room:a", None, lambda members: c1_snaps.append(len(members)))
    try:
        # c2 joins -> c1 sees 2 members.
        c2.presence("room:a", None, lambda _: None)
        assert c1_snaps == [1, 2]

        # c1 leaves: its listener is dropped, the fan-out goes to remaining
        # listeners only (c2). c1's snapshot history is unchanged by the leave.
        c1.leave_presence("room:a")
        assert c1_snaps == [1, 2]  # no further callback fire on c1

        # The backing no longer lists c1.
        assert [m.connection_id for m in rooms.snapshot("room:a")] == ["c2"]

        # Idempotent: a second leave is a no-op (c1 already gone).
        c1.leave_presence("room:a")
    finally:
        h1.unsubscribe()


def test_in_memory_presence_two_clients_on_shared_rooms_see_each_other() -> None:
    from par_rt_db.in_memory import (
        InMemoryRtDbClient,
        InMemoryRtDbClientOptions,
        PresenceRooms,
    )

    rooms = PresenceRooms()
    a = InMemoryRtDbClient(InMemoryRtDbClientOptions(connection_id="a", presence_rooms=rooms))
    b = InMemoryRtDbClient(InMemoryRtDbClientOptions(connection_id="b", presence_rooms=rooms))
    a_snaps: list[list] = []
    b_snaps: list[list] = []
    a_handle = a.presence("room:1", {"role": "editor"}, a_snaps.append)
    try:
        # A sees only itself on join.
        assert [m.connection_id for m in a_snaps[-1]] == ["a"]
        b_handle = b.presence("room:1", {"role": "viewer"}, b_snaps.append)
        try:
            # B's join fans out to A as well (shared backing): A now sees both.
            assert {m.connection_id for m in a_snaps[-1]} == {"a", "b"}
            # B's initial snapshot includes both members.
            assert {m.connection_id for m in b_snaps[-1]} == {"a", "b"}

            b.update_presence("room:1", {"role": "typist"})
            # A observes B's updated state.
            b_member = next(m for m in a_snaps[-1] if m.connection_id == "b")
            assert b_member.state == {"role": "typist"}
        finally:
            b_handle.unsubscribe()
        b.leave_presence("room:1")
        # A is alone again after B leaves.
        assert [m.connection_id for m in a_snaps[-1]] == ["a"]
    finally:
        a_handle.unsubscribe()


# --- ENH-015 follow-up: presence ttl expiry --------------------------------
#
# Parity with ``rust-client/src/in_memory.rs`` ``presence_ttl_*`` tests and the
# ts-client suite: ``ttl_ms > 0`` arms a per-state expiry that nulls ``state``
# at ``now + ttl_ms`` (the member stays listed); a refresh without ``ttl_ms``
# clears it; ``leave`` clears the entry so a re-join does not inherit a stale
# ttl; ``expire`` is idempotent.


def test_presence_ttl_expires_state_to_null_member_stays() -> None:
    """``ttl_ms=1000`` at ``now=5000`` nulls the member's ``state`` at
    ``now >= 6000``; the member stays listed; ``expire`` returns True then
    idempotent False on a second sweep at the same instant."""
    from par_rt_db.in_memory import PresenceRooms

    rooms = PresenceRooms()
    c1_states: list[tuple[object, str]] = []
    handle = rooms.subscribe(
        "room",
        lambda members: c1_states.append(
            next(
                ((m.state, m.connection_id) for m in members if m.connection_id == "c1"),
                (None, ""),
            )
        ),
    )
    try:
        rooms.join("room", _member("c1", None))
        rooms.update("room", "c1", {"typing": True}, ttl_ms=1000, now=5000)
        # Two observations so far: join (None state) + update (typing).
        assert c1_states[-1] == ({"typing": True}, "c1")

        # Before expiry: no change, expire returns False.
        assert rooms.expire(5999) is False
        assert c1_states[-1] == ({"typing": True}, "c1")

        # At/after expiry: state → null, member stays, expire returns True.
        assert rooms.expire(6000) is True
        assert c1_states[-1] == (None, "c1")

        snap = rooms.snapshot("room")
        assert len(snap) == 1, "member stays listed after expiry"
        assert snap[0].state is None

        # Idempotent: a second sweep at the same instant is a no-op.
        assert rooms.expire(6000) is False
        assert c1_states[-1] == (None, "c1")
    finally:
        handle.unsubscribe()


def test_presence_ttl_refresh_without_ttl_clears_expiry() -> None:
    """A refresh with ``ttl_ms=None`` clears any pending expiry — the state
    persists past the original expiry instant."""
    from par_rt_db.in_memory import PresenceRooms

    rooms = PresenceRooms()
    rooms.join("room", _member("c1", None))
    rooms.update("room", "c1", {"typing": True}, ttl_ms=1000, now=5000)
    rooms.update("room", "c1", {"typing": False}, ttl_ms=None, now=5500)
    # Past the original expiry instant — no expiry armed, state persists.
    assert rooms.expire(10_000) is False
    snap = rooms.snapshot("room")
    assert len(snap) == 1
    assert snap[0].state == {"typing": False}


def test_presence_ttl_leave_clears_expiry_entry() -> None:
    """``leave`` clears the expiry entry, so a re-join with the same
    connectionId does not inherit a stale ttl."""
    from par_rt_db.in_memory import PresenceRooms

    rooms = PresenceRooms()
    rooms.join("room", _member("c1", None))
    rooms.update("room", "c1", {"typing": True}, ttl_ms=1000, now=5000)
    rooms.leave("room", "c1")
    # After leave, the expiry map is empty (no fire, no panic).
    assert rooms.expire(10_000) is False
    # Re-join with the same connId does not carry the old ttl.
    rooms.join("room", _member("c1", {"fresh": True}))
    assert rooms.expire(10_000) is False
    snap = rooms.snapshot("room")
    assert len(snap) == 1
    assert snap[0].state == {"fresh": True}


def test_presence_ttl_client_update_presence_threads_ttl_and_clock() -> None:
    """The client's ``update_presence`` forwards ``ttl_ms`` to ``PresenceRooms``
    using the client's injected clock for ``now``. ``expire_presence`` drives
    the same sweep through that clock. Two clients on shared rooms; one updates
    with a short ttl; the other observes the null at expiry."""
    from par_rt_db.in_memory import (
        InMemoryRtDbClient,
        InMemoryRtDbClientOptions,
        PresenceRooms,
    )
    from par_rt_db.wire import AuthedUser

    clock = [5000]

    def now() -> int:
        return clock[0]

    rooms = PresenceRooms()
    a = InMemoryRtDbClient(
        InMemoryRtDbClientOptions(
            connection_id="a",
            now=now,
            presence_rooms=rooms,
            presence_user=AuthedUser(kind="user"),
        )
    )
    b = InMemoryRtDbClient(
        InMemoryRtDbClientOptions(
            connection_id="b",
            now=now,
            presence_rooms=rooms,
            presence_user=AuthedUser(kind="user"),
        )
    )
    a_states: list[object] = []
    b_handle = b.presence(
        "room",
        None,
        lambda members: a_states.append(
            next((m.state for m in members if m.connection_id == "a"), None)
        ),
    )
    a_handle = a.presence("room", None, lambda _: None)
    try:
        # Advance the clock to t=5000 and refresh a with a 1000ms ttl.
        clock[0] = 5000
        a.update_presence("room", {"typing": True}, ttl_ms=1000)

        # Before expiry: helper returns False, latest observed state is typing.
        assert b.expire_presence(5999) is False
        assert a_states[-1] == {"typing": True}

        # After expiry: helper returns True, b observes the null.
        assert b.expire_presence(6000) is True
        assert a_states[-1] is None
    finally:
        a_handle.unsubscribe()
        b_handle.unsubscribe()


async def test_presence_ttl_update_presence_forwards_ttl_on_wire_when_connected() -> None:
    """``update_presence(ttl_ms=...)`` puts ``ttlMs`` on the wire frame when
    authenticated (parity with the ts-client/rust-client reactive clients)."""
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1", state={"v": 1})
        await _drain()
        client.update_presence("doc:1", {"v": 2}, ttl_ms=3000)
        await _drain()
        assert any(
            json.loads(f)
            == {
                "type": "presenceState",
                "room": "doc:1",
                "state": {"v": 2},
                "ttlMs": 3000,
            }
            for f in conn.sent
        )
    finally:
        await client.close()


async def test_presence_ttl_update_presence_omits_ttlms_when_none_on_wire() -> None:
    """``update_presence(ttl_ms=None)`` omits ``ttlMs`` from the wire frame
    (regression for the drop-None serializer)."""
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        client.presence("doc:1")
        await _drain()
        client.update_presence("doc:1", {"v": 9}, ttl_ms=None)
        await _drain()
        frames = [json.loads(f) for f in conn.sent if json.loads(f).get("type") == "presenceState"]
        assert frames, "expected a presenceState frame"
        assert frames[-1] == {
            "type": "presenceState",
            "room": "doc:1",
            "state": {"v": 9},
        }
        assert "ttlMs" not in frames[-1]
    finally:
        await client.close()


def _member(conn_id: str, state: object):
    """Build a ``PresenceMember`` for tests (mirrors rust ``presence_member``)."""
    from par_rt_db.wire import AuthedUser, PresenceMember

    return PresenceMember(
        connection_id=conn_id,
        user=AuthedUser(kind="user"),
        state=state,
    )


# --- presenceDelta (v3 wire frame + client-side fold) -------------------------


def _raw_member(connection_id: str, state: object) -> dict:
    return {
        "connectionId": connection_id,
        "user": {"kind": "machine", "email": None, "name": None},
        "state": state,
    }


def test_presence_delta_all_empty_omits_bucket_arrays() -> None:
    """The all-empty delta serializes as type/room/seq only — the corpus pins
    this shape (mirrors the server's ``skip_serializing_if = "Vec::is_empty"``)."""
    adapter = TypeAdapter[Any](ServerMessage)
    msg = adapter.validate_python({"type": "presenceDelta", "room": "doc:1", "seq": 1})
    assert json.loads(msg.model_dump_json(by_alias=True)) == {
        "type": "presenceDelta",
        "room": "doc:1",
        "seq": 1,
    }


def test_presence_delta_round_trips_buckets() -> None:
    adapter = TypeAdapter[Any](ServerMessage)
    raw = {
        "type": "presenceDelta",
        "room": "doc:1",
        "seq": 2,
        "joined": [_raw_member("c3", None)],
        "left": ["c2"],
        "stateChanged": [_raw_member("c1", {"cursor": {"x": 3, "y": 4}})],
    }
    msg = adapter.validate_python(raw)
    assert len(msg.state_changed) == 1  # snake_case alias maps back
    assert json.loads(msg.model_dump_json(by_alias=True)) == raw


async def test_presence_delta_folds_into_room_members() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        handle = client.presence("doc:1")
        await _drain()

        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceSnapshot",
                    "room": "doc:1",
                    "members": [_raw_member("c1", {"v": 1})],
                }
            )
        )
        await _drain()
        members = handle.current()
        assert members is not None and len(members) == 1

        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceDelta",
                    "room": "doc:1",
                    "seq": 2,
                    "joined": [_raw_member("c2", {"v": 2})],
                }
            )
        )
        await _drain()
        members = handle.current()
        assert members is not None and [m.connection_id for m in members] == ["c1", "c2"]

        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceDelta",
                    "room": "doc:1",
                    "seq": 3,
                    "left": ["c1"],
                    "stateChanged": [_raw_member("c2", {"v": 22})],
                }
            )
        )
        await _drain()
        members = handle.current()
        assert members is not None and len(members) == 1
        assert members[0].connection_id == "c2"
        assert members[0].state == {"v": 22}
    finally:
        await client.close()


async def test_presence_delta_gap_clears_members_and_rejoins() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        handle = client.presence("doc:1", state={"cursor": 1})
        await _drain()

        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceSnapshot",
                    "room": "doc:1",
                    "members": [_raw_member("c1", None)],
                }
            )
        )
        await _drain()
        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceDelta",
                    "room": "doc:1",
                    "seq": 2,
                    "joined": [_raw_member("c2", None)],
                }
            )
        )
        await _drain()
        assert len(handle.current() or []) == 2
        joins_before = sum(1 for f in conn.sent if json.loads(f).get("type") == "presence")

        # seq jumps 2 -> 5: a missed delta. The client must NOT apply it to
        # the stale baseline; it clears the list and re-joins to force a
        # fresh snapshot.
        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceDelta",
                    "room": "doc:1",
                    "seq": 5,
                    "left": ["c1"],
                }
            )
        )
        await _drain()
        assert handle.current() is None, "gap must drop the stale folded list"
        joins_after = sum(1 for f in conn.sent if json.loads(f).get("type") == "presence")
        assert joins_after == joins_before + 1, "gap must re-send the join frame"

        # Recovery: the server answers the re-join with a full snapshot.
        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceSnapshot",
                    "room": "doc:1",
                    "members": [_raw_member("c1", None), _raw_member("c2", None)],
                }
            )
        )
        await _drain()
        assert len(handle.current() or []) == 2
    finally:
        await client.close()


async def test_presence_delta_stale_duplicate_is_ignored() -> None:
    conn = _FakeConn()
    client = await _connected(conn)
    try:
        handle = client.presence("doc:1")
        await _drain()
        await conn.deliver(
            json.dumps(
                {
                    "type": "presenceSnapshot",
                    "room": "doc:1",
                    "members": [_raw_member("c1", None)],
                }
            )
        )
        await _drain()
        delta = {
            "type": "presenceDelta",
            "room": "doc:1",
            "seq": 2,
            "joined": [_raw_member("c2", None)],
        }
        await conn.deliver(json.dumps(delta))
        await _drain()
        members = handle.current()
        assert members is not None and len(members) == 2

        # Replaying seq 2 must not join c2 twice.
        await conn.deliver(json.dumps(delta))
        await _drain()
        members = handle.current()
        assert members is not None and [m.connection_id for m in members] == ["c1", "c2"]
    finally:
        await client.close()


async def test_presence_ttl_update_refuses_a_ttl_that_is_not_positive() -> None:
    """The server refuses such a ttl on every call. One that reached the cache
    would be replayed as a null join that drops the accepted state."""
    from par_rt_db.errors import ErrorCode

    from .test_ws_review_r8 import Clock, build, frames, settle, up
    from .test_ws_routing import FakeConn

    ttl: Any
    for ttl in (0, -5, 1500.5, float("nan")):
        clock, first, second = Clock(), FakeConn(), FakeConn()
        client, _ = build([first, second], now=clock.now, sleep=clock.sleep)
        try:
            await up(client, first)
            client.presence("r", {"typing": False})
            client.update_presence("r", {"typing": True}, ttl_ms=5000)
            await settle()
            await clock.advance(1.0)
            first.sent.clear()
            with pytest.raises(RtDbError) as caught:
                client.update_presence("r", {"stale": True}, ttl_ms=ttl)
            assert (caught.value.code, caught.value.message) == (
                ErrorCode.BAD_REQUEST,
                "ttl must be positive",
            )
            await settle()
            assert frames(first, "presenceState") == []
            await clock.advance(1.0)
            await first.close(1006)
            await clock.advance(1.0)
            await second.deliver('{"type":"authOk","user":{"kind":"machine"}}')
            await settle()
            replayed = frames(second, "presence", "presenceState")
            assert [f["type"] for f in replayed] == ["presence", "presenceState"]
            assert replayed[0].get("state") is None
            assert replayed[1]["state"] == {"typing": True}
            assert 0 < replayed[1]["ttlMs"] <= 3000
        finally:
            await client.close()
