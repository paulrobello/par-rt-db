"""A ``presenceErr`` before the first snapshot may refuse the join or only the
frame behind it, so it must not forget a possible membership."""

import asyncio
import json
from typing import Any

import pytest

from par_rt_db.errors import ErrorCode, RtDbError

from .test_ws_review_r8 import Clock, build, frames, q, settle, up
from .test_ws_routing import FakeConn

REFUSED = '{"type":"presenceErr","room":"r","error":{"code":"BAD_REQUEST","message":"no"}}'
SNAPSHOT = (
    '{"type":"presenceSnapshot","room":"r","members":'
    '[{"connectionId":"a","user":{"kind":"user"},"state":null}]}'
)


async def test_refused_update_keeps_the_membership():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        await up(client, conn)
        handle = client.presence("r")
        client.update_presence("r", 1, ttl_ms=10**12)
        await conn.deliver(REFUSED)
        await conn.deliver(SNAPSHOT)
        await settle()
        assert handle.error() is None
        assert [m.connection_id for m in handle.current() or []] == ["a"]
        assert [m.connection_id for m in await handle.__aiter__().__anext__()] == ["a"]
        client.leave_presence("r")
        await settle()
        assert len(frames(conn, "leavePresence")) == 1
    finally:
        await client.close()


async def test_an_iterator_that_raises_releases_its_join():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        await up(client, conn)
        handle = client.presence("r")
        first = asyncio.create_task(handle.__aiter__().__anext__())
        await settle()
        await conn.deliver(REFUSED)
        await settle()
        with pytest.raises(RtDbError):
            await first
        assert len(frames(conn, "leavePresence")) == 1
    finally:
        await client.close()


async def test_a_marked_room_is_not_replayed_and_a_new_join_starts_over():
    clock, first, second = Clock(), FakeConn(), FakeConn()
    client, _ = build([first, second], now=clock.now, sleep=clock.sleep)
    try:
        await up(client, first)
        first_join = client.presence("r", "bad")
        await first.deliver(REFUSED)
        await settle()
        await first.close(1006)
        await clock.advance(1.0)
        await second.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await settle()
        assert frames(second, "presence") == []
        later = client.presence("r")
        await settle()
        assert frames(second, "presence") == [{"type": "presence", "room": "r", "state": "bad"}]
        await second.deliver(SNAPSHOT)
        await settle()
        assert later.current()
        later.leave()
        await settle()
        assert frames(second, "leavePresence") == []
        first_join.leave()
        await settle()
        assert len(frames(second, "leavePresence")) == 1
    finally:
        await client.close()


async def test_a_cut_echo_reports_the_longer_join():
    """The server echoes a refused room name cut to its cap."""
    echo, oversize = "r" * 256, "r" * 300
    refused = json.dumps(
        {
            "type": "presenceErr",
            "room": echo,
            "error": {"code": "BAD_REQUEST", "message": "invalid room name"},
        }
    )
    clock, first, second = Clock(), FakeConn(), FakeConn()
    client, _ = build([first, second], now=clock.now, sleep=clock.sleep)
    try:
        await up(client, first)
        # The shorter room joins first, so routing by exact name would refuse it instead.
        control = client.presence(echo)
        control_seen: list[list[Any]] = []

        async def listen() -> None:
            async for members in control:
                control_seen.append(members)

        listening = asyncio.create_task(listen())
        handle = client.presence(oversize)
        await first.deliver(refused)
        await settle()
        error = handle.error()
        assert error is not None, "the longer join never hears its refusal"
        assert (error.code, error.message) == (ErrorCode.BAD_REQUEST, "invalid room name")
        # The shorter room keeps its listener: its snapshot still reaches it.
        await first.deliver(f'{{"type":"presenceSnapshot","room":"{echo}","members":[]}}')
        await settle()
        assert [len(m) for m in control_seen] == [0]
        assert handle.error() is not None, "the other room's snapshot cleared the refusal"
        await first.close(1006)
        await clock.advance(1.0)
        await second.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        # A later frame marks the end of the replay.
        client.subscribe(q("t"))
        await settle()
        assert len(frames(second, "subscribe")) == 1
        rooms = [f["room"] for f in frames(second, "presence")]
        assert rooms == [echo], rooms
        listening.cancel()
    finally:
        await client.close()
