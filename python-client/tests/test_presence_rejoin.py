"""A fresh join of a marked room keeps the earlier handles attached."""

import asyncio

import pytest

from par_rt_db.errors import RtDbError

from .test_presence_early_error import REFUSED, SNAPSHOT
from .test_ws_review_r8 import build, frames, settle, up
from .test_ws_routing import FakeConn


async def marked(conn: FakeConn):
    client, _ = build([conn])
    await up(client, conn)
    a = client.presence("r", "mine")
    await conn.deliver(REFUSED)
    await settle()
    return client, a


@pytest.mark.parametrize(("state", "sent"), [(None, "mine"), ("theirs", "theirs")])
async def test_an_idle_handle_gets_the_new_joins_snapshot(state, sent):
    conn = FakeConn()
    client, a = await marked(conn)
    try:
        b = client.presence("r", state)
        await settle()
        assert [f.get("state") for f in frames(conn, "presence")] == ["mine", sent]
        await conn.deliver(SNAPSHOT)
        await settle()
        assert a.current() and b.current()
        assert a.error() is None
        assert await a.__aiter__().__anext__()
    finally:
        await client.close()


@pytest.mark.parametrize("first", [0, 1])
async def test_the_room_is_left_only_after_both(first):
    conn = FakeConn()
    client, a = await marked(conn)
    try:
        handles = [a, client.presence("r")]
        x, y = handles[first], handles[1 - first]
        x.leave()
        x.leave()
        x.unsubscribe()
        await settle()
        assert frames(conn, "leavePresence") == []
        with pytest.raises(StopAsyncIteration):
            await x.__aiter__().__anext__()
        await conn.deliver(SNAPSHOT)
        await settle()
        assert await y.__aiter__().__anext__()
        y.leave()
        await settle()
        assert len(frames(conn, "leavePresence")) == 1
    finally:
        await client.close()


async def test_a_waiting_iterator_still_ends_when_a_join_follows_at_once():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        await up(client, conn)
        a = client.presence("r")
        waiting = asyncio.create_task(a.__aiter__().__anext__())
        await settle()
        room = a._room
        client._on_presence_err(_err())
        b = client.presence("r")
        assert b._room is room
        with pytest.raises(RtDbError):
            await waiting
        await conn.deliver(SNAPSHOT)
        await settle()
        with pytest.raises(StopAsyncIteration):
            await a.__aiter__().__anext__()
        assert b.current()
        assert frames(conn, "leavePresence") == []
        b.leave()
        await settle()
        assert len(frames(conn, "leavePresence")) == 1
    finally:
        await client.close()


def _err():
    from par_rt_db.ws_client import _SERVER

    return _SERVER.validate_json(REFUSED)
