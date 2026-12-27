"""A ``presenceErr`` before the first snapshot may refuse the join or only the
frame behind it, so it must not forget a possible membership."""

import asyncio

import pytest

from par_rt_db.errors import RtDbError

from .test_ws_review_r8 import Clock, build, frames, settle, up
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
