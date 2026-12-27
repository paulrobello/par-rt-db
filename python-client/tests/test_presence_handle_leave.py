"""``Presence.leave()`` releases only the join its handle made."""

from .test_ws_review_r8 import build, frames, settle, up
from .test_ws_routing import FakeConn

REFUSED = '{"type":"presenceErr","room":"r","error":{"code":"FORBIDDEN","message":"no"}}'


async def test_leave_after_a_refused_join_keeps_a_later_join():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        await up(client, conn)
        stale = client.presence("r")
        await conn.deliver(REFUSED)
        await settle()
        later = client.presence("r")
        stale.leave()
        stale.unsubscribe()
        await settle()
        assert frames(conn, "leavePresence") == []
        # The stale handle did not count against the later join either.
        later.leave()
        await settle()
        assert len(frames(conn, "leavePresence")) == 1
    finally:
        await client.close()


async def test_the_room_is_left_with_its_last_live_handle():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        await up(client, conn)
        a, b = client.presence("r"), client.presence("r")
        a.leave()
        a.leave()
        await settle()
        assert frames(conn, "leavePresence") == []
        b.unsubscribe()
        b.leave()
        await settle()
        assert len(frames(conn, "leavePresence")) == 1
    finally:
        await client.close()
