"""Live frames share the server's rate window with the post-auth replay."""

import asyncio
from typing import Any

from par_rt_db.errors import RtDbError

from .test_ws_review_r8 import Clock, LimitedConn, build, frames, q, settle, txn, up
from .test_ws_routing import FakeConn


def kinds(conn: FakeConn) -> list[str]:
    return [f["type"] for f in frames(conn)][1:]  # without the auth frame


async def test_below_the_limit_nothing_waits():
    clock = Clock()
    conn = LimitedConn(clock)
    client, _ = build([conn], now=clock.now, sleep=clock.sleep)
    try:
        await up(client, conn)
        for i in range(149):
            client.subscribe(q(i))
        await settle()
        assert len(conn.sent) == 150
        assert clock.delays == []
    finally:
        await client.close()


async def test_burst_of_subscriptions_survives_the_frame_limit():
    clock = Clock()
    conn = LimitedConn(clock)
    client, dials = build([conn, FakeConn()], now=clock.now, sleep=clock.sleep)
    try:
        await up(client, conn)
        for i in range(400):
            client.subscribe(q(i))
        await settle()
        assert len(conn.sent) == 150
        for _ in range(4):
            await clock.advance(11.0)
        assert not conn.tripped and len(dials) == 1
        assert [f["queryId"] for f in frames(conn, "subscribe")] == [
            f"sub-{i}" for i in range(1, 401)
        ]
    finally:
        await client.close()


async def test_burst_of_concurrent_calls_keeps_call_order():
    clock = Clock()
    conn = LimitedConn(clock)
    client, dials = build([conn, FakeConn()], now=clock.now, sleep=clock.sleep)
    calls: list[asyncio.Task[Any]] = []
    try:
        await up(client, conn)
        for i in range(100):
            client.subscribe(q(i))
            calls.append(asyncio.create_task(client.mutate(txn(i))))
            calls.append(asyncio.create_task(client.list_schedules()))
            calls.append(asyncio.create_task(client.list_workflows()))
            await asyncio.sleep(0)
        calls.extend(asyncio.create_task(client.mutate(txn(i))) for i in range(100))
        await settle()
        assert len(conn.sent) == 150
        for _ in range(5):
            await clock.advance(11.0)
        assert not conn.tripped and len(dials) == 1
        assert (
            kinds(conn)
            == ["subscribe", "mutate", "listSchedules", "listWorkflows"] * 100 + ["mutate"] * 100
        )
    finally:
        await client.close()
        await asyncio.gather(*calls, return_exceptions=True)


async def test_ping_is_not_delayed():
    clock = Clock()
    conn = LimitedConn(clock)
    client, _ = build([conn], heartbeat=4.0, now=clock.now, sleep=clock.sleep)
    try:
        await up(client, conn)
        for i in range(400):
            client.subscribe(q(i))
        await settle()
        await clock.advance(4.0)
        assert kinds(conn).count("ping") == 1
        assert kinds(conn).count("subscribe") == 149
    finally:
        await client.close()


async def test_waiting_call_survives_a_drop_and_a_sent_one_does_not():
    clock = Clock()
    first, second = LimitedConn(clock), LimitedConn(clock)
    client, _ = build([first, second], now=clock.now, sleep=clock.sleep)
    calls: list[asyncio.Task[Any]] = []
    try:
        await up(client, first)
        sent = asyncio.create_task(client.mutate(txn("sent")))
        await settle()
        for i in range(148):
            client.subscribe(q(i))
        waiting = asyncio.create_task(client.mutate(txn("waiting")))
        calls = [sent, waiting]
        await settle()
        assert len(frames(first, "mutate")) == 1
        await first.close(1006)
        await clock.advance(1.0)
        assert isinstance(sent.exception(), RtDbError)
        assert not waiting.done()
        await second.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await clock.advance(30.0)
        assert [f["txn"]["steps"][0]["doc"]["name"] for f in frames(second, "mutate")] == [
            "waiting"
        ]
    finally:
        await client.close()
        await asyncio.gather(*calls, return_exceptions=True)


async def test_close_rejects_waiting_calls():
    clock = Clock()
    conn = LimitedConn(clock)
    client, _ = build([conn], now=clock.now, sleep=clock.sleep)
    await up(client, conn)
    for i in range(149):
        client.subscribe(q(i))
    calls = [
        asyncio.create_task(c)
        for c in (client.mutate(txn()), client.list_schedules(), client.list_workflows())
    ]
    await settle()
    await client.close()
    await settle()
    assert [type(c.exception()) for c in calls] == [RtDbError] * 3
    assert len(conn.sent) == 150


async def test_unsubscribe_leave_and_feed_close_are_not_lost():
    clock = Clock()
    conn = LimitedConn(clock)
    client, _ = build([conn], now=clock.now, sleep=clock.sleep)
    try:
        await up(client, conn)
        for i in range(149):
            client.subscribe(q(i))
        late = client.subscribe(q("late"))
        client.presence("r")
        feed = client.watch_changes()
        late.unsubscribe()
        client.leave_presence("r")
        feed.close()
        await settle()
        assert len(conn.sent) == 150
        await clock.advance(11.0)
        assert kinds(conn)[149:] == [
            "subscribe",
            "presence",
            "feedSubscribe",
            "unsubscribe",
            "leavePresence",
            "feedUnsubscribe",
        ]
    finally:
        await client.close()


async def test_a_waiting_presence_update_is_replaced_but_not_across_a_leave():
    clock = Clock()
    conn = LimitedConn(clock)
    client, _ = build([conn], now=clock.now, sleep=clock.sleep)
    try:
        await up(client, conn)
        for i in range(149):
            client.subscribe(q(i))
        client.presence("r", 0)
        client.update_presence("r", 1)
        client.update_presence("r", 2)
        client.leave_presence("r")
        client.presence("r", 3)
        client.update_presence("r", 4)
        client.update_presence("r", 5)
        await clock.advance(11.0)
        assert [(f["type"], f.get("state")) for f in frames(conn)][150:] == [
            ("presence", 0),
            ("presenceState", 2),
            ("leavePresence", None),
            ("presence", 3),
            ("presenceState", 5),
        ]
    finally:
        await client.close()
