"""Rooms, feeds and subscriptions registered or dropped while the post-auth
flush is blocked in a send."""

import asyncio
import json

import pytest

from par_rt_db import TableQuery
from par_rt_db.ws_client import ConnectionState

from .test_ws_review_r7 import AUTH_OK, GatedConn, multi
from .test_ws_routing import FakeConn, _wait_until


async def _settle():
    # FakeConn does no I/O, so yielding drains every runnable send.
    for _ in range(50):
        await asyncio.sleep(0)


def sent(conn, kind, key):
    return [f[key] for f in map(json.loads, conn.sent) if f["type"] == kind]


def trace(conn, *kinds):
    return [
        (f["type"], f.get("room") or f.get("feedId") or f.get("queryId"))
        for f in map(json.loads, conn.sent)
        if f["type"] in kinds
    ]


async def blocked_flush(client, conn):
    await client.connect()
    await conn.deliver(AUTH_OK)
    await _wait_until(lambda: conn.blocked)


async def release(conn):
    conn.gate.set()
    await _settle()


@pytest.mark.parametrize("gate", ["subscribe", "presence", "feedSubscribe"])
async def test_room_and_feed_registered_during_flush_are_joined_once(gate):
    conn = GatedConn(gate)
    client, dials = multi([conn])
    try:
        client.subscribe(TableQuery("items").collect())
        client.presence("a")
        first = client.watch_changes()
        await blocked_flush(client, conn)
        client.presence("b")
        second = client.watch_changes()
        await release(conn)
        assert sorted(sent(conn, "presence", "room")) == ["a", "b"]
        assert sorted(sent(conn, "feedSubscribe", "feedId")) == sorted(
            [first._feed.feed_id, second._feed.feed_id]
        )
        assert len(dials) == 1
    finally:
        await client.close()


async def test_room_left_before_the_flush_reaches_it_is_never_joined():
    conn = GatedConn("presence")
    client, dials = multi([conn, FakeConn()])
    try:
        client.presence("a")
        client.presence("b")
        client.watch_changes()
        await blocked_flush(client, conn)
        client.leave_presence("b")
        await release(conn)
        assert trace(conn, "presence", "leavePresence") == [("presence", "a")]
        assert len(sent(conn, "feedSubscribe", "feedId")) == 1
        assert client.status().state is ConnectionState.CONNECTED
        assert len(dials) == 1
    finally:
        await client.close()


async def test_room_left_while_its_join_is_in_flight_is_then_left():
    conn = GatedConn("presence")
    client, _ = multi([conn])
    try:
        client.presence("a")
        await blocked_flush(client, conn)
        client.leave_presence("a")
        await release(conn)
        assert trace(conn, "presence", "leavePresence") == [
            ("presence", "a"),
            ("leavePresence", "a"),
        ]
    finally:
        await client.close()


async def test_state_update_before_the_join_rides_the_join():
    conn = GatedConn("subscribe")
    client, _ = multi([conn])
    try:
        client.subscribe(TableQuery("items").collect())
        client.presence("a", {"n": 1})
        await blocked_flush(client, conn)
        client.update_presence("a", {"n": 2})
        await release(conn)
        frames = [json.loads(f) for f in conn.sent]
        presence = [f for f in frames if f["type"] in ("presence", "presenceState")]
        assert [(f["type"], f["state"]) for f in presence] == [("presence", {"n": 2})]
    finally:
        await client.close()


async def test_feed_closed_during_flush():
    conn = GatedConn("feedSubscribe")
    client, _ = multi([conn])
    try:
        first = client.watch_changes()
        second = client.watch_changes()
        await blocked_flush(client, conn)
        first.close()
        second.close()
        await release(conn)
        fid = first._feed.feed_id
        assert trace(conn, "feedSubscribe", "feedUnsubscribe") == [
            ("feedSubscribe", fid),
            ("feedUnsubscribe", fid),
        ]
    finally:
        await client.close()


async def test_subscription_dropped_during_flush():
    conn = GatedConn("subscribe")
    client, _ = multi([conn])
    try:
        first = client.subscribe(TableQuery("items").collect())
        second = client.subscribe(TableQuery("other").collect())
        await blocked_flush(client, conn)
        first.unsubscribe()
        second.unsubscribe()
        await release(conn)
        assert trace(conn, "subscribe", "unsubscribe") == [
            ("subscribe", "sub-1"),
            ("unsubscribe", "sub-1"),
        ]
    finally:
        await client.close()


async def test_reconnect_replays_everything_registered_around_the_flush():
    first, second = GatedConn("subscribe"), FakeConn()
    client, _ = multi([first, second])
    try:
        client.subscribe(TableQuery("items").collect())
        client.presence("a")
        client.watch_changes()
        await blocked_flush(client, first)
        client.presence("b")
        client.watch_changes()
        client.subscribe(TableQuery("other").collect())
        await release(first)
        await first._inbox.put(None)
        await second.deliver(AUTH_OK)
        await _wait_until(lambda: len(sent(second, "feedSubscribe", "feedId")) == 2)
        await _settle()
        assert sorted(sent(second, "presence", "room")) == ["a", "b"]
        assert len(sent(second, "subscribe", "queryId")) == 2
        assert len(sent(second, "feedSubscribe", "feedId")) == 2
    finally:
        await client.close()


async def test_subscription_dropped_during_a_replay_is_not_resubscribed():
    first, second = FakeConn(), GatedConn("subscribe")
    client, _ = multi([first, second])
    try:
        client.subscribe(TableQuery("items").collect())
        other = client.subscribe(TableQuery("other").collect())
        await client.connect()
        await first.deliver(AUTH_OK)
        await _wait_until(lambda: len(sent(first, "subscribe", "queryId")) == 2)
        await first._inbox.put(None)
        await second.deliver(AUTH_OK)
        await _wait_until(lambda: second.blocked)
        other.unsubscribe()
        await release(second)
        assert trace(second, "subscribe", "unsubscribe") == [("subscribe", "sub-1")]
    finally:
        await client.close()
