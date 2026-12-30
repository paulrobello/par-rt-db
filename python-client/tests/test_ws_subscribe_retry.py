"""A transient ``subscribeErr`` is retried with backoff, as in ts-client."""

import asyncio
import json
from typing import Any

import pytest

from par_rt_db.errors import ErrorCode, RtDbError
from par_rt_db.mutation import Mutation

from .test_ws_review_r8 import Clock, build, frames, q, settle, up
from .test_ws_routing import FakeConn


def sub_err(code: str, query_id: str = "sub-1") -> str:
    return json.dumps(
        {"type": "subscribeErr", "queryId": query_id, "error": {"code": code, "message": "x"}}
    )


async def make() -> tuple[Any, Clock, FakeConn, FakeConn]:
    clock, first, second = Clock(), FakeConn(), FakeConn()
    client, _ = build([first, second], now=clock.now, sleep=clock.sleep)
    await up(client, first)
    return client, clock, first, second


@pytest.mark.parametrize("code", ["RATE_LIMITED", "INTERNAL", "OVERLOADED"])
async def test_transient_error_is_retried_with_backoff(code):
    client, clock, conn, _ = await make()
    try:
        sub = client.subscribe(q(1))
        got = asyncio.create_task(sub.__aiter__().__anext__())
        await settle()
        for delay in (0.5, 1.0):
            sent = len(frames(conn, "subscribe"))
            await conn.deliver(sub_err(code))
            await clock.advance(delay - 0.01)
            assert len(frames(conn, "subscribe")) == sent
            await clock.advance(0.01)
            assert len(frames(conn, "subscribe")) == sent + 1
        assert sub.error() is None and not got.done()
        await conn.deliver('{"type":"queryUpdate","queryId":"sub-1","result":[]}')
        assert await asyncio.wait_for(got, 1) == []
        # A delivered value restarts the backoff.
        await conn.deliver(sub_err(code))
        await clock.advance(0.5)
        assert len(frames(conn, "subscribe")) == 4
    finally:
        await client.close()


async def test_other_codes_still_end_the_subscription():
    client, clock, conn, _ = await make()
    try:
        sub = client.subscribe(q(1))
        await settle()
        await conn.deliver(sub_err("FORBIDDEN"))
        await clock.advance(30.0)
        with pytest.raises(RtDbError) as e:
            await sub.__aiter__().__anext__()
        assert e.value.code == ErrorCode.FORBIDDEN
        assert len(frames(conn, "subscribe")) == 1
    finally:
        await client.close()


@pytest.mark.parametrize("end", ["unsubscribe", "close"])
async def test_a_subscription_closed_during_the_backoff_stays_closed(end):
    client, clock, conn, _ = await make()
    try:
        sub = client.subscribe(q(1))
        await settle()
        await conn.deliver(sub_err("INTERNAL"))
        await settle()
        if end == "unsubscribe":
            sub.unsubscribe()
        else:
            await client.close()
        await clock.advance(30.0)
        assert len(frames(conn, "subscribe")) == 1
        with pytest.raises(StopAsyncIteration):
            await sub.__aiter__().__anext__()
    finally:
        await client.close()


async def test_a_reconnect_during_the_backoff_subscribes_once():
    client, clock, first, second = await make()
    try:
        client.subscribe(q(1))
        await settle()
        await first.deliver(sub_err("INTERNAL"))
        await settle()
        await first.close(1006)
        await clock.advance(0.1)
        await clock.advance(30.0)
        await second.deliver('{"type":"authOk","user":{"kind":"machine"}}')
        await clock.advance(30.0)
        assert len(frames(second, "subscribe")) == 1
    finally:
        await client.close()


async def test_a_rate_limited_answer_with_retry_after_is_retried_and_settles_a_call():
    client, clock, conn, _ = await make()
    try:
        client.subscribe(q(1))
        call = asyncio.create_task(client.mutate(Mutation.builder().insert("t", {}).build()))
        await settle()
        envelope = {"code": "RATE_LIMITED", "message": "x", "retryAfter": 7}
        await conn.deliver(
            json.dumps({"type": "subscribeErr", "queryId": "sub-1", "error": envelope})
        )
        await clock.advance(0.5)
        assert len(frames(conn, "subscribe")) == 2
        mut_id = frames(conn, "mutate")[0]["mutId"]
        await conn.deliver(json.dumps({"type": "mutateErr", "mutId": mut_id, "error": envelope}))
        with pytest.raises(RtDbError) as e:
            await asyncio.wait_for(call, 60)
        assert e.value.code == ErrorCode.RATE_LIMITED
        assert e.value.retry_after == 7
    finally:
        await client.close()


async def test_an_unknown_code_is_terminal_and_keeps_its_name():
    client, _, conn, _ = await make()
    try:
        sub = client.subscribe(q(1))
        await settle()
        await conn.deliver(sub_err("BRAND_NEW_CODE"))
        with pytest.raises(RtDbError) as e:
            await asyncio.wait_for(sub.__aiter__().__anext__(), 60)
        assert e.value.code == ErrorCode.INTERNAL
        assert e.value.message == "BRAND_NEW_CODE: x"
    finally:
        await client.close()
