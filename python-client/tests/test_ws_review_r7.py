"""Regression tests for the adversarial round 7 Python client findings."""

import asyncio
import json

import pytest
from pydantic import BaseModel

from par_rt_db import AfterMs, Mutation, TableQuery
from par_rt_db.errors import RtDbError
from par_rt_db.ws_client import ConnectionState, RtDbClient

from .test_ws_routing import FakeConn, _const_token, _wait_until, make_client

AUTH_OK = '{"type":"authOk","user":{"kind":"machine"}}'


def txn(name="w"):
    return Mutation.builder().insert("items", {"name": name}).build()


def multi(conns, **kw):
    dials = []

    async def _connect(url):
        dials.append(url)
        return conns[min(len(dials), len(conns)) - 1]

    kw.setdefault("get_token", _const_token)
    c = RtDbClient(
        "http://x",
        "db",
        connect=_connect,
        heartbeat=0,
        backoff_base=0.01,
        backoff_max=0.02,
        **kw,
    )
    return c, dials


def count(conn, kind):
    return sum(json.loads(f)["type"] == kind for f in conn.sent)


async def connected(client, conn):
    await client.connect()
    await conn.deliver(AUTH_OK)
    await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)


# --- F2: calls after close() ------------------------------------------------


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.mutate(txn()),
        lambda c: c.schedule(txn(), AfterMs(ms=1000)),
        lambda c: c.list_workflows(),
    ],
    ids=["mutate", "schedule", "workflow"],
)
async def test_call_after_close_rejects(call):
    client, _ = make_client(FakeConn())
    await client.connect()
    await client.close()
    with pytest.raises(RtDbError, match="client closed"):
        await asyncio.wait_for(call(client), 1.0)
    assert not client._pending_mut and not client._pending_sched and not client._pending_wf


# --- F3: get_token raising --------------------------------------------------


async def test_get_token_raising_once_keeps_retrying():
    calls = 0

    async def flaky():
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("token endpoint blip")
        return "tok"

    conns = [FakeConn(), FakeConn()]
    client, dials = multi(conns, get_token=flaky)
    try:
        await connected(client, conns[0])
        await conns[0]._inbox.put(None)
        await _wait_until(lambda: len(dials) == 2)
        await conns[1].deliver(AUTH_OK)
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
    finally:
        await client.close()


# --- F4: a doc the subscription's model rejects -----------------------------


async def test_bad_doc_for_model_fails_only_that_subscription():
    class Item(BaseModel):
        n: int

    conn = FakeConn()
    client, dials = multi([conn])
    try:
        await client.connect()
        bad_sub = client.subscribe(TableQuery("items").collect(), model=Item)
        good_sub = client.subscribe(TableQuery("other").collect())
        await conn.deliver(AUTH_OK)
        await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
        m = asyncio.create_task(client.mutate(txn()))
        await _wait_until(lambda: count(conn, "mutate") == 1)
        await conn.deliver(
            '{"type":"queryUpdate","queryId":"sub-1","result":[{"_id":"a","n":"not-int"}]}'
        )
        await conn.deliver('{"type":"queryUpdate","queryId":"sub-2","result":[{"_id":"b"}]}')
        await conn.deliver('{"type":"mutateOk","mutId":"mut-3","results":[{"id":"a"}]}')
        await asyncio.wait_for(m, 1.0)
        assert len(dials) == 1
        assert good_sub.current() == [{"_id": "b"}]
        with pytest.raises(RtDbError):
            await asyncio.wait_for(bad_sub.__aiter__().__anext__(), 1.0)

        # The subscription stays live: the next valid result clears the error.
        await conn.deliver('{"type":"queryUpdate","queryId":"sub-1","result":[{"_id":"a","n":1}]}')
        await _wait_until(lambda: bad_sub.error() is None)
        value = await asyncio.wait_for(bad_sub.__aiter__().__anext__(), 1.0)
        assert value[0].n == 1
    finally:
        await client.close()


async def test_session_error_rejects_inflight_calls(monkeypatch):
    conn = FakeConn()
    client, _ = multi([conn, FakeConn()])

    def boom(msg):
        raise RuntimeError("dispatch bug")

    try:
        await connected(client, conn)
        m = asyncio.create_task(client.mutate(txn()))
        await _wait_until(lambda: count(conn, "mutate") == 1)
        monkeypatch.setattr(client, "_dispatch", boom)
        await conn.deliver('{"type":"pong"}')
        with pytest.raises(RtDbError):
            await asyncio.wait_for(m, 1.0)
    finally:
        await client.close()
