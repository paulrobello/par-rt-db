"""Regression tests for the adversarial round 7 Python client findings."""

import asyncio
import json

import pytest

from par_rt_db import AfterMs, Mutation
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
