"""Regression tests for the adversarial round 7 Python client findings."""

import asyncio
import json
from copy import deepcopy

import pytest
from pydantic import BaseModel

from par_rt_db import AfterMs, InMemoryRtDbClient, Mutation, Schema, TableQuery
from par_rt_db.errors import RtDbError
from par_rt_db.mutation import _StepInsert
from par_rt_db.ws_client import ConnectionState, RtDbClient, _PeerClosed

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


# --- F5 / U1: claiming a frame before the send ------------------------------


class GatedConn(FakeConn):
    """``send`` of frames of type ``gate_type`` blocks until ``gate`` is set
    (TCP write backpressure); ``fail`` makes it then raise like a dead socket."""

    def __init__(self, gate_type, fail=False):
        super().__init__()
        self.gate_type, self.fail, self.gate = gate_type, fail, asyncio.Event()
        self.blocked = False

    async def send(self, data):
        if json.loads(data)["type"] == self.gate_type and not self.gate.is_set():
            self.blocked = True
            await self.gate.wait()
            if self.fail:
                raise _PeerClosed(1006, "")
        await super().send(data)


@pytest.mark.parametrize(
    ("kind", "call"),
    [
        ("mutate", lambda c: c.mutate(txn())),
        ("schedule", lambda c: c.schedule(txn(), AfterMs(ms=1000))),
        ("listWorkflows", lambda c: c.list_workflows()),
    ],
)
async def test_call_made_during_post_auth_flush_is_sent_once(kind, call):
    conn = GatedConn("subscribe")
    client, _ = multi([conn])
    try:
        await client.connect()
        client.subscribe(TableQuery("items").collect())
        await conn.deliver(AUTH_OK)
        await _wait_until(lambda: conn.blocked)
        task = asyncio.create_task(call(client))
        await asyncio.sleep(0.02)
        conn.gate.set()
        await asyncio.sleep(0.05)
        task.cancel()
        assert count(conn, kind) == 1, conn.sent
    finally:
        await client.close()


async def test_mutate_blocked_in_send_when_connection_drops_settles():
    c1, c2 = GatedConn("mutate", fail=True), FakeConn()
    client, _ = multi([c1, c2])
    try:
        await connected(client, c1)
        m = asyncio.create_task(client.mutate(txn()))
        await _wait_until(lambda: c1.blocked)
        await c1._inbox.put(None)
        await _wait_until(lambda: client.status().state is not ConnectionState.CONNECTED)
        c1.gate.set()
        await c2.deliver(AUTH_OK)
        with pytest.raises(RtDbError, match="before acknowledgment"):
            await asyncio.wait_for(m, 1.0)
        # At-most-once: a frame that may have reached the server is not resent.
        assert count(c2, "mutate") == 0
    finally:
        await client.close()


# --- F9: iterators end on close() --------------------------------------------


async def _drain(iterable):
    async for _ in iterable:
        pass


def _iterables(client):
    return [
        client.subscribe(TableQuery("items").collect()),
        client.presence("r"),
        client.watch_changes(),
    ]


async def test_iterators_end_on_close():
    client, _ = make_client(FakeConn())
    await client.connect()
    tasks = [asyncio.create_task(_drain(i)) for i in _iterables(client)]
    await asyncio.sleep(0.02)
    await client.close()
    await asyncio.wait_for(asyncio.gather(*tasks), 1.0)


async def test_handles_created_after_close_are_already_ended():
    client, _ = make_client(FakeConn())
    await client.connect()
    await client.close()
    await asyncio.wait_for(asyncio.gather(*(_drain(i) for i in _iterables(client))), 1.0)


# --- F11: releasing a handle twice -------------------------------------------


async def test_double_unsubscribe_keeps_other_handle():
    conn = FakeConn()
    client, _ = multi([conn])
    try:
        await connected(client, conn)
        q = TableQuery("items").collect()
        other = client.subscribe(q)
        async with client.subscribe(q) as mine:
            mine.unsubscribe()
        await asyncio.sleep(0.02)
        assert not other._sub.closed and count(conn, "unsubscribe") == 0
    finally:
        await client.close()


async def test_stale_handle_cannot_release_a_newer_subscription():
    conn = FakeConn()
    client, _ = multi([conn])
    try:
        await connected(client, conn)
        q = TableQuery("items").collect()
        stale = client.subscribe(q)
        await conn.deliver(
            '{"type":"subscribeErr","queryId":"sub-1","error":{"code":"FORBIDDEN","message":"x"}}'
        )
        await _wait_until(lambda: stale.error() is not None)
        fresh = client.subscribe(q)
        stale.unsubscribe()
        await asyncio.sleep(0.02)
        assert not fresh._sub.closed and count(conn, "unsubscribe") == 0
    finally:
        await client.close()


# --- F13: close() during the handshake ---------------------------------------


async def test_close_during_handshake_closes_socket():
    conn = FakeConn()
    client, _ = make_client(conn)
    await client.connect()
    await _wait_until(lambda: count(conn, "auth") == 1)
    await client.close()
    assert conn.close_code is not None


# --- F14 / F18: in-memory idempotency ----------------------------------------


def _engine():
    c = InMemoryRtDbClient()
    c.push_schema(
        Schema.model_validate(
            {"tables": {"items": {"fields": {"name": {"type": "string"}}, "indexes": []}}}
        )
    )
    return c


def test_empty_idempotency_key_is_no_key():
    c = _engine()
    first = c.mutate(txn("a"), "")
    second = c.mutate(txn("b"), "")
    assert first != second
    assert c.run(TableQuery("items").count().build(), int) == 2


def test_replayed_results_do_not_alias_the_cache():
    c = _engine()

    def edit(results, value):
        assert isinstance(results[0], _StepInsert)
        results[0].id = value

    original = c.mutate(txn("a"), "k")
    expected = deepcopy(original)
    edit(original, "edited by first caller")
    replay = c.mutate(txn("a"), "k")
    assert replay == expected
    edit(replay, "edited by replay caller")
    replay.clear()
    assert c.mutate(txn("a"), "k") == expected


async def test_malformed_step_result_rejects_the_mutate_and_keeps_the_session():
    conn = FakeConn()
    client, dials = multi([conn])
    try:
        await connected(client, conn)
        m = asyncio.create_task(client.mutate(txn()))
        await _wait_until(lambda: count(conn, "mutate") == 1)
        await conn.deliver('{"type":"mutateOk","mutId":"mut-1","results":[{"id":1}]}')
        with pytest.raises(RtDbError, match="invalid step result"):
            await asyncio.wait_for(m, 1.0)
        assert len(dials) == 1
    finally:
        await client.close()
