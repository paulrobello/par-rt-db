"""Regression tests for the adversarial round 8 Python client findings."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from pydantic import BaseModel

from par_rt_db import AfterMs, Mutation, TableQuery
from par_rt_db.errors import RtDbError
from par_rt_db.ws_client import ConnectionState, RtDbClient

from .test_ws_review_r7 import AUTH_OK, GatedConn
from .test_ws_routing import FakeConn, _const_token, _wait_until


def txn(name: Any = "w"):
    return Mutation.builder().insert("items", {"name": name}).build()


def q(n: Any):
    return TableQuery(f"t{n}").collect()


def frames(conn: FakeConn, *kinds: str) -> list[dict[str, Any]]:
    return [f for f in map(json.loads, conn.sent) if not kinds or f["type"] in kinds]


async def settle() -> None:
    # Nothing here does I/O, so yielding drains every runnable task.
    for _ in range(3000):
        await asyncio.sleep(0)


class Clock:
    """Virtual time: ``sleep`` parks until ``advance`` passes its deadline."""

    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[tuple[float, asyncio.Future[None]]] = []
        self.delays: list[float] = []

    def now(self) -> float:
        return self.t

    async def sleep(self, delay: float) -> None:
        self.delays.append(delay)
        fut = asyncio.get_running_loop().create_future()
        self.sleeps.append((self.t + delay, fut))
        await fut

    async def advance(self, delta: float) -> None:
        end = self.t + delta
        while True:
            await settle()
            due = [s for s in self.sleeps if s[0] <= end and not s[1].done()]
            if not due:
                break
            first = min(due, key=lambda s: s[0])
            self.sleeps.remove(first)
            self.t = max(self.t, first[0])
            first[1].set_result(None)
        self.t = end


def build(
    conns: list[Any],
    connect: Callable[[str], Awaitable[Any]] | None = None,
    **kw: Any,
) -> tuple[RtDbClient, list[str]]:
    dials: list[str] = []

    async def _connect(url: str) -> Any:
        dials.append(url)
        return conns[min(len(dials), len(conns)) - 1]

    kw.setdefault("heartbeat", 0)
    kw.setdefault("get_token", _const_token)
    client = RtDbClient("http://x", "db", connect=connect or _connect, random=lambda: 1.0, **kw)
    return client, dials


async def up(client: RtDbClient, conn: FakeConn) -> None:
    await client.connect()
    await conn.deliver(AUTH_OK)
    await settle()
    assert client.status().state is ConnectionState.CONNECTED


# --- RT-630: the post-auth replay is paced -----------------------------------


class LimitedConn(FakeConn):
    """A peer that closes on the 201st frame in any rolling 10 s."""

    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self.clock, self.arrivals, self.tripped = clock, [], False

    async def send(self, data: str) -> None:
        now = self.clock.now()
        self.arrivals = [t for t in self.arrivals if now - t < 10.0]
        if len(self.arrivals) >= 200:
            self.tripped = True
            await self.close(4400)
            return
        self.arrivals.append(now)
        await super().send(data)


async def test_replay_of_250_subscriptions_survives_the_frame_limit():
    clock = Clock()
    conn = LimitedConn(clock)
    client, dials = build([conn, FakeConn()], heartbeat=4.0, now=clock.now, sleep=clock.sleep)
    calls: list[asyncio.Task[Any]] = []
    try:
        for i in range(250):
            client.subscribe(q(i))
        await up(client, conn)
        calls = [
            asyncio.create_task(client.mutate(txn(1))),
            asyncio.create_task(client.list_schedules()),
            asyncio.create_task(client.mutate(txn(2))),
        ]
        await settle()
        assert len(frames(conn, "subscribe")) <= 150
        for _ in range(8):
            await clock.advance(4.0)
            await conn.deliver('{"type":"pong"}')
        assert not conn.tripped and len(dials) == 1
        assert len(frames(conn, "subscribe")) == 250
        assert frames(conn, "ping")
        # Calls made during the replay follow it, in call order.
        kinds = [f["type"] for f in frames(conn, "subscribe", "mutate", "listSchedules")]
        assert kinds[250:] == ["mutate", "listSchedules", "mutate"]
    finally:
        await client.close()
        await asyncio.gather(*calls, return_exceptions=True)


# --- RT-635: a live call must not overtake the flush ---------


async def test_call_made_during_the_flush_follows_the_queued_ones():
    conn = GatedConn("mutate")
    client, _ = build([conn], heartbeat=0)
    calls = [asyncio.create_task(client.mutate(txn(i))) for i in range(5)]
    try:
        await settle()
        await client.connect()
        await conn.deliver(AUTH_OK)
        await settle()
        assert conn.blocked
        calls.append(asyncio.create_task(client.mutate(txn(5))))
        await settle()
        conn.gate.set()
        await settle()
        assert [f["mutId"] for f in frames(conn, "mutate")] == [f"mut-{i}" for i in range(1, 7)]
    finally:
        await client.close()
        await asyncio.gather(*calls, return_exceptions=True)


# --- RT-645: a stalled send ---------------------------------------------------


async def test_stalled_send_drops_the_socket_and_releases_the_caller():
    stalled, second = GatedConn("mutate"), FakeConn()
    client, dials = build([stalled, second], heartbeat=0.05, backoff_base=0.01)
    try:
        await client.connect()
        await stalled.deliver(AUTH_OK)
        await asyncio.sleep(0.02)
        call = asyncio.create_task(client.mutate(txn()))
        done, _ = await asyncio.wait({call}, timeout=1.0)
        assert done, "mutate() stayed blocked in send"
        assert isinstance(call.exception(), RtDbError)
        await _wait_until(lambda: len(dials) >= 2)
    finally:
        stalled.gate.set()
        await client.close()


# --- RT-631: frames over 64 KiB ----------------------------------------------

BIG = "é" * 40_000  # 80 KB of UTF-8 in 40k characters


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.mutate(txn(BIG)),
        lambda c: c.schedule(txn(BIG), AfterMs(ms=1)),
        lambda c: c.signal_workflow("w", "go", BIG),
    ],
    ids=["mutate", "schedule", "signal"],
)
async def test_oversize_call_is_refused_and_not_queued(call):
    client, _ = build([FakeConn()])
    with pytest.raises(RtDbError) as err:
        await asyncio.wait_for(call(client), 0.5)
    assert err.value.code == "BAD_REQUEST"
    assert not client._pending_mut and not client._pending_sched and not client._pending_wf


async def test_oversize_subscribe_presence_and_feed_register_nothing():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        client.presence("r", "ok")
        big_query = TableQuery(BIG).collect()
        for call in (
            lambda: client.subscribe(big_query),
            lambda: client.presence("huge", BIG),
            lambda: client.update_presence("r", BIG),
            lambda: client.watch_changes(tables=[BIG]),
        ):
            with pytest.raises(RtDbError, match="frame too large"):
                call()
        await up(client, conn)
        assert [f["type"] for f in frames(conn)] == ["auth", "presence"]
        assert frames(conn, "presence")[0]["state"] == "ok"
    finally:
        await client.close()


async def test_oversize_auth_frame_is_a_rejected_credential():
    async def huge_token() -> str:
        return "t" * 70_000

    conn = FakeConn()
    client, dials = build([conn], get_token=huge_token, backoff_base=0.01)
    try:
        await client.connect()
        await asyncio.sleep(0.05)
        assert conn.sent == [] and len(dials) == 1
        assert client.status().state is ConnectionState.IDLE
    finally:
        await client.close()


# --- RT-632: presenceErr after the join is confirmed -------------------------

MEMBER = '{"connectionId":"%s","user":{"kind":"user"},"state":null}'
SNAPSHOT = '{"type":"presenceSnapshot","room":"r","members":[' + MEMBER % "a" + "]}"
DELTA = '{"type":"presenceDelta","room":"r","seq":1,"joined":[' + MEMBER % "b" + "]}"
RATE_ERR = '{"type":"presenceErr","room":"r","error":{"code":"RATE_LIMITED","message":"slow"}}'


async def test_presence_err_after_the_snapshot_keeps_the_room():
    conn = FakeConn()
    client, _ = build([conn])
    try:
        handle = client.presence("r")
        await up(client, conn)
        await conn.deliver(SNAPSHOT)
        await conn.deliver(RATE_ERR)
        await conn.deliver(DELTA)
        await settle()
        err = handle.error()
        assert err is not None and err.code == "RATE_LIMITED"
        members = await asyncio.wait_for(handle.__aiter__().__anext__(), 0.5)
        assert [m.connection_id for m in members] == ["a", "b"]
        client.leave_presence("r")
        await settle()
        assert frames(conn, "leavePresence")
    finally:
        await client.close()


# --- RT-634: backoff reset --------------------------------


async def test_backoff_grows_against_accept_then_drop_and_resets_after_5s():
    clock = Clock()
    conns = [FakeConn() for _ in range(6)]
    client, dials = build(conns, now=clock.now, sleep=clock.sleep, backoff_base=0.5)
    try:
        await up(client, conns[0])
        for i in range(4):
            clock.delays.clear()
            await conns[i]._inbox.put(None)
            await settle()
            assert clock.delays == [0.5 * 2**i]
            await clock.advance(0.5 * 2**i)
            await conns[i + 1].deliver(AUTH_OK)
            await settle()
            assert len(dials) == i + 2
        await clock.advance(5.0)
        clock.delays.clear()
        await conns[4]._inbox.put(None)
        await settle()
        assert clock.delays == [0.5]
    finally:
        await client.close()


# --- RT-644: server frames over 1 MiB ----------------------------------------


async def test_default_transport_accepts_a_frame_over_1_mib():
    from websockets.asyncio.server import serve

    big = "x" * (2 * 1024 * 1024)
    sessions = 0

    async def handler(ws: Any) -> None:
        nonlocal sessions
        sessions += 1
        async for raw in ws:
            msg = json.loads(raw)
            if msg["type"] == "auth":
                await ws.send(AUTH_OK)
            elif msg["type"] == "subscribe":
                update = {"type": "queryUpdate", "queryId": msg["queryId"], "result": [{"v": big}]}
                await ws.send(json.dumps(update))

    async with serve(handler, "127.0.0.1", 0) as server:
        port = next(iter(server.sockets)).getsockname()[1]
        client = RtDbClient(f"http://127.0.0.1:{port}", "db", _const_token, backoff_base=0.01)
        try:
            sub = client.subscribe(q(1))
            await client.connect()
            value = await asyncio.wait_for(sub.__aiter__().__anext__(), 3.0)
            assert value == [{"v": big}] and sessions == 1
        finally:
            await client.close()


# --- RT-646: a cancelled call -------------------------------------------------


@pytest.mark.parametrize(
    "call",
    [lambda c: c.mutate(txn()), lambda c: c.list_schedules(), lambda c: c.list_workflows()],
    ids=["mutate", "schedule", "workflow"],
)
async def test_cancelled_queued_call_is_never_sent(call):
    conn = FakeConn()
    client, _ = build([conn])
    try:
        task = asyncio.create_task(call(client))
        await settle()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert not client._pending_mut and not client._pending_sched and not client._pending_wf
        await up(client, conn)
        assert [f["type"] for f in frames(conn)] == ["auth"]
    finally:
        await client.close()


async def test_cancelled_in_flight_call_leaves_no_record_after_a_drop():
    conn = FakeConn()
    client, _ = build([conn, FakeConn()], backoff_base=0.01)
    try:
        await up(client, conn)
        task = asyncio.create_task(client.mutate(txn()))
        await settle()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await conn._inbox.put(None)
        await settle()
        assert not client._pending_mut
    finally:
        await client.close()


# --- RT-647: two subscribers, different models --------------------------------


async def test_each_model_gets_its_own_subscription():
    class Item(BaseModel):
        n: int

    conn = FakeConn()
    client, _ = build([conn])
    try:
        typed = client.subscribe(q(1), model=Item)
        plain = client.subscribe(q(1))
        await up(client, conn)
        ids = [f["queryId"] for f in frames(conn, "subscribe")]
        for qid in ids:
            await conn.deliver(
                json.dumps({"type": "queryUpdate", "queryId": qid, "result": [{"n": 1}]})
            )
        await settle()
        assert plain.current() == [{"n": 1}]
        current = typed.current()
        assert current is not None and current[0].n == 1
    finally:
        await client.close()


# --- RT-646: replies for calls cancelled after they were sent -----------------

_ERR = {"code": "INTERNAL", "message": "x"}


async def test_reply_for_a_cancelled_sent_call_keeps_the_session():
    conn = FakeConn()
    client, dials = build([conn, FakeConn()], backoff_base=0.01)
    replies = [
        (client.mutate(txn()), {"type": "mutateOk", "mutId": "mut-1", "results": []}),
        (client.mutate(txn()), {"type": "mutateErr", "mutId": "mut-2", "error": _ERR}),
        (client.list_schedules(), {"type": "scheduleErr", "scheduleId": "sch-3", "error": _ERR}),
        (client.cancel_schedule("j"), {"type": "scheduleAck", "scheduleId": "sch-4", "ok": True}),
        (
            client.list_workflows(),
            {"type": "listWorkflowsOk", "workflowId": "wf-5", "workflows": []},
        ),
        (client.cancel_workflow("w"), {"type": "workflowAck", "workflowId": "wf-6", "ok": True}),
    ]
    try:
        await up(client, conn)
        tasks = []
        for call, _ in replies:
            tasks.append(asyncio.create_task(call))
            await settle()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for _, reply in replies:
            await conn.deliver(json.dumps(reply))
        await settle()
        assert client.status().state is ConnectionState.CONNECTED and len(dials) == 1
        assert not client._pending_mut and not client._pending_sched and not client._pending_wf
    finally:
        await client.close()
