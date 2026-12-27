"""Round 7 races over a real websockets loopback: the peer stops reading after authOk."""

import asyncio
import json
from collections import Counter

import pytest
import websockets

from par_rt_db import AfterMs, Mutation
from par_rt_db.ws_client import ConnectionState, RtDbClient

from .test_ws_routing import _const_token, _wait_until

AUTH_OK = '{"type":"authOk","user":{"kind":"machine"}}'
BIG = "x" * 6_000_000


@pytest.fixture(autouse=True)
def _allow_big_frames(monkeypatch):
    # Only frames this large fill the loopback buffer. The client refuses them
    # by default because the server would.
    monkeypatch.setattr("par_rt_db.ws_client._MAX_FRAME_BYTES", 2 * len(BIG))


def txn(name):
    return Mutation.builder().insert("items", {"name": name}).build()


async def _wait_send_blocked(client, timeout=3.0):
    """Wait until the send lock is actually held (the real socket buffer filled).
    A real loopback cannot be forced to block within a fixed sleep, so if it
    never blocks within `timeout` the test cannot prove its point -> skip, never
    fail (the deterministic coverage is test_ws_review_r7.py's fake-conn version)."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if client._send_lock.locked():
            return
        await asyncio.sleep(0.02)
    pytest.skip("send never blocked on the loopback buffer; see the fake-conn test")


async def serve(resume, seen, *, abort_first=False):
    n = 0

    async def handler(ws):
        nonlocal n
        n += 1
        me = n
        await ws.recv()
        await ws.send(AUTH_OK)
        if me == 1:
            await resume.wait()
            if abort_first:
                ws.transport.abort()
                return
        async for raw in ws:
            m = json.loads(raw)
            seen.append((me, m["type"], m.get("mutId") or m.get("scheduleId")))

    return await websockets.serve(
        handler, "127.0.0.1", 0, max_size=None, max_queue=1, compression=None
    )


async def test_real_calls_during_flush_sent_once():
    resume, seen = asyncio.Event(), []
    srv = await serve(resume, seen)
    port = srv.sockets[0].getsockname()[1]
    client = RtDbClient(f"http://127.0.0.1:{port}", "db", get_token=_const_token)
    tasks: list[asyncio.Task] = [
        asyncio.create_task(client.mutate(txn(BIG))) for _ in range(3)
    ]  # queued before connect
    await asyncio.sleep(0)
    await client.connect()
    await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
    await _wait_send_blocked(client)
    tasks.append(asyncio.create_task(client.schedule(txn("job"), AfterMs(ms=1000))))
    await asyncio.sleep(0.1)
    resume.set()
    await asyncio.sleep(2)
    print("server saw:", seen)
    await client.close()
    await asyncio.gather(*tasks, return_exceptions=True)
    srv.close()
    assert max(Counter(i for _, _, i in seen).values()) == 1


async def test_real_mutate_blocked_then_dropped_settles():
    resume, seen = asyncio.Event(), []
    srv = await serve(resume, seen, abort_first=True)
    port = srv.sockets[0].getsockname()[1]
    client = RtDbClient(f"http://127.0.0.1:{port}", "db", get_token=_const_token, backoff_base=0.05)
    await client.connect()
    await _wait_until(lambda: client.status().state is ConnectionState.CONNECTED)
    tasks = [asyncio.create_task(client.mutate(txn(BIG))) for _ in range(4)]
    await _wait_send_blocked(client)
    resume.set()
    await asyncio.sleep(2)
    done = [t.done() for t in tasks]
    print("state", client.status().state, "settled:", done, "seen on conn 2:", seen)
    resent = {i for _, _, i in seen}
    lost = [f"mut-{n}" for n, d in enumerate(done, 1) if not d and f"mut-{n}" not in resent]
    await client.close()
    await asyncio.gather(*tasks, return_exceptions=True)
    srv.close()
    assert lost == []


async def test_real_close_during_handshake_drops_socket():
    gone = asyncio.Event()

    async def handler(ws):
        await ws.recv()  # auth; never answered
        await ws.wait_closed()
        gone.set()

    srv = await websockets.serve(handler, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    client = RtDbClient(f"http://127.0.0.1:{port}", "db", get_token=_const_token)
    await client.connect()
    await asyncio.sleep(0.2)
    await client.close()
    try:
        await asyncio.wait_for(gone.wait(), 3)
    finally:
        srv.close()
