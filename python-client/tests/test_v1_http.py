"""HTTP parity for the schema, document grant and generation-fenced admin routes."""

import json

import httpx
import pytest

from par_rt_db.admin import AsyncRtDbAdminClient, RtDbAdminClient
from par_rt_db.aio_http_client import RtDbAsyncHttpClient
from par_rt_db.http_client import RtDbHttpClient

URL = "https://example.test"


def respond(req: httpx.Request) -> httpx.Response:
    path = req.url.path
    if path.startswith("/share/"):
        assert not ({"authorization", "cookie"} & set(req.headers))
        assert req.method == "GET"
        if path == "/share/grant/signed-url":
            assert req.url.params["ttlSeconds"] == "30"
            return httpx.Response(200, json={"url": "blob", "expiresAt": 99})
        assert path == "/share/grant"
        return httpx.Response(200, json={"_id": "a"})
    if path.startswith("/admin/"):
        assert req.headers["authorization"] == "Bearer admin"
        assert path == "/admin/db/demo/quiesce"
        if req.method == "DELETE":
            assert req.headers["x-rtdb-quiesce-generation"] == "17"
        return httpx.Response(200, json={"generation": 17, "quiesced": req.method == "POST"})
    assert req.headers["authorization"] == "Bearer machine"
    if req.method == "GET":
        assert path == "/api/db/demo/schema"
        return httpx.Response(200, json={"tables": {}})
    if req.method == "POST":
        assert path == "/api/db/demo/share-grants"
        assert json.loads(req.content) == {
            "table": "docs",
            "id": "a",
            "blobId": "b",
            "ttlSeconds": 60,
        }
        return httpx.Response(200, json={"token": "grant", "url": "shared", "expiresAt": 99})
    assert (req.method, path) == ("DELETE", "/api/db/demo/share-grants/grant")
    return httpx.Response(200, json={"ok": True})


def test_sync_routes() -> None:
    with RtDbHttpClient(URL, "demo", "machine", transport=httpx.MockTransport(respond)) as client:
        assert client.fetch_schema().tables == {}
        grant = client.mint_share_grant("docs", "a", blob_id="b", ttl_seconds=60)
        assert client.read_share(grant.token) == {"_id": "a"}
        assert client.get_share_signed_url(grant.token, ttl_seconds=30).url == "blob"
        client.revoke_share_grant(grant.token)
        with pytest.raises(ValueError):
            client.read_share("..")
    with RtDbAdminClient(URL, "admin", transport=httpx.MockTransport(respond)) as admin:
        assert not admin.get_quiesce("demo").quiesced
        state = admin.quiesce("demo")
        assert state.quiesced
        assert not admin.unquiesce("demo", state.generation).quiesced


async def test_async_routes() -> None:
    async with RtDbAsyncHttpClient(
        URL, "demo", "machine", transport=httpx.MockTransport(respond)
    ) as client:
        assert (await client.fetch_schema()).tables == {}
        grant = await client.mint_share_grant("docs", "a", blob_id="b", ttl_seconds=60)
        assert await client.read_share(grant.token) == {"_id": "a"}
        assert (await client.get_share_signed_url(grant.token, ttl_seconds=30)).url == "blob"
        await client.revoke_share_grant(grant.token)
    async with AsyncRtDbAdminClient(URL, "admin", transport=httpx.MockTransport(respond)) as admin:
        assert not (await admin.get_quiesce("demo")).quiesced
        state = await admin.quiesce("demo")
        assert state.quiesced
        assert not (await admin.unquiesce("demo", state.generation)).quiesced
