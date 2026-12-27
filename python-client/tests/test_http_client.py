"""Tests for ``par_rt_db.http_client.RtDbHttpClient``.

Mirrors ``rust-client/src/http.rs``'s test coverage at a high level: data-plane
query/mutate result parsing, the ``{code, message}`` error envelope, the admin
control plane (``/admin/*``), owner-bypass admin data access
(``/admin/db/{db}/*``), and the storage surface (raw-body upload, DELETE,
metadata, public URL). Uses ``httpx.MockTransport`` (in-process, no port).

The mock-server pattern mirrors ``rust-client``'s ``wiremock`` setup: each test
stubs the routes the client should hit and asserts on the wire request the
client actually sent.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from par_rt_db import (
    ErrorCode,
    Mutation,
    RtDbError,
    RtDbHttpClient,
    TableQuery,
    t,
)
from par_rt_db.http_client import (
    EnrollResult,
    FileMetadata,
    HostCapability,
    MintedToken,
    UploadResult,
)
from par_rt_db.schema import Schema

BEARER = "Bearer machine-token"
ADMIN_BEARER = "Bearer admin-key"
DB = "t<uuid>"

RouteResponse = httpx.Response | Callable[[httpx.Request], httpx.Response]


def _client(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    url: str = "https://rtdb.example",
    db: str = DB,
    token: str = "machine-token",
) -> RtDbHttpClient:
    """Build a client whose httpx.Client uses an in-process ``MockTransport``."""
    return RtDbHttpClient(url, db, token, transport=httpx.MockTransport(handler))


def _handler_map(
    routes: dict[tuple[str, str, str], RouteResponse],
) -> Callable[[httpx.Request], httpx.Response]:
    """Build a MockTransport handler from a route table.

    Keys are ``(method, path, body_contains)`` triples (``body_contains=""``
    skips the body check, matching on method + path only). Values are either an
    ``httpx.Response`` or a ``(request) -> httpx.Response`` callable.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        # request.url.path excludes the query string; compare on path only.
        key_path = request.url.path
        for (method, path, body_contains), response in routes.items():
            if request.method != method:
                continue
            if path != key_path:
                continue
            if body_contains and body_contains not in request.content.decode("utf-8", "replace"):
                continue
            if callable(response):
                return response(request)
            return response
        return httpx.Response(404, text=f"no mock for {request.method} {key_path}")

    return handler


# --- data plane: query ------------------------------------------------------


def test_run_collect_posts_query_and_parses_list_result() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["request"] = request
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={"result": [{"_id": "a", "n": 1}, {"_id": "b", "n": 2}]},
        )

    client = _client(handler)
    q = TableQuery("items").with_index("by_status").eq("active").take(2)
    got: list[dict[str, Any]] = client.run(q)
    assert isinstance(got, list)
    assert len(got) == 2
    # route + bearer
    assert captured["request"].method == "POST"
    assert captured["request"].url.path == "/api/query"
    assert captured["request"].headers["authorization"] == BEARER
    # body shape: {db, query: {...}} with snake_case Query keys
    assert captured["body"]["db"] == DB
    assert captured["body"]["query"]["table"] == "items"
    assert captured["body"]["query"]["index"] == "by_status"
    assert captured["body"]["query"]["eq"] == ["active"]
    assert captured["body"]["query"]["take"] == 2


def test_run_count_parses_int() -> None:
    client = _client(
        _handler_map({("POST", "/api/query", ""): httpx.Response(200, json={"result": 5})})
    )
    n: int = client.run(TableQuery("items").count())
    assert n == 5


def test_query_alias_matches_run() -> None:
    assert RtDbHttpClient.query is RtDbHttpClient.run


def test_get_returns_optional_doc() -> None:
    client = _client(
        _handler_map(
            {("POST", "/api/query", '"get"'): httpx.Response(200, json={"result": {"_id": "a"}})}
        )
    )
    some: dict[str, Any] | None = client.get("items", "a")
    assert some == {"_id": "a"}


def test_get_miss_returns_none() -> None:
    client = _client(
        _handler_map({("POST", "/api/query", ""): httpx.Response(200, json={"result": None})})
    )
    assert client.get("items", "missing") is None


def test_find_one_by_index_hit_returns_doc() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"result": {"_id": "u1", "email": "a@b.com"}})

    client = _client(handler)
    got: dict[str, Any] | None = client.find_one_by_index("users", "by_email", "a@b.com")
    assert got == {"_id": "u1", "email": "a@b.com"}
    # first terminal is set on the wire
    assert captured["body"]["query"]["first"] is True
    assert captured["body"]["query"]["eq"] == ["a@b.com"]


def test_run_parses_first_terminal_none() -> None:
    client = _client(
        _handler_map({("POST", "/api/query", ""): httpx.Response(200, json={"result": None})})
    )
    assert client.run(TableQuery("items").with_index("i").eq("a").first()) is None


# --- data plane: mutate -----------------------------------------------------


def test_mutate_posts_and_parses_step_results() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"results": [{"id": "new1"}, None]})

    client = _client(handler)
    txn = Mutation.builder().insert("items", {"name": "x"}).patch("items", "i1", {"y": 1}).build()
    res = client.mutate(txn)
    assert len(res) == 2
    # ``{id}`` with no ``inserted`` parses as the Insert variant.
    from par_rt_db.mutation import _StepInsert

    assert isinstance(res[0], _StepInsert)
    assert res[0].id == "new1"
    assert res[1] is None
    # body shape: {db, txn: {steps: [...]}}; no idempotencyKey when None.
    assert captured["body"]["db"] == DB
    assert "idempotencyKey" not in captured["body"]
    assert captured["body"]["txn"]["steps"][0]["op"] == "insert"


def test_mutate_sends_idempotency_key_when_given() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"results": []})

    client = _client(handler)
    txn = Mutation.builder().delete("items", "i1").build()
    client.mutate(txn, idempotency_key="k1")
    assert captured["body"]["idempotencyKey"] == "k1"


def test_upsert_by_index_inserts_when_no_match() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={"results": [{"id": "new1", "inserted": True}]},
        )

    client = _client(handler)
    res = client.upsert_by_index("users", "by_email", "a@b.com", {"email": "a@b.com"}, {"n": 1})
    from par_rt_db.mutation import _StepUpsert

    assert isinstance(res, _StepUpsert)
    assert res.id == "new1"
    assert res.inserted is True
    # the one-step txn uses the upsert op
    step = captured["body"]["txn"]["steps"][0]
    assert step["op"] == "upsert"
    assert step["eq"] == ["a@b.com"]


# --- data plane: mutate batch ------------------------------------------------


def test_mutate_batch_parses_aligned_outcomes() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "results": [
                    {"ok": True, "results": [{"id": "new1"}]},
                    {"ok": False, "error": {"code": "NOT_FOUND", "message": "no such table"}},
                ]
            },
        )

    client = _client(handler)
    txn = Mutation.builder().insert("items", {"name": "x"}).build()
    out = client.mutate_batch([txn, txn], idempotency_keys=["k1", None])

    assert len(out) == 2
    assert out[0].ok
    assert out[0].results == [{"id": "new1"}]
    assert out[0].error is None
    assert not out[1].ok
    assert out[1].results is None
    assert out[1].error is not None
    assert out[1].error.code == "NOT_FOUND"
    # body shape: {db, txns: [{txn, idempotencyKey?}, ...]}
    assert captured["body"]["db"] == DB
    entries = captured["body"]["txns"]
    assert len(entries) == 2
    assert entries[0]["idempotencyKey"] == "k1"
    assert "idempotencyKey" not in entries[1]
    assert entries[0]["txn"]["steps"][0]["op"] == "insert"


# --- data plane: scheduling + batch query -----------------------------------


def test_schedule_posts_when_and_txn_returns_id() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"id": "sch-1"})

    from par_rt_db.wire import AfterMs

    client = _client(handler)
    txn = Mutation.builder().insert("items", {"name": "x"}).build()
    sid = client.schedule(txn, AfterMs(ms=5000))
    assert sid == "sch-1"
    assert captured["body"]["db"] == DB
    assert captured["body"]["when"] == {"type": "afterMs", "ms": 5000}
    assert captured["body"]["txn"]["steps"][0]["op"] == "insert"


def test_schedule_manage_ops_post_to_id_paths() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"ok": True})

    client = _client(handler)
    assert client.cancel_schedule("sch-1") is True
    assert client.pause_schedule("sch-1") is True
    assert client.resume_schedule("sch-1") is True
    assert seen == [
        "/api/schedule/sch-1/cancel",
        "/api/schedule/sch-1/pause",
        "/api/schedule/sch-1/resume",
    ]


def test_schedule_manage_op_no_op_resolves_false() -> None:
    # 200 {ok: false} = unknown/terminal id: a no-op that resolves False —
    # same contract as the WS scheduleAck bare ok:false arm, never a raise.
    client = _client(lambda r: httpx.Response(200, json={"ok": False}))
    assert client.cancel_schedule("sch-gone") is False
    assert client.pause_schedule("sch-gone") is False
    assert client.resume_schedule("sch-gone") is False


def test_schedule_manage_op_error_envelope_raises() -> None:
    client = _client(
        lambda r: httpx.Response(404, json={"code": "NOT_FOUND", "message": "missing job"})
    )
    with pytest.raises(RtDbError) as ei:
        client.cancel_schedule("sch-1")
    assert ei.value.code.value == "NOT_FOUND"
    assert ei.value.status_code == 404


def test_list_schedules_returns_schedule_info_list() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert json.loads(request.content) == {"db": DB}
        return httpx.Response(
            200,
            json={
                "schedules": [
                    {
                        "id": "sch-1",
                        "kind": "oneshot",
                        "dueAt": 1000,
                        "status": "pending",
                        "createdAt": 500,
                        "firedCount": 0,
                    },
                    {
                        "id": "sch-2",
                        "kind": "cron",
                        "dueAt": 2000,
                        "status": "running",
                        "cron": "0 9 * * *",
                        "createdAt": 500,
                        "firedCount": 3,
                    },
                ]
            },
        )

    client = _client(handler)
    schedules = client.list_schedules()
    assert [s.id for s in schedules] == ["sch-1", "sch-2"]
    assert schedules[0].kind == "oneshot"
    assert schedules[0].fired_count == 0
    assert schedules[1].cron == "0 9 * * *"


def test_claim_schedules_posts_db_limit_leasems_and_decodes_jobs() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "jobs": [
                    {
                        "id": "job-1",
                        "kind": "cron",
                        "dueAt": 1000,
                        "txn": {"steps": []},
                        "cron": "*/5 * * * *",
                        "leaseGeneration": 3,
                        "leaseDeadlineMs": 86_000,
                    },
                    {
                        "id": "job-2",
                        "kind": "oneshot",
                        "dueAt": 2000,
                        "txn": {"steps": []},
                        "leaseGeneration": 1,
                        "leaseDeadlineMs": 87_000,
                    },
                ]
            },
        )

    client = _client(handler)
    jobs = client.claim_schedules(limit=2, lease_ms=30_000)
    assert captured["body"] == {"db": DB, "limit": 2, "leaseMs": 30_000}
    assert [j.id for j in jobs] == ["job-1", "job-2"]
    assert jobs[0].kind == "cron"
    assert jobs[0].lease_generation == 3
    assert jobs[0].lease_deadline_ms == 86_000
    assert jobs[0].cron == "*/5 * * * *"
    assert jobs[1].every_ms is None and jobs[1].cron is None
    assert jobs[1].lease_generation == 1


def test_claim_schedules_body_omits_unset_options() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"jobs": []})

    client = _client(handler)
    assert client.claim_schedules() == []
    assert captured["body"] == {"db": DB}


@pytest.mark.parametrize("op", ["complete", "retry", "fail"])
def test_finalize_ops_post_to_id_paths(op: str) -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _client(handler)
    if op == "complete":
        ok = client.complete_schedule("job-1", lease=3)
    elif op == "retry":
        ok = client.retry_schedule("job-1", lease=3, delay_ms=5_000, error="flaky")
    else:
        ok = client.fail_schedule("job-1", lease=3, error="boom")
    assert ok is True
    assert captured["path"] == f"/api/schedule/job-1/{op}"
    expected: dict[str, Any] = {"db": DB, "lease": 3}
    if op == "retry":
        expected["delayMs"] = 5_000
        expected["error"] = "flaky"
    elif op == "fail":
        expected["error"] = "boom"
    assert captured["body"] == expected


def test_finalize_op_stale_lease_conflict_raises() -> None:
    # The server rejects a stale fencing token with 409 CONFLICT; the client
    # surfaces the envelope like any other error.
    client = _client(
        lambda r: httpx.Response(409, json={"code": "CONFLICT", "message": "stale lease"})
    )
    with pytest.raises(RtDbError) as ei:
        client.complete_schedule("job-1", lease=1)
    assert ei.value.code.value == "CONFLICT"
    assert ei.value.status_code == 409


def test_batch_query_returns_one_outcome_per_input() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "results": [
                    {"ok": True, "result": [{"_id": "i1"}]},
                    {"ok": False, "error": {"code": "NOT_FOUND", "message": "no index"}},
                ]
            },
        )

    client = _client(handler)
    outcomes = client.batch_query([TableQuery("items").collect(), TableQuery("items").first()])
    assert captured["body"]["db"] == DB
    assert len(captured["body"]["queries"]) == 2
    assert len(outcomes) == 2
    assert outcomes[0].ok is True
    assert outcomes[0].result == [{"_id": "i1"}]
    assert outcomes[1].ok is False
    assert outcomes[1].error is not None
    assert outcomes[1].error.code == "NOT_FOUND"


# --- error envelope ---------------------------------------------------------


def test_error_envelope_becomes_rtdb_error() -> None:
    client = _client(
        _handler_map(
            {
                ("POST", "/api/query", ""): httpx.Response(
                    409,
                    json={"code": "PRECONDITION_FAILED", "message": "version mismatch"},
                )
            }
        )
    )
    with pytest.raises(RtDbError) as ei:
        client.run(TableQuery("items").count())
    err = ei.value
    assert err.code.value == "PRECONDITION_FAILED"
    assert err.message == "version mismatch"
    assert err.status_code == 409


def test_non_envelope_error_is_internal_with_status_in_message() -> None:
    client = _client(
        _handler_map({("POST", "/api/query", ""): httpx.Response(500, text="gateway down")})
    )
    with pytest.raises(RtDbError) as ei:
        client.run(TableQuery("items").count())
    assert err_internal(ei.value)
    assert "500" in ei.value.message


@pytest.mark.parametrize(
    "body",
    ["not-json", "", "null", "[1, 2]"],
    ids=["invalid-json", "empty", "literal-null", "json-array"],
)
def test_2xx_without_json_object_body_is_rtdb_error(body: str) -> None:
    """A 2xx that is not a JSON object raises RtDbError INTERNAL naming the
    route (ts/rust/swift parity) — never a raw JSONDecodeError from the
    caller's ``resp.json()["result"]`` subscript."""
    client = _client(_handler_map({("POST", "/api/query", ""): httpx.Response(200, text=body)}))
    with pytest.raises(RtDbError) as ei:
        client.run(TableQuery("items").count())
    assert err_internal(ei.value)
    assert ei.value.message == "/api/query returned 2xx with no JSON object body"


def test_2xx_json_object_result_still_returns_result() -> None:
    """Control for the guard above: a well-formed ``{result: ...}`` body
    passes through unchanged."""
    client = _client(
        _handler_map({("POST", "/api/query", ""): httpx.Response(200, json={"result": 7})})
    )
    assert client.run(TableQuery("items").count()) == 7


def err_internal(err: RtDbError) -> bool:
    from par_rt_db.errors import ErrorCode

    return err.code is ErrorCode.INTERNAL


# --- storage ----------------------------------------------------------------


def test_upload_posts_raw_bytes_and_returns_metadata() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["content"] = request.content
        captured["headers"] = dict(request.headers)
        return httpx.Response(
            200,
            json={"id": "f1", "sha256": "abc", "size": 9, "contentType": "image/png"},
        )

    client = _client(handler)
    up = client.upload(b"raw-bytes", content_type="image/png")
    assert isinstance(up, UploadResult)
    assert up.id == "f1"
    assert up.size == 9
    assert up.content_type == "image/png"
    # raw body (NOT json-wrapped)
    assert captured["content"] == b"raw-bytes"
    assert captured["headers"]["content-type"] == "image/png"
    assert captured["headers"]["authorization"] == BEARER


def test_upload_streams_file_like_object() -> None:
    """ENH-021: an ``io.BytesIO`` (file-like) round-trips and streams."""
    import io

    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["content"] = request.content
        captured["headers"] = dict(request.headers)
        return httpx.Response(
            200,
            json={"id": "f2", "sha256": "dead", "size": 23, "contentType": "image/png"},
        )

    client = _client(handler)
    up = client.upload(io.BytesIO(b"file-like-streamed-body"), content_type="image/png")
    assert isinstance(up, UploadResult)
    assert up.id == "f2"
    assert up.size == 23
    assert captured["content"] == b"file-like-streamed-body"
    assert captured["headers"]["content-type"] == "image/png"
    # httpx sets Content-Length when the file-like object supports seek (BytesIO does)
    assert captured["headers"]["content-length"] == "23"


def test_upload_streams_iterable_of_bytes() -> None:
    """ENH-021: an iterable of bytes chunks round-trips and streams (chunked)."""

    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["content"] = request.content
        captured["headers"] = dict(request.headers)
        return httpx.Response(
            200,
            json={"id": "f3", "sha256": "beef", "size": 14, "contentType": "image/png"},
        )

    client = _client(handler)
    up = client.upload(iter([b"chunk1-", b"chunk2"]), content_type="image/png")
    assert isinstance(up, UploadResult)
    assert up.id == "f3"
    assert up.size == 14
    assert captured["content"] == b"chunk1-chunk2"
    # iter() returns a non-file-like iterator → chunked transfer-encoding
    assert captured["headers"]["transfer-encoding"] == "chunked"
    assert "content-length" not in captured["headers"]


def test_upload_rejects_wrong_type() -> None:
    """A wrong-type input raises RtDbError(BAD_REQUEST) before any request."""
    from par_rt_db import ErrorCode

    client = _client(lambda req: httpx.Response(200, json={}))
    for bad in ("not-bytes", 42, 3.14, {"oops": True}, None):
        with pytest.raises(RtDbError) as ei:
            client.upload(bad)  # type: ignore[arg-type]
        assert ei.value.code is ErrorCode.BAD_REQUEST


def test_delete_file_posts_to_storage_path() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        return httpx.Response(200, json={"ok": True})

    client = _client(handler)
    client.delete_file("f1")
    assert captured["method"] == "DELETE"
    assert captured["path"] == f"/api/storage/{DB}/f1"


def test_get_file_metadata_returns_file_metadata_model() -> None:
    client = _client(
        _handler_map(
            {
                ("GET", f"/api/storage/{DB}/f1/metadata", ""): httpx.Response(
                    200,
                    json={
                        "id": "f1",
                        "sha256": "abc",
                        "size": 9,
                        "creationTime": 5,
                    },
                )
            }
        )
    )
    meta = client.get_file_metadata("f1")
    assert isinstance(meta, FileMetadata)
    assert meta.size == 9
    assert meta.creation_time == 5
    assert meta.content_type is None  # omitted by the server → default


def test_list_files_storage_returns_file_metadata_models() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["headers"] = dict(request.headers)
        return httpx.Response(
            200,
            json={
                "files": [
                    {
                        "id": "f2",
                        "sha256": "bbb",
                        "size": 3,
                        "contentType": "text/plain",
                        "creationTime": 20,
                    },
                    {"id": "f1", "sha256": "abc", "size": 9, "creationTime": 10},
                ]
            },
        )

    client = _client(handler)
    files = client.list_files()
    assert captured["path"] == f"/api/storage/{DB}"
    assert captured["headers"]["authorization"] == BEARER
    assert all(isinstance(f, FileMetadata) for f in files)
    assert [f.id for f in files] == ["f2", "f1"]
    assert files[0].content_type == "text/plain"
    assert files[0].creation_time == 20
    assert files[1].content_type is None  # contentType absent → default


def test_list_files_storage_paging_query_params() -> None:
    queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        queries.append(request.url.query.decode())
        return httpx.Response(200, json={"files": []})

    client = _client(handler)
    client.list_files()
    client.list_files(limit=2, offset=4)
    assert queries == ["", "limit=2&offset=4"]


def test_get_url_is_base_plus_storage_id_no_request() -> None:
    # No mock handler installed → any request would fail; get_url makes none.
    client = _client(lambda r: httpx.Response(500))
    assert client.get_url("f1") == "https://rtdb.example/storage/f1"


def test_transform_url_emits_params_in_order() -> None:
    from urllib.parse import parse_qs, urlparse

    client = _client(lambda r: httpx.Response(500))
    url = client.transform_url("f1", w=100, h=50, fit="cover", q=80, format="jpeg")
    assert url == "https://rtdb.example/storage/f1?w=100&h=50&fit=cover&q=80&format=jpeg"
    # Query keys must appear in the deterministic order w, h, fit, q, format.
    qs = parse_qs(urlparse(url).query)
    assert list(qs) == ["w", "h", "fit", "q", "format"]


def test_transform_url_omits_unset_opts() -> None:
    from urllib.parse import parse_qs, urlparse

    client = _client(lambda r: httpx.Response(500))
    qs = parse_qs(urlparse(client.transform_url("f1", w=64)).query)
    assert list(qs) == ["w"]


def test_transform_url_omits_format_auto() -> None:
    from urllib.parse import urlparse

    client = _client(lambda r: httpx.Response(500))
    # "auto" is the server default — omitted to keep the URL minimal.
    url = client.transform_url("f1", w=100, format="auto")
    assert url == "https://rtdb.example/storage/f1?w=100"
    assert "format" not in urlparse(url).query


# --- admin control plane ----------------------------------------------------


def _admin_client(handler: Any) -> RtDbHttpClient:
    return _client(handler, token="admin-key")


def test_admin_create_db_posts_name() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        captured["auth"] = request.headers["authorization"]
        return httpx.Response(200, json={"ok": True, "creationId": "c1"})

    client = _admin_client(handler)
    assert client.create_db("kanban") == "c1"
    assert captured["body"] == {"name": "kanban"}
    assert captured["auth"] == ADMIN_BEARER


def test_admin_delete_db_posts_name_and_confirm() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.delete_db("kanban", "kanban")
    assert captured["body"] == {"name": "kanban", "confirm": "kanban"}


def test_admin_delete_db_surfaces_confirmation_mismatch_envelope() -> None:
    client = _admin_client(
        _handler_map(
            {
                ("POST", "/admin/delete-db", ""): httpx.Response(
                    400,
                    json={
                        "code": "BAD_REQUEST",
                        "message": "confirmation does not match database name",
                    },
                )
            }
        )
    )
    with pytest.raises(RtDbError) as ei:
        client.delete_db("kanban", "wrong")
    assert ei.value.code.value == "BAD_REQUEST"
    assert ei.value.message == "confirmation does not match database name"


def test_admin_push_schema_serializes_schema_json() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    schema = Schema.builder().table("notes", lambda tb: tb.field("body", t.string())).build()
    client.push_schema("kanban", schema)
    assert captured["body"]["db"] == "kanban"
    assert captured["body"]["schema"]["tables"]["notes"]["fields"]["body"] == {"type": "string"}


def test_admin_list_dbs_returns_databases() -> None:
    client = _admin_client(
        _handler_map(
            {("GET", "/admin/dbs", ""): httpx.Response(200, json={"databases": ["kanban", "demo"]})}
        )
    )
    assert client.list_dbs() == ["kanban", "demo"]


def test_admin_mint_token_returns_token_id_and_token() -> None:
    client = _admin_client(
        _handler_map(
            {
                ("POST", "/admin/mint-token", ""): httpx.Response(
                    200, json={"tokenId": "id1", "token": "secret"}
                )
            }
        )
    )
    minted = client.mint_token("kanban", "cli")
    assert isinstance(minted, MintedToken)
    assert minted.token_id == "id1"
    assert minted.token == "secret"


def test_admin_mint_token_sends_capability_body() -> None:
    """The legacy client forwards ``readOnly``/``expiresAt``/``tables`` to the
    wire body (capability parity with ``RtDbAdminClient.mint_token``)."""
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"tokenId": "id2", "token": "secret2"})

    client = _admin_client(handler)
    minted = client.mint_token(
        "kanban", "scraper", read_only=True, tables=["users"], expires_at=1700000000000
    )
    assert isinstance(minted, MintedToken)
    assert minted.token_id == "id2"
    assert captured["body"] == {
        "db": "kanban",
        "name": "scraper",
        "readOnly": True,
        "expiresAt": 1700000000000,
        "tables": ["users"],
    }


def test_admin_mint_token_omits_optional_body_fields_by_default() -> None:
    """The two-arg ``mint_token(db, name)`` call still works and omits
    ``expiresAt``/``tables``; ``readOnly`` is always sent (False default)."""
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"tokenId": "id3", "token": "secret3"})

    client = _admin_client(handler)
    client.mint_token("kanban", "ci")
    assert captured["body"] == {"db": "kanban", "name": "ci", "readOnly": False}
    assert "expiresAt" not in captured["body"]
    assert "tables" not in captured["body"]


def test_top_level_minted_token_is_http_client_minted_token() -> None:
    """Regression: ``from par_rt_db import MintedToken`` (routed via the package
    ``__getattr__`` to ``admin``, which re-exports it) and
    ``from par_rt_db.http_client import MintedToken`` must be the SAME class —
    otherwise ``isinstance(obj, MintedToken)`` is silently False (the ENH-005
    footgun this test locks down)."""
    import par_rt_db
    from par_rt_db.http_client import MintedToken as HttpClientMintedToken
    from par_rt_db.http_client import TokenInfo as HttpClientTokenInfo

    assert par_rt_db.MintedToken is HttpClientMintedToken
    assert par_rt_db.MintedToken is MintedToken
    assert par_rt_db.TokenInfo is HttpClientTokenInfo


def test_admin_revoke_token_posts_token_id() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.revoke_token("tid")
    assert captured["body"] == {"tokenId": "tid"}


def test_admin_export_db_returns_jsonl_text() -> None:
    jsonl = '{"kind":"schema","schema":{"tables":{}}}\n'
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["query"] = dict(request.url.params)
        return httpx.Response(200, text=jsonl)

    client = _admin_client(handler)
    assert client.export_db("kanban") == jsonl
    assert captured["query"] == {"db": "kanban"}


def test_admin_import_db_posts_ndjson_body() -> None:
    jsonl = '{"kind":"schema","schema":{"tables":{}}}\n'
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["query"] = dict(request.url.params)
        captured["content"] = request.content.decode("utf-8")
        captured["content_type"] = request.headers["content-type"]
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.import_db("kanban", jsonl)
    assert captured["query"] == {"db": "kanban"}
    assert captured["content"] == jsonl
    assert captured["content_type"] == "application/x-ndjson"


def test_admin_allowlist_add_posts_db_action_add_email() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.allowlist_add("kanban", "user@example.com")
    assert captured["body"] == {
        "db": "kanban",
        "action": "add",
        "email": "user@example.com",
    }


def test_admin_allowlist_remove_posts_db_action_remove_email() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.allowlist_remove("kanban", "user@example.com")
    assert captured["body"] == {
        "db": "kanban",
        "action": "remove",
        "email": "user@example.com",
    }


def test_admin_allowlist_list_returns_emails() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["query"] = dict(request.url.params)
        return httpx.Response(200, json={"emails": ["a@b.com", "c@d.com"]})

    client = _admin_client(handler)
    assert client.allowlist_list("kanban") == ["a@b.com", "c@d.com"]
    assert captured["query"] == {"db": "kanban"}


def test_admin_admins_list_returns_members() -> None:
    client = _admin_client(
        _handler_map(
            {
                ("GET", "/admin/admins", ""): httpx.Response(
                    200,
                    json={
                        "admins": [
                            {"email": "a@b.com", "githubId": 123},
                            {"email": "c@d.com"},
                        ]
                    },
                )
            }
        )
    )
    from par_rt_db.http_client import AdminMember

    members = client.admins_list()
    assert len(members) == 2
    assert isinstance(members[0], AdminMember)
    assert members[0].email == "a@b.com"
    assert members[0].github_id == 123
    assert members[1].github_id is None


def test_admin_admins_add_posts_email_and_optional_github_id() -> None:
    captured: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.admins_add("a@b.com", github_id=123)
    client.admins_add("c@d.com")
    assert captured[0] == {"email": "a@b.com", "githubId": 123}
    # githubId omitted entirely when None
    assert captured[1] == {"email": "c@d.com"}


def test_admin_admins_remove_uses_delete_with_body() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"ok": True})

    client = _admin_client(handler)
    client.admins_remove("a@b.com")
    assert captured["method"] == "DELETE"
    assert captured["body"] == {"email": "a@b.com"}


def test_admin_list_tokens_returns_token_info() -> None:
    """The server (ENH-005) always serializes the 7-field shape; the mock must
    match the real wire so the ``extra="forbid"`` model exercises the new
    ``expiresAt``/``readOnly``/``tables`` fields, not a frozen old 4-field one."""
    client = _admin_client(
        _handler_map(
            {
                ("GET", "/admin/tokens", ""): httpx.Response(
                    200,
                    json={
                        "tokens": [
                            {
                                "id": "t1",
                                "name": "scraper",
                                "createdAt": 500,
                                "revoked": False,
                                "expiresAt": 1700000000000,
                                "readOnly": True,
                                "tables": ["users"],
                            },
                            {
                                "id": "t2",
                                "name": "ci",
                                "createdAt": 600,
                                "revoked": True,
                                "expiresAt": None,
                                "readOnly": False,
                                "tables": None,
                            },
                        ]
                    },
                )
            }
        )
    )
    from par_rt_db.http_client import TokenInfo

    tokens = client.list_tokens("kanban")
    assert len(tokens) == 2
    assert isinstance(tokens[0], TokenInfo)
    # restricted row — capability fields populated
    assert tokens[0].id == "t1"
    assert tokens[0].created_at == 500
    assert tokens[0].expires_at == 1700000000000
    assert tokens[0].read_only is True
    assert tokens[0].tables == ["users"]
    # full-access row — null/false/None defaults
    assert tokens[1].revoked is True
    assert tokens[1].expires_at is None
    assert tokens[1].read_only is False
    assert tokens[1].tables is None


def test_admin_get_schema_returns_schema_def() -> None:
    client = _admin_client(
        _handler_map(
            {
                ("GET", "/admin/dbs/kanban/schema", ""): httpx.Response(
                    200,
                    json={"tables": {"notes": {"fields": {"body": {"type": "string"}}}}},
                )
            }
        )
    )
    schema = client.get_schema("kanban")
    assert "notes" in schema.tables


def test_admin_db_stats_returns_table_stats() -> None:
    client = _admin_client(
        _handler_map(
            {
                ("GET", "/admin/dbs/kanban/stats", ""): httpx.Response(
                    200,
                    json={
                        "tables": [{"name": "notes", "rowCount": 5, "sizeBytes": 4096}],
                        "totalSizeBytes": 4096,
                        "tablesQuota": 10,
                        "tablesUsed": 1,
                        "storageQuotaBytes": 1048576,
                        "storageUsedBytes": 4096,
                        "subsQuota": 50,
                        "subsUsed": 3,
                        "creationId": "c1",
                    },
                )
            }
        )
    )
    from par_rt_db.http_client import DbStats

    stats = client.db_stats("kanban")
    assert isinstance(stats, DbStats)
    assert stats.total_size_bytes == 4096
    assert stats.tables[0].row_count == 5
    assert stats.tables[0].size_bytes == 4096


def test_admin_metrics_returns_snapshot_with_subs_counters() -> None:
    client = _admin_client(
        _handler_map(
            {
                ("GET", "/admin/metrics", ""): httpx.Response(
                    200,
                    json={
                        "queriesTotal": 10,
                        "mutationsTotal": 3,
                        "uploadsTotal": 1,
                        "wsConnections": 2,
                        "activeSubscriptions": 5,
                        "poolSize": 10,
                        "poolIdle": 8,
                        "uptimeSeconds": 99,
                        "queryLatency": {"p50": 100, "p95": 200, "p99": 300},
                        "mutateLatency": {"p50": 110, "p95": 210, "p99": 310},
                        "subscribeLatency": {"p50": 120, "p95": 220, "p99": 320},
                        "subsRerunsTotal": 7,
                        "subsSkipsPointTotal": 1,
                        "subsSkipsIndexedTotal": 2,
                        "subsSkipsOrderedTotal": 3,
                        "subsSkipVerificationsTotal": 4,
                        "subsMissedPushesTotal": 0,
                    },
                )
            }
        )
    )
    from par_rt_db.http_client import MetricsSnapshot

    snap = client.metrics()
    assert isinstance(snap, MetricsSnapshot)
    assert snap.queries_total == 10
    assert snap.query_latency.p99 == 300
    assert snap.subs_skips_ordered_total == 3
    assert snap.subs_missed_pushes_total == 0


def test_admin_metrics_defaults_subs_counters_when_omitted() -> None:
    # An older server (pre-2026-07-29) omits the subs_* counters; they default to 0
    # so a newer client still deserializes the response (mirrors rust-client serde(default)).
    client = _admin_client(
        _handler_map(
            {
                ("GET", "/admin/metrics", ""): httpx.Response(
                    200,
                    json={
                        "queriesTotal": 1,
                        "mutationsTotal": 0,
                        "uploadsTotal": 0,
                        "wsConnections": 0,
                        "activeSubscriptions": 0,
                        "poolSize": 1,
                        "poolIdle": 1,
                        "uptimeSeconds": 1,
                        "queryLatency": {"p50": 0, "p95": 0, "p99": 0},
                        "mutateLatency": {"p50": 0, "p95": 0, "p99": 0},
                        "subscribeLatency": {"p50": 0, "p95": 0, "p99": 0},
                    },
                )
            }
        )
    )
    snap = client.metrics()
    assert snap.subs_reruns_total == 0
    assert snap.subs_missed_pushes_total == 0


_CONFIG_RESPONSE_BODY: dict[str, Any] = {
    "port": 8080,
    "publicUrl": "https://rtdb.example",
    "githubBaseUrl": "https://github.com",
    "githubApiUrl": "https://api.github.com",
    "databaseUrlConfigured": True,
    "adminKeyConfigured": True,
    "githubConfigured": False,
    "googleConfigured": False,
    "gitlabConfigured": False,
    "oidcConfigured": False,
    "hot": {
        "allowedOrigins": ["https://app.example"],
        "sessionTtlDays": 30,
        "maxFileSize": 52428800,
        "idempotencyTtlMs": 300000,
    },
    "storageSignedUrls": {"mode": "off", "databases": []},
    "version": "0.1.0",
    "gitCommit": "abc1234",
    "admins": [{"email": "admin@example.com"}],
}


def test_admin_get_config_returns_config_response() -> None:
    client = _admin_client(
        _handler_map(
            {("GET", "/admin/config", ""): httpx.Response(200, json=_CONFIG_RESPONSE_BODY)}
        )
    )
    from par_rt_db.http_client import ConfigResponse

    cfg = client.get_config()
    assert isinstance(cfg, ConfigResponse)
    assert cfg.admin_key_configured is True
    assert cfg.github_configured is False
    assert cfg.hot.session_ttl_days == 30
    assert cfg.hot.allowed_origins == ["https://app.example"]
    assert cfg.admins[0].email == "admin@example.com"


def test_admin_patch_config_posts_camelcase_body_and_returns_config() -> None:
    captured: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append({"method": request.method, "body": json.loads(request.content)})
        # Echo back a config where sessionTtlDays reflects the patch.
        body = dict(_CONFIG_RESPONSE_BODY)
        ttl = json.loads(request.content).get("sessionTtlDays")
        if ttl is not None:
            body = {**body, "hot": {**body["hot"], "sessionTtlDays": ttl}}
        return httpx.Response(200, json=body)

    client = _admin_client(handler)
    from par_rt_db.http_client import HotConfigPatch

    # Model input: snake_case field → camelCase wire key, None fields omitted.
    cfg = client.patch_config(HotConfigPatch(session_ttl_days=60))
    assert cfg.hot.session_ttl_days == 60
    assert captured[0]["method"] == "PATCH"
    assert captured[0]["body"] == {"sessionTtlDays": 60}
    # Dict input: passed through as-is (caller provides wire camelCase keys).
    client.patch_config({"maxFileSize": 104857600})
    assert captured[1]["body"] == {"maxFileSize": 104857600}


def test_admin_ops_recent_returns_events_and_sends_filters() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["query"] = dict(request.url.params)
        return httpx.Response(
            200,
            json={
                "ops": [
                    {
                        "db": "kanban",
                        "table": "items",
                        "docId": "i1",
                        "kind": "insert",
                        "ts": 1000,
                        "owner": "user@example.com",
                        "seq": 1,
                        "feedEpoch": "epoch-1",
                    },
                    {
                        "db": "kanban",
                        "table": "items",
                        "docId": "i2",
                        "kind": "delete",
                        "ts": 2000,
                        "owner": None,
                        "seq": 2,
                        "feedEpoch": "epoch-1",
                    },
                ]
            },
        )

    client = _admin_client(handler)
    from par_rt_db.http_client import OpEvent

    ops = client.ops_recent(db="kanban", table="items", n=50)
    assert captured["query"] == {"db": "kanban", "table": "items", "n": "50"}
    assert len(ops) == 2
    assert isinstance(ops[0], OpEvent)
    assert ops[0].doc_id == "i1"
    assert ops[0].kind == "insert"
    assert ops[0].owner == "user@example.com"
    assert ops[1].owner is None


# --- admin data access (owner bypass) ---------------------------------------


def test_admin_query_posts_to_singular_db_path_and_parses_result() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"result": [{"_id": "a"}, {"_id": "b"}]})

    client = _admin_client(handler)
    got: list[dict[str, Any]] = client.admin_query("kanban", TableQuery("items").take(2))
    assert len(got) == 2
    # db rides in the path (singular ``db``), NOT in the body
    assert captured["path"] == "/admin/db/kanban/query"
    assert "db" not in captured["body"]
    assert "query" in captured["body"]


def test_admin_mutate_posts_to_singular_db_path_and_returns_step_results() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"results": [{"id": "new1"}, None]})

    client = _admin_client(handler)
    txn = Mutation.builder().insert("items", {"name": "x"}).patch("items", "i1", {"y": 1}).build()
    res = client.admin_mutate("kanban", txn)
    assert len(res) == 2
    assert captured["path"] == "/admin/db/kanban/mutate"
    # db rides in the path; idempotencyKey omitted when None
    assert "db" not in captured["body"]
    assert "idempotencyKey" not in captured["body"]
    assert "txn" in captured["body"]


def test_admin_mutate_includes_idempotency_key_when_some() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"results": []})

    client = _admin_client(handler)
    txn = Mutation.builder().delete("items", "i1").build()
    client.admin_mutate("kanban", txn, idempotency_key="k1")
    assert captured["body"]["idempotencyKey"] == "k1"


def test_admin_migrate_schema_posts_directives_and_dry_run() -> None:
    """``POST /admin/db/{db}/migrate`` sends ``{directives, dryRun}`` and parses
    the ``MigrateResult`` response (``applied``, derived ``schema``, per-directive
    ``reports``). Mirrors ``rust-client``'s ``migrate_schema_posts_directives_and_dry_run``.
    """
    from par_rt_db import Migration
    from par_rt_db.http_client import MigrateResult

    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        captured["path"] = request.url.path
        return httpx.Response(
            200,
            json={
                "applied": True,
                "schema": {
                    "tables": {
                        "users": {
                            "fields": {"fullName": {"type": "string"}},
                            "indexes": [],
                        }
                    }
                },
                "directives": [{"op": "renameField", "affectedRows": 3}],
            },
        )

    client = _admin_client(handler)
    directives = (
        Migration.builder().rename_field("users", "name", "fullName").dry_run().build().directives
    )
    result = client.migrate_schema("kanban", directives, dry_run=True)

    assert captured["path"] == "/admin/db/kanban/migrate"
    assert captured["body"]["dryRun"] is True
    assert captured["body"]["directives"][0] == {
        "op": "renameField",
        "table": "users",
        "from": "name",
        "to": "fullName",
    }
    # MigrateResult parsed correctly.
    assert isinstance(result, MigrateResult)
    assert result.applied is True
    assert "fullName" in result.schema_.tables["users"].fields
    assert len(result.directives) == 1
    assert result.directives[0].op == "renameField"
    assert result.directives[0].affected_rows == 3


def test_admin_migrate_schema_accepts_migrate_request() -> None:
    """``migrate_schema`` also accepts a full ``MigrateRequest``."""
    from par_rt_db import Migration

    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "applied": False,
                "schema": {"tables": {}},
                "directives": [],
            },
        )

    client = _admin_client(handler)
    req = Migration.builder().drop_table("gone").build()
    result = client.migrate_schema("kanban", req)
    assert captured["body"]["directives"][0]["op"] == "dropTable"
    assert result.applied is False


# --- admin control plane: backups ------------------------------------------


def test_admin_backup_now_posts_to_admin_backup() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        captured["auth"] = request.headers["authorization"]
        return httpx.Response(202, json={"ok": True})

    client = _admin_client(handler)
    client.backup_now()
    assert captured["method"] == "POST"
    assert captured["path"] == "/admin/backup"
    assert captured["auth"] == ADMIN_BEARER


def test_admin_list_backups_returns_running_flag_and_entries() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        return httpx.Response(
            200,
            json={
                "running": False,
                "backups": [
                    {
                        "name": "rtdb-20260728T143045Z.dump",
                        "sizeBytes": 4096,
                        "createdMs": 1753713045000,
                    }
                ],
            },
        )

    client = _admin_client(handler)
    res = client.list_backups()
    assert captured["method"] == "GET"
    assert captured["path"] == "/admin/backups"
    assert res["running"] is False
    assert len(res["backups"]) == 1
    entry = res["backups"][0]
    assert entry["name"] == "rtdb-20260728T143045Z.dump"
    assert entry["sizeBytes"] == 4096
    assert entry["createdMs"] == 1753713045000


def test_admin_download_backup_returns_raw_bytes() -> None:
    captured: dict[str, Any] = {}
    payload = b"\x1f\x8b\x08\x00binary-dump-bytes"

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        return httpx.Response(
            200,
            content=payload,
            headers={"Content-Type": "application/octet-stream"},
        )

    client = _admin_client(handler)
    data = client.download_backup("rtdb-20260728T143045Z.dump")
    assert captured["method"] == "GET"
    assert captured["path"] == "/admin/backups/rtdb-20260728T143045Z.dump"
    assert isinstance(data, bytes)
    assert data == payload


def test_admin_delete_backup_uses_delete_with_name_in_path() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        return httpx.Response(204)

    client = _admin_client(handler)
    client.delete_backup("rtdb-20260728T143045Z.dump")
    assert captured["method"] == "DELETE"
    assert captured["path"] == "/admin/backups/rtdb-20260728T143045Z.dump"


def test_admin_restore_backup_posts_name_and_confirm() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "target": "rtdb_restored_20260728T143045Z",
                "instructions": (
                    "Restore complete into database "
                    "'rtdb_restored_20260728T143045Z'. To cut over: set "
                    "RTDB_DATABASE_URL to connect to "
                    "'rtdb_restored_20260728T143045Z', then restart the server."
                ),
            },
        )

    client = _admin_client(handler)
    res = client.restore_backup("rtdb-20260728T143045Z.dump")
    assert captured["method"] == "POST"
    assert captured["path"] == "/admin/restore"
    assert captured["body"] == {
        "name": "rtdb-20260728T143045Z.dump",
        "confirm": "rtdb-20260728T143045Z.dump",
    }
    assert res["target"] == "rtdb_restored_20260728T143045Z"
    assert "rtdb_restored_20260728T143045Z" in res["instructions"]


# --- lifecycle --------------------------------------------------------------


def test_context_manager_closes_client() -> None:
    client = _client(lambda r: httpx.Response(200, json={"databases": []}))
    with client as c:
        assert c is client
        assert c.list_dbs() == []
    # After exit the underlying httpx.Client is closed; further requests raise.
    with pytest.raises(RuntimeError):
        client.list_dbs()


# --- storage: signed url ----------------------------------------------------


def test_get_signed_url_omits_ttl_by_default():
    seen: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.startswith("/api/storage/") and path.endswith("/signed-url"):
            seen["query"] = str(request.url.params)
            return httpx.Response(
                200,
                json={"url": "http://x/storage/f1?exp=9&sig=ab", "expiresAt": 9},
            )
        return httpx.Response(404)

    c = _client(handler)
    r = c.get_signed_url("f1")
    from par_rt_db.http_client import SignedUrl

    assert isinstance(r, SignedUrl)
    assert r.url == "http://x/storage/f1?exp=9&sig=ab"
    assert r.expires_at == 9
    assert seen["query"] == ""  # no ttlSeconds param


def test_get_signed_url_passes_ttl_seconds():
    seen: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["ttl"] = request.url.params.get("ttlSeconds")
        return httpx.Response(200, json={"url": "u", "expiresAt": 9})

    c = _client(handler)
    c.get_signed_url("f1", ttl_seconds=120)
    assert seen["ttl"] == "120"


# --- data plane: change feed (F7) -------------------------------------------

_CHANGE_FEED_PAGE: dict[str, Any] = {
    "ops": [
        {
            "seq": 41,
            "table": "items",
            "docId": "d41",
            "kind": "patch",
            "doc": {"title": "rewritten"},
            "ts": 1758300000000,
        },
        {"seq": 42, "table": "items", "docId": "d42", "kind": "delete", "doc": None, "ts": 1},
    ],
    "nextSeq": 57,
    "head": 57,
    "logId": "0a1b2c3d4e5f6071",
}


def test_changes_gets_page_with_since_only_by_default() -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["params"] = dict(request.url.params)
        seen["auth"] = request.headers.get("authorization")
        return httpx.Response(200, json=_CHANGE_FEED_PAGE)

    from par_rt_db.wire import ChangeFeedResponse

    page = _client(handler).changes()
    assert seen["params"] == {}
    _client(handler).changes(0)
    assert seen["method"] == "GET"
    assert seen["path"] == f"/api/db/{DB}/changes"
    assert seen["params"] == {"since": "0"}  # table/limit omitted when None
    assert seen["auth"] == "Bearer machine-token"
    assert isinstance(page, ChangeFeedResponse)
    assert page.next_seq == 57
    assert page.head == 57
    assert page.log_id == "0a1b2c3d4e5f6071"
    assert [op.seq for op in page.ops] == [41, 42]
    assert page.ops[0].doc_id == "d41"
    assert page.ops[0].kind == "patch"
    assert page.ops[1].kind == "delete"
    assert page.ops[1].doc is None


def test_changes_passes_since_table_limit_params() -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["params"] = dict(request.url.params)
        return httpx.Response(200, json={"ops": [], "nextSeq": 9, "head": 9, "logId": "l"})

    page = _client(handler).changes(40, table="items", limit=100)
    assert seen["params"] == {"since": "40", "table": "items", "limit": "100"}
    assert page.ops == []


def test_changes_cursor_expired_surfaces_as_rtdb_error_410() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            410, json={"code": "CURSOR_EXPIRED", "message": "cursor predates retention"}
        )

    with pytest.raises(RtDbError) as exc:
        _client(handler).changes(1)
    assert exc.value.code is ErrorCode.CURSOR_EXPIRED
    assert exc.value.status_code == 410


# --- auth token validation (GET /auth/me, GET /auth/validate) ----------------


def test_auth_me_gets_the_principal_with_the_clients_own_bearer() -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["auth"] = request.headers.get("authorization")
        return httpx.Response(
            200,
            json={"user": {"kind": "user", "email": "a@b.com", "name": "A"}},
        )

    user = _client(handler).auth_me()
    assert seen["method"] == "GET"
    assert seen["path"] == "/auth/me"
    assert seen["auth"] == "Bearer machine-token"
    assert user.kind == "user"
    assert user.email == "a@b.com"


def test_auth_validate_bears_the_token_being_validated() -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        seen["auth"] = request.headers.get("authorization")
        return httpx.Response(200, json={"user": {"kind": "machine", "email": None, "name": None}})

    user = _client(handler).auth_validate("players-token")
    assert seen["path"] == "/auth/validate"
    # The bearer is the token BEING validated, not the client's own.
    assert seen["auth"] == "Bearer players-token"
    assert user.kind == "machine"


def test_auth_validate_invalid_token_surfaces_the_envelope() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"code": "UNAUTHORIZED", "message": "expired"})

    with pytest.raises(RtDbError) as exc:
        _client(handler).auth_validate("stale")
    assert exc.value.code is ErrorCode.UNAUTHORIZED


# --- auth: enrollment (POST /auth/enroll) -----------------------------------


def test_enroll_posts_only_the_grant_and_parses_response() -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "tokenId": "tid",
                "token": "minted-secret",
                "db": "app",
                "capability": {"type": "parMeshV1", "host": "macdaddy"},
            },
        )

    result = _client(handler).enroll("one-time-secret")
    assert isinstance(result, EnrollResult)
    assert seen["method"] == "POST"
    assert seen["path"] == "/auth/enroll"
    # The strict server DTO accepts ONLY the grant — no db/host override.
    assert seen["body"] == {"grant": "one-time-secret"}
    assert result.token_id == "tid"
    assert result.token == "minted-secret"
    assert result.db == "app"
    assert result.capability == HostCapability(type="parMeshV1", host="macdaddy")


# --- data plane: workflows (FM-29) ------------------------------------------


def test_start_workflow_posts_spec_returns_id() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"id": "wf-1"})

    from par_rt_db.wire import WorkflowSpec, WorkflowStepSpec

    client = _client(handler)
    txn = Mutation.builder().insert("items", {"name": "x"}).build()
    spec = WorkflowSpec(
        name="drip", steps=[WorkflowStepSpec(txn=txn.model_dump(by_alias=True), sleep_before_ms=60)]
    )
    wid = client.start_workflow(spec)
    assert wid == "wf-1"
    assert captured["path"] == "/api/workflows"
    assert captured["body"]["db"] == DB
    assert captured["body"]["spec"]["name"] == "drip"
    assert captured["body"]["spec"]["steps"][0]["sleepBeforeMs"] == 60


def test_list_workflows_posts_status_filter() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "workflows": [
                    {
                        "id": "wf-1",
                        "name": "drip",
                        "status": "running",
                        "currentStep": 1,
                        "stepCount": 2,
                        "attempts": 0,
                        "sleepUntil": 9000,
                        "createdAt": 100,
                        "updatedAt": 150,
                    }
                ]
            },
        )

    client = _client(handler)
    wfs = client.list_workflows(status="running")
    assert captured["path"] == "/api/workflows/list"
    assert captured["body"] == {"db": DB, "status": "running"}
    assert [w.id for w in wfs] == ["wf-1"]
    assert wfs[0].current_step == 1 and wfs[0].sleep_until == 9000
    # No filter -> body carries only db.
    client.list_workflows()
    assert captured["body"] == {"db": DB}


def test_cancel_workflow_posts_db_returns_bool() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"cancelled": True})

    client = _client(handler)
    assert client.cancel_workflow("wf-1") is True
    assert captured["path"] == "/api/workflows/wf-1/cancel"
    assert captured["body"] == {"db": DB}


def test_signal_workflow_posts_name_and_payload_returns_bool() -> None:
    captured: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append({"path": request.url.path, "body": json.loads(request.content)})
        return httpx.Response(200, json={"delivered": True})

    client = _client(handler)
    assert client.signal_workflow("wf-1", "approve", {"ok": True}) is True
    assert client.signal_workflow("wf-1", "approve") is True
    assert [c["path"] for c in captured] == [
        "/api/workflows/wf-1/signal",
        "/api/workflows/wf-1/signal",
    ]
    # payload rides the body verbatim and is omitted when not supplied.
    assert captured[0]["body"] == {"db": DB, "name": "approve", "payload": {"ok": True}}
    assert captured[1]["body"] == {"db": DB, "name": "approve"}


def test_admin_export_import_stream_facade_round_trips() -> None:
    chunks = [b'{"kind":"schema","schema":{"tables":{}}}\n', b'{"kind":"doc"}\n']
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            seen["body"] = request.content
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(200, content=iter(chunks))

    client = _admin_client(handler)
    with client.export_db_stream("kanban") as it:
        data = b"".join(it)
    client.import_db_stream("kanban2", iter([data]))
    assert seen["body"] == b"".join(chunks)


def test_admin_token_owner_is_forwarded() -> None:
    bodies: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        if request.method == "PATCH":
            row = {"id": "t", "name": "n", "createdAt": 1, "revoked": False, "owner": None}
            return httpx.Response(200, json=row)
        return httpx.Response(200, json={"tokenId": "t", "token": "s"})

    c = _admin_client(handler)
    c.mint_token("kanban", "scoped", owner="alice")
    c.update_token("t", [], owner=None)
    c.update_token("t", [])
    assert bodies[0]["owner"] == "alice"
    assert bodies[1] == {"tables": [], "owner": None}
    assert bodies[2] == {"tables": []}
