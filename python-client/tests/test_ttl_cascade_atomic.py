"""A TTL expiry is one transaction per expired row, as on the server."""

from typing import Any

import pytest

from par_rt_db import Mutation
from par_rt_db.in_memory import InMemoryRtDbClient, InMemoryRtDbClientOptions
from par_rt_db.schema import Schema


def _child(action: str) -> dict[str, Any]:
    ref = {"type": "id", "table": "parent", "onDelete": action}
    return {
        "fields": {"parent": {"type": "optional", "inner": ref}},
        "indexes": [{"name": "by_parent", "fields": ["parent"]}],
    }


SCHEMA = {
    "tables": {
        "parent": {
            "fields": {"at": {"type": "number"}},
            "indexes": [{"name": "by_at", "fields": ["at"]}],
            "ttl": {"field": "at"},
        },
        "aItems": _child("cascade"),
        "bNotes": _child("setNull"),
        "zLocks": _child("restrict"),
    }
}


def _client() -> InMemoryRtDbClient:
    c = InMemoryRtDbClient(InMemoryRtDbClientOptions(now=lambda: 1_000, random=lambda: 0.5))
    c.push_schema(Schema.model_validate(SCHEMA))
    return c


def _insert(c: InMemoryRtDbClient, table: str, doc: dict[str, Any]) -> str:
    [res] = c.mutate(Mutation.builder().insert(table, doc).build())
    assert res is not None
    return str(res.model_dump()["id"])


def _get(c: InMemoryRtDbClient, table: str, key: str) -> Any:
    return c.get(table, key)


def test_blocked_expiry_deletes_and_changes_nothing() -> None:
    c = _client()
    held = _insert(c, "parent", {"at": 2_000})
    item = _insert(c, "aItems", {"parent": held})
    note = _insert(c, "bNotes", {"parent": held})
    _insert(c, "zLocks", {"parent": held})
    control = _insert(c, "parent", {"at": 2_000})
    before = _get(c, "bNotes", note)

    c.tick(now_ms=3_000)

    assert _get(c, "parent", held) is not None
    assert _get(c, "aItems", item) is not None
    assert _get(c, "bNotes", note) == before
    assert _get(c, "parent", control) is None


def test_a_cascade_over_the_budget_keeps_its_progress(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("par_rt_db.in_memory.store.MAX_CASCADE_ROWS", 3)
    c = _client()
    big = _insert(c, "parent", {"at": 2_000})
    items = [_insert(c, "aItems", {"parent": big}) for _ in range(3)]
    other = _insert(c, "parent", {"at": 2_500})

    c.tick(now_ms=3_000)

    assert _get(c, "parent", big) is not None
    assert _get(c, "parent", other) is None  # the budget is per expired row
    assert [_get(c, "aItems", i) is None for i in items] == [True, True, False]
    c.tick(now_ms=3_000)
    assert _get(c, "parent", big) is None
