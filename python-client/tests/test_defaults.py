"""Tests for field-level default values (FM-32) in the schema DSL and the
in-memory harness.

Mirrors the server's semantics (``schema.rs::TableDef.defaults`` +
``txn.rs::apply_defaults``): defaults stamp a NEW document that omits the key —
insert, replace, and upsert-insert only; patch (and upsert-update /
patchByQuery) never re-apply, so clearing an optional field stays cleared. A
ttl ``defaultDurationMs`` on the same field wins over a defaults entry (the ttl
stamp runs first). Also covers the wire contract: the ``defaults`` key is
present when non-empty and omitted entirely when empty/absent.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from par_rt_db import Mutation, RtDbError
from par_rt_db.in_memory import InMemoryRtDbClient, InMemoryRtDbClientOptions
from par_rt_db.migration import MigrateRequest
from par_rt_db.query import Query
from par_rt_db.schema import Schema, TableDef, t

_TABLE = "tasks"


def _defaults_schema() -> Any:
    """``tasks`` table: required ``title``, optional ``status``/``priority``/
    ``owner`` (indexed for the upsert test), with defaults on the first two."""
    return Schema.model_validate(
        {
            "tables": {
                _TABLE: {
                    "fields": {
                        "title": {"type": "string"},
                        "status": {"type": "optional", "inner": {"type": "string"}},
                        "priority": {"type": "optional", "inner": {"type": "number"}},
                        "owner": {"type": "optional", "inner": {"type": "string"}},
                    },
                    "indexes": [{"name": "by_owner", "fields": ["owner"]}],
                    "defaults": {"status": "backlog", "priority": 0},
                }
            }
        }
    )


def _new_client(schema: Any) -> InMemoryRtDbClient:
    # Frozen clock at 10_000ms so a ttl-default stamp is exactly now + duration.
    c = InMemoryRtDbClient(InMemoryRtDbClientOptions(now=lambda: 10_000, random=lambda: 0.5))
    c.push_schema(schema)
    return c


def _insert(c: InMemoryRtDbClient, doc: dict[str, Any]) -> str:
    """Insert ``doc`` into the tasks table and return its id (narrowing the
    ``StepResult | None`` union via ``model_dump``)."""
    [res] = c.mutate(Mutation.builder().insert(_TABLE, doc).build())
    assert res is not None
    return str(res.model_dump()["id"])


def _get(c: InMemoryRtDbClient, doc_id: str) -> dict[str, Any]:
    doc = c.get(_TABLE, doc_id)
    assert doc is not None
    return doc


def test_defaults_builder_round_trips_and_empty_omits_key() -> None:
    """Wire contract: a non-empty ``defaults`` map round-trips as the wire key
    ``defaults``; a table without one (or with an empty map) omits the key
    entirely (server ``BTreeMap::is_empty`` skip rule)."""
    schema = (
        Schema.builder()
        .table(
            "tasks",
            lambda tb: (
                tb.field("title", t.string())
                .field("status", t.optional(t.string()))
                .field("priority", t.optional(t.number()))
                .defaults({"status": "backlog", "priority": 0})
            ),
        )
        .build()
    )
    wire = json.loads(schema.model_dump_json(by_alias=True))
    assert wire["tables"]["tasks"]["defaults"] == {"status": "backlog", "priority": 0}

    # A TableDef parsed from the wire shape dumps identically.
    parsed = TableDef.model_validate(
        {
            "fields": {"status": {"type": "optional", "inner": {"type": "string"}}},
            "defaults": {"status": "backlog"},
        }
    )
    assert parsed.model_dump(by_alias=True)["defaults"] == {"status": "backlog"}

    # Absent defaults: the key never appears on the wire.
    bare = Schema.builder().table("t", lambda tb: tb.field("name", t.string())).build()
    assert "defaults" not in json.loads(bare.model_dump_json(by_alias=True))["tables"]["t"]

    # An explicitly empty map is omitted too.
    empty = (
        Schema.builder().table("t", lambda tb: tb.field("name", t.string()).defaults({})).build()
    )
    assert "defaults" not in json.loads(empty.model_dump_json(by_alias=True))["tables"]["t"]


def test_insert_applies_defaults_for_omitted_keys() -> None:
    c = _new_client(_defaults_schema())
    doc = _get(c, _insert(c, {"title": "write tests"}))
    assert doc["status"] == "backlog"
    assert doc["priority"] == 0


def test_client_value_wins_over_default() -> None:
    c = _new_client(_defaults_schema())
    doc = _get(c, _insert(c, {"title": "ship", "status": "done", "priority": 5}))
    assert doc["status"] == "done"
    assert doc["priority"] == 5


def test_patch_does_not_reapply_after_clearing_optional() -> None:
    """Patching an optional field to null clears it, and a later patch must NOT
    re-stamp the default — patch never applies defaults."""
    c = _new_client(_defaults_schema())
    doc_id = _insert(c, {"title": "a"})

    c.mutate(Mutation.builder().patch(_TABLE, doc_id, {"status": None}).build())
    doc = _get(c, doc_id)
    assert "status" not in doc

    # A second, unrelated patch still leaves the cleared field absent.
    c.mutate(Mutation.builder().patch(_TABLE, doc_id, {"priority": 2}).build())
    doc = _get(c, doc_id)
    assert "status" not in doc
    assert doc["priority"] == 2


def test_replace_reapplies_defaults() -> None:
    """Replace writes a whole NEW document: an omitted key gets its default
    again (unlike patch)."""
    c = _new_client(_defaults_schema())
    doc_id = _insert(c, {"title": "a", "status": "done"})
    c.mutate(Mutation.builder().replace(_TABLE, doc_id, {"title": "b"}).build())
    doc = _get(c, doc_id)
    assert doc["title"] == "b"
    assert doc["status"] == "backlog"
    assert doc["priority"] == 0


def test_upsert_insert_applies_and_update_does_not() -> None:
    c = _new_client(_defaults_schema())

    # No match: the insert branch stamps defaults onto the inserted doc.
    [res] = c.mutate(
        Mutation.builder()
        .upsert(_TABLE, "by_owner", ["u1"], {"title": "first", "owner": "u1"}, {"priority": 9})
        .build()
    )
    assert res is not None
    first = res.model_dump()
    assert first["inserted"] is True
    doc = _get(c, str(first["id"]))
    assert doc["status"] == "backlog"
    assert doc["priority"] == 0

    # Match: the patch branch applies the patch only — no defaults re-stamp,
    # so clearing the defaulted field stays cleared.
    [res] = c.mutate(
        Mutation.builder()
        .upsert(_TABLE, "by_owner", ["u1"], {"title": "never"}, {"status": None})
        .build()
    )
    assert res is not None
    again = res.model_dump()
    assert again["inserted"] is False
    assert again["id"] == first["id"]
    doc = _get(c, str(first["id"]))
    assert doc["title"] == "first"
    assert "status" not in doc


def test_ttl_default_wins_over_defaults_entry_on_same_field() -> None:
    """The ttl stamp runs before apply_defaults, so a ttl defaultDurationMs on
    the same field wins: the key is present when defaults run and is skipped."""
    schema = Schema.model_validate(
        {
            "tables": {
                "sessions": {
                    "fields": {"expiresAt": {"type": "number"}},
                    "indexes": [{"name": "by_expiresAt", "fields": ["expiresAt"]}],
                    "ttl": {"field": "expiresAt", "defaultDurationMs": 1000},
                    "defaults": {"expiresAt": 999_999},
                }
            }
        }
    )
    c = _new_client(schema)  # clock frozen at 10_000
    [res] = c.mutate(Mutation.builder().insert("sessions", {}).build())
    assert res is not None
    doc = c.get("sessions", str(res.model_dump()["id"]))
    assert doc is not None
    assert doc["expiresAt"] == 11_000


def test_set_default_on_the_auto_increment_field_advances_the_counter() -> None:
    before = {"tables": {"docs": {"fields": {"name": {"type": "string"}}, "indexes": []}}}
    after = {
        "tables": {
            "docs": {
                "fields": {"name": {"type": "string"}, "no": {"type": "int64"}},
                "indexes": [],
                "autoIncrementField": "no",
            }
        }
    }

    def next_number(dry_run: bool, rename: bool = False) -> Any:
        c = _new_client(Schema.model_validate(before))
        c.mutate(Mutation.builder().insert("docs", {"name": "a"}).build())
        c.push_schema(Schema.model_validate(after))
        c.mutate(Mutation.builder().insert("docs", {"name": "seed"}).build())
        request = MigrateRequest.model_validate(
            {
                "directives": [
                    {"op": "setDefault", "table": "docs", "field": "no", "value": "40"},
                    *([{"op": "renameField", "table": "docs", "from": "no", "to": "num"}] * rename),
                ],
                "dryRun": dry_run,
            }
        )
        c.migrate_schema(list(request.directives), dry_run=dry_run)
        [res] = c.mutate(Mutation.builder().insert("docs", {"name": "b"}).build())
        assert res is not None
        doc = c.get("docs", str(res.model_dump()["id"]))
        assert doc is not None
        return doc["num" if rename else "no"]

    assert next_number(False) == "41"
    assert next_number(True) == "2"
    assert next_number(False, rename=True) == "41"


@pytest.mark.parametrize("dry_run", [True, False])
def test_set_default_refuses_a_counter_value_with_no_successor(dry_run: bool) -> None:
    before = {"tables": {"docs": {"fields": {"name": {"type": "string"}}, "indexes": []}}}
    after = {
        "tables": {
            "docs": {
                "fields": {"name": {"type": "string"}, "no": {"type": "int64"}},
                "indexes": [],
                "autoIncrementField": "no",
            }
        }
    }
    c = _new_client(Schema.model_validate(before))
    [res] = c.mutate(Mutation.builder().insert("docs", {"name": "a"}).build())
    assert res is not None
    c.push_schema(Schema.model_validate(after))
    request = MigrateRequest.model_validate(
        {
            "directives": [
                {
                    "op": "setDefault",
                    "table": "docs",
                    "field": "no",
                    "value": "9223372036854775807",
                }
            ],
            "dryRun": dry_run,
        }
    )
    with pytest.raises(RtDbError, match="setDefault on 'docs.no' leaves a value"):
        c.migrate_schema(list(request.directives), dry_run=dry_run)
    doc = c.get("docs", str(res.model_dump()["id"]))
    assert doc is not None
    assert "no" not in doc


def test_repush_leaves_trgm_off_on_a_search_index_over_32_fields() -> None:
    names = [f"f{i}" for i in range(33)]
    schema = Schema.model_validate(
        {
            "tables": {
                "docs": {
                    "fields": {n: {"type": "string"} for n in names},
                    "indexes": [{"name": "s", "fields": names, "search": True}],
                }
            }
        }
    )
    c = _new_client(schema)
    c.push_schema(schema)
    stored = c.migrate_schema([], dry_run=True).model_dump(by_alias=True)["schema"]
    assert not stored["tables"]["docs"]["indexes"][0].get("trgm")


def test_change_type_to_string_writes_a_small_fraction_as_the_server_does() -> None:
    schema = {"tables": {"docs": {"fields": {"n": {"type": "number"}}, "indexes": []}}}
    c = _new_client(Schema.model_validate(schema))
    c.mutate(Mutation.builder().insert("docs", {"n": 0.00001}).build())
    request = MigrateRequest.model_validate(
        {
            "directives": [
                {
                    "op": "changeType",
                    "table": "docs",
                    "field": "n",
                    "to": {"type": "string"},
                    "cast": "toString",
                }
            ],
            "dryRun": False,
        }
    )
    c.migrate_schema(list(request.directives))
    assert [doc["n"] for doc in c.run_query(Query.model_validate({"table": "docs"}))] == ["0.00001"]


_PLAIN_RULE: dict[str, Any] = {
    "tables": {
        "items": {
            "fields": {
                "k": {
                    "type": "union",
                    "variants": [
                        {"type": "literal", "value": "a"},
                        {"type": "literal", "value": "b"},
                    ],
                }
            },
            "indexes": [],
            "authorize": {"op": "eq", "field": "k", "value": 5},
        }
    }
}
_INDEXED_RULE: dict[str, Any] = {
    "tables": {
        "items": {
            "fields": {
                "k": {
                    "type": "union",
                    "variants": [
                        {"type": "literal", "value": "a"},
                        {"type": "literal", "value": "b"},
                    ],
                }
            },
            "indexes": [{"name": "by_k", "fields": ["k"]}],
            "authorize": {"op": "eq", "field": "k", "value": 5},
        }
    }
}


def test_push_rechecks_authorize_when_indexes_change() -> None:
    """r3-sql-schema-04: an index changes how the rule's value is typed."""
    client = _new_client(Schema.model_validate(_PLAIN_RULE))
    with pytest.raises(RtDbError, match="does not fit its fields"):
        client.push_schema(Schema.model_validate(_INDEXED_RULE))


def test_push_keeps_accepting_an_already_broken_rule() -> None:
    client = InMemoryRtDbClient()
    client._schema = Schema.model_validate(_INDEXED_RULE)
    more = json.loads(json.dumps(_INDEXED_RULE))
    more["tables"]["items"]["indexes"].append({"name": "by_k2", "fields": ["k"]})
    client.push_schema(Schema.model_validate(_INDEXED_RULE))
    client.push_schema(Schema.model_validate(more))
