"""RT-052 canonical int64 spellings and RT-066 scalar-type unknown keys,
mirroring ``ts-client/tests/int64-canonical-and-scalar-keys.test.ts``."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from par_rt_db import Mutation, TableQuery
from par_rt_db.errors import ErrorCode, RtDbError
from par_rt_db.in_memory import InMemoryRtDbClient, InMemoryRtDbClientOptions, is_int64_string
from par_rt_db.migration import Cast, Migration
from par_rt_db.query import Query
from par_rt_db.schema import SchemaDef

GOOD = ["0", "5", "-5", "9223372036854775807", "-9223372036854775808"]
BAD = [
    "+5",
    "+0",
    "005",
    "00",
    "-0",
    "-00",
    "-05",
    " 5",
    "5 ",
    "",
    "-",
    "9223372036854775808",
    "-9223372036854775809",
    "1.0",
]
SCALARS = ["string", "number", "boolean", "null", "int64", "bytes", "any"]


def _client() -> InMemoryRtDbClient:
    return InMemoryRtDbClient(InMemoryRtDbClientOptions(now=lambda: 1_700_000_000_000))


def _schema_with(field: dict[str, Any]) -> SchemaDef:
    return SchemaDef.model_validate(
        {
            "tables": {
                "things": {
                    "fields": {"name": {"type": "string"}, "f": field},
                    "indexes": [{"name": "by_name", "fields": ["name"]}],
                }
            }
        }
    )


def _counters_client() -> InMemoryRtDbClient:
    c = _client()
    c.push_schema(
        SchemaDef.model_validate(
            {
                "tables": {
                    "counters": {
                        "fields": {"name": {"type": "string"}, "total": {"type": "int64"}},
                        "indexes": [{"name": "by_name", "fields": ["name"]}],
                    }
                }
            }
        )
    )
    return c


@pytest.mark.parametrize("value", GOOD)
def test_is_int64_string_accepts_canonical(value: str) -> None:
    assert is_int64_string(value) is True


@pytest.mark.parametrize("value", BAD)
def test_is_int64_string_rejects_non_canonical(value: str) -> None:
    assert is_int64_string(value) is False


def test_is_int64_string_rejects_non_strings() -> None:
    assert is_int64_string(5) is False
    assert is_int64_string(None) is False


@pytest.mark.parametrize("bad", ["+5", "005", "-0", " 5", "5 "])
def test_insert_non_canonical_int64_is_schema_violation(bad: str) -> None:
    c = _counters_client()
    with pytest.raises(RtDbError) as ei:
        c.mutate(Mutation.builder().insert("counters", {"name": "a", "total": bad}).build())
    assert ei.value.code == ErrorCode.SCHEMA_VIOLATION


@pytest.mark.parametrize("good", GOOD)
def test_insert_canonical_int64_succeeds_unchanged(good: str) -> None:
    c = _counters_client()
    c.mutate(Mutation.builder().insert("counters", {"name": "a", "total": good}).build())


def test_to_int64_cast_only_coerces_canonical_strings() -> None:
    from par_rt_db.in_memory.migrate import _coerce_value

    assert _coerce_value(Cast.TO_INT64, "5") == "5"
    assert _coerce_value(Cast.TO_INT64, "-9223372036854775808") == "-9223372036854775808"
    for bad in ("+5", "005", "-0", " 5", "9223372036854775808"):
        assert _coerce_value(Cast.TO_INT64, bad) is None
    assert _coerce_value(Cast.TO_INT64, 7) == "7"


def test_eq_bind_rejects_non_canonical_int64_string() -> None:
    c = _client()
    c.push_schema(
        SchemaDef.model_validate(
            {
                "tables": {
                    "counters": {
                        "fields": {"total": {"type": "int64"}},
                        "indexes": [{"name": "by_total", "fields": ["total"]}],
                    }
                }
            }
        )
    )
    c.mutate(Mutation.builder().insert("counters", {"total": "5"}).build())
    ok = c.run_query(TableQuery("counters").with_index("by_total").eq("5").build())
    assert len(ok) == 1
    with pytest.raises(RtDbError) as ei:
        c.run_query(TableQuery("counters").with_index("by_total").eq("+5").build())
    assert ei.value.code == ErrorCode.BAD_REQUEST


@pytest.mark.parametrize("tag", SCALARS)
def test_scalar_with_extra_key_is_rejected(tag: str) -> None:
    with pytest.raises(ValidationError, match="optional"):
        _schema_with({"type": tag, "optional": True})


@pytest.mark.parametrize("tag", SCALARS)
def test_nested_scalar_with_extra_key_is_rejected(tag: str) -> None:
    bad = {"type": tag, "bogus": 1}
    wrappers: list[dict[str, Any]] = [
        {"type": "optional", "inner": bad},
        {"type": "array", "element": bad},
        {"type": "record", "value": bad},
        {"type": "union", "variants": [bad]},
        {"type": "object", "fields": {"x": bad}},
    ]
    for wrapped in wrappers:
        with pytest.raises(ValidationError, match="bogus"):
            _schema_with(wrapped)


def test_bare_scalars_and_compound_shapes_still_push() -> None:
    _client().push_schema(
        _schema_with(
            {
                "type": "object",
                "fields": {
                    "a": {"type": "optional", "inner": {"type": "int64"}},
                    "b": {"type": "array", "element": {"type": "string"}},
                    "c": {"type": "record", "value": {"type": "any"}},
                    "d": {"type": "vector", "dimensions": 3},
                    "e": {"type": "id", "table": "things"},
                    "g": {"type": "literal", "value": "x"},
                },
            }
        )
    )
    for tag in SCALARS:
        _client().push_schema(_schema_with({"type": tag}))


def test_change_type_target_with_extra_key_is_rejected() -> None:
    with pytest.raises(ValidationError, match="optional"):
        Migration.builder().change_type(
            "things", "f", {"type": "int64", "optional": True}, Cast.TO_INT64
        )


@pytest.mark.parametrize("field", ["total", "plain"])
def test_int64_in_list_may_mix_strings_and_numbers(field: str) -> None:
    c = _client()
    c.push_schema(
        SchemaDef.model_validate(
            {
                "tables": {
                    "counters": {
                        "fields": {
                            "total": {"type": "int64"},
                            "plain": {"type": "optional", "inner": {"type": "int64"}},
                        },
                        "indexes": [{"name": "by_total", "fields": ["total"]}],
                    }
                }
            }
        )
    )
    for n in ("1", "0", "7"):
        c.mutate(Mutation.builder().insert("counters", {"total": n, "plain": n}).build())
    query = {"table": "counters", "filter": {"op": "in", "field": field, "values": ["1", 0]}}
    rows = c.run_query(Query.model_validate(query))
    assert sorted(row["total"] for row in rows) == ["0", "1"]
    query["filter"]["values"] = ["1", "x"]
    with pytest.raises(RtDbError) as ei:
        c.run_query(Query.model_validate(query))
    assert ei.value.code == ErrorCode.BAD_REQUEST


@pytest.mark.parametrize(
    ("stored", "value", "same"),
    [
        (9007199254740992, 9007199254740993, False),
        (9007199254740993, 9007199254740993, True),
        (9007199254740992.0, 9007199254740993, True),
        (1e17, 100000000000000000, True),
        (1e17, 100000000000000001, False),
        (5, 5.0, True),
    ],
)
@pytest.mark.parametrize(
    "ty", [{"type": "any"}, {"type": "union", "variants": [{"type": "number"}]}]
)
def test_untyped_numbers_compare_as_stored(
    ty: dict[str, Any], stored: float, value: float, same: bool
) -> None:
    c = _client()
    c.push_schema(_schema_with(ty))
    c.mutate(Mutation.builder().insert("things", {"name": "x", "f": stored}).build())
    for leaf, hit in (
        ({"op": "eq", "value": value}, same),
        ({"op": "neq", "value": value}, not same),
        ({"op": "in", "values": [value]}, same),
    ):
        query = {"table": "things", "filter": {"field": "f", **leaf}}
        assert len(c.run_query(Query.model_validate(query))) == int(hit), leaf
