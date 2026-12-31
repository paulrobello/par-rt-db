"""Filter validation and evaluation for the in-memory harness (mirrors
``rust-client/src/in_memory/validate.rs``): structural validation of the
query DSL's ``FilterExpr`` plus its per-row evaluator and comparison
domains."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from contextlib import suppress
from typing import Any

from ..errors import ErrorCode, RtDbError
from ..schema import TableDef
from ..wire import (
    FilterExpr,
    _FilterAnd,
    _FilterContains,
    _FilterEq,
    _FilterExists,
    _FilterGt,
    _FilterGte,
    _FilterIn,
    _FilterLt,
    _FilterLte,
    _FilterNeq,
    _FilterNot,
    _FilterOlderThan,
    _FilterOr,
)

# SEC-007: hard ceiling on `and`/`or`/`not` nesting in a filter expression.
# Mirrors server `schema/filter.rs::MAX_FILTER_DEPTH`. Depth starts at 1 for
# the top-level expr and increments for each child of And/Or/Not.
MAX_FILTER_DEPTH = 32

# Cap on the values one filter holds in total. Mirrors server
# ``MAX_FILTER_BINDS``.
MAX_FILTER_BINDS = 60_000

# SEC-007: hard ceiling on `in` list length. Mirrors server
# `schema/filter.rs::MAX_IN_VALUES`.
MAX_IN_VALUES = 1000


def _validate_filter(
    expr: FilterExpr, table_def: TableDef, *, allow_relative_time: bool = False
) -> None:
    """Structural + value-kind validation of a ``FilterExpr`` against a table's
    declared fields (the prologue the server runs in ``compile_filter``).
    Raises ``BAD_REQUEST`` for an empty ``and``/``or``/``in``, an unknown field,
    a non-string/number/boolean leaf value, mixed-type ``in`` values, a value
    whose JSON kind does not match the field's declared type (SEC-126), filter
    nesting beyond ``MAX_FILTER_DEPTH``, or an ``in`` list longer than
    ``MAX_IN_VALUES`` (SEC-007). ``allow_relative_time`` admits the
    ``olderThan`` leaf — only the by-query step filters pass ``True`` (server
    ``compile_scan_where``); every read-path caller keeps the default, which
    rejects it there."""
    _validate_filter_at(expr, table_def, allow_relative_time=allow_relative_time, depth=1)
    if _count_filter_values(expr) > MAX_FILTER_BINDS:
        raise RtDbError(
            ErrorCode.BAD_REQUEST, f"filter: at most {MAX_FILTER_BINDS} values in total"
        )


def _count_filter_values(expr: FilterExpr) -> int:
    """The values the server would bind for ``expr``."""
    match expr:
        case _FilterAnd(exprs=exprs) | _FilterOr(exprs=exprs):
            return sum(_count_filter_values(e) for e in exprs)
        case _FilterNot(expr=inner):
            return _count_filter_values(inner)
        case _FilterIn(values=values):
            return len(values)
        case _FilterExists():
            return 0
        case _:
            return 1


def _validate_filter_at(
    expr: FilterExpr, table_def: TableDef, *, allow_relative_time: bool, depth: int
) -> None:
    if depth > MAX_FILTER_DEPTH:
        raise RtDbError(ErrorCode.BAD_REQUEST, f"filter nesting exceeds {MAX_FILTER_DEPTH} levels")
    match expr:
        case _FilterAnd(exprs=exprs) | _FilterOr(exprs=exprs):
            if not exprs:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST, f"{expr.op} filter requires at least one expr"
                )
            for e in exprs:
                _validate_filter_at(
                    e, table_def, allow_relative_time=allow_relative_time, depth=depth + 1
                )
        case _FilterIn(field=fld, values=values):
            if not values:
                raise RtDbError(ErrorCode.BAD_REQUEST, "in filter requires at least one value")
            if len(values) > MAX_IN_VALUES:
                raise RtDbError(ErrorCode.BAD_REQUEST, f"in: at most {MAX_IN_VALUES} values")
            for v in values:
                _check_leaf_value(fld, v, table_def)
            first_kind = _in_value_kind(values[0])
            # An int64 list may mix both spellings: the server converts each
            # value to the declared type before it compares them.
            mixable = _is_int64_field(table_def.fields.get(fld))
            for v in values[1:]:
                if not mixable and _in_value_kind(v) != first_kind:
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST,
                        "in filter values must all be the same type",
                    )
        case (
            _FilterEq(field=fld, value=val)
            | _FilterNeq(field=fld, value=val)
            | _FilterGt(field=fld, value=val)
            | _FilterGte(field=fld, value=val)
            | _FilterLt(field=fld, value=val)
            | _FilterLte(field=fld, value=val)
        ):
            column = None
            if isinstance(expr, _FilterGt | _FilterGte | _FilterLt | _FilterLte):
                from .store import _index_column_type

                if fld not in table_def.fields:
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST, f"filter references unknown field '{fld}'"
                    )
                try:
                    column = _index_column_type(table_def.fields[fld])
                except RtDbError as error:
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST,
                        f"field '{fld}' must be a scalar indexable type for comparison",
                    ) from error
            _check_leaf_value(fld, val, table_def)
            # A string literal or a union of them is a text column, which only
            # a string can be ordered against.
            if column is not None and column.pg == "text" and not isinstance(val, str):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    f"filter on field '{fld}' value kind does not match declared field type",
                )
        case _FilterOlderThan(field=fld, ms=ms):
            # Server validation order (schema.rs validate_filter_expr_fields):
            # context, then ms, then declared field, then numeric type.
            if not allow_relative_time:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    "olderThan filter is only allowed in patchByQuery/deleteByQuery filters",
                )
            if ms < 0:
                raise RtDbError(ErrorCode.BAD_REQUEST, "olderThan ms must be >= 0")
            if fld not in table_def.fields:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST, f"filter references undeclared field '{fld}'"
                )
            ty = table_def.fields[fld]
            if _field_type_tag(ty) == "optional":
                ty = ty.get("inner") if isinstance(ty, dict) else getattr(ty, "inner", None)
            if _field_type_tag(ty) not in ("number", "int64"):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    f"field '{fld}' must be a number or int64 field for olderThan",
                )
        case _FilterNot(expr=inner):
            _validate_filter_at(
                inner, table_def, allow_relative_time=allow_relative_time, depth=depth + 1
            )
        case _FilterContains(field=fld, value=val):
            from .store import _index_column_type

            ty = table_def.fields.get(fld)
            if _field_type_tag(ty) == "optional":
                ty = ty.get("inner") if isinstance(ty, dict) else getattr(ty, "inner", None)
            compatible = False
            if _field_type_tag(ty) == "array":
                element = (
                    ty.get("element") if isinstance(ty, dict) else getattr(ty, "element", None)
                )
                with suppress(RtDbError):
                    compatible = _index_column_type(element).pg == "text"
            if not compatible:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    f"field '{fld}' must be an array-of-strings (or array-of-id) "
                    "field for contains",
                )
            _check_leaf_value(fld, val, table_def)
        case _FilterExists(field=fld):
            if fld not in table_def.fields:
                raise RtDbError(ErrorCode.BAD_REQUEST, f"filter references unknown field '{fld}'")
        case _:
            raise RtDbError(ErrorCode.INTERNAL, "unknown filter op")


def _check_leaf_value(field: str, value: Any, table_def: TableDef) -> None:
    """Unknown-field + SEC-126 kind check for one value-carrying leaf. An
    INDEXED field types its value through the same conversion as index eq binds
    (server ``field_lhs_and_bind`` -> ``eq_bind_for``); a declared but
    non-indexed field kind-checks against its declared type (server
    ``validate_jsonb_comparison_value``)."""
    if field not in table_def.fields:
        raise RtDbError(ErrorCode.BAD_REQUEST, f"filter references unknown field '{field}'")
    # Deferred import: ``store`` imports this module at load time.
    from .store import _coerce_index_value

    if any(field in index.fields for index in table_def.indexes):
        _coerce_index_value(table_def, field, value)
        return
    _validate_jsonb_comparison_value(field, table_def.fields[field], value)
    # ``jsonb_lhs_and_bind``'s String arm: Postgres text cannot carry U+0000
    # (RT-012). Runs after the kind check, mirroring server
    # ``field_lhs_and_bind``'s order.
    if isinstance(value, str) and "\x00" in value:
        raise RtDbError(
            ErrorCode.BAD_REQUEST,
            "filter value contains NUL (U+0000), which Postgres text/jsonb cannot store",
        )


def _validate_jsonb_comparison_value(field: str, ty: Any, value: Any) -> None:
    """SEC-126: reject a value whose JSON kind is incompatible with a declared
    (non-indexed) field's type — a port of server
    ``query/filter.rs::validate_jsonb_comparison_value``. The ``Optional``
    wrapper is unwrapped first; ``string``/``id``/``bytes`` require a JSON
    string, ``number`` a JSON number, ``int64`` a parseable decimal string or
    integral number on both paths since RT-002 closed the old jsonb-path
    asymmetry (the server binds exact ``::int8``/i64 — the old ``::float8``
    cast rounded past 2^53), ``boolean`` a JSON bool; every other field type
    accepts any non-null scalar. Without this, ``gt{field:"note", value:5}``
    on a String field would compile to a per-row cast that errors on the
    first non-numeric stored value."""
    inner = ty
    if _field_type_tag(inner) == "optional":
        inner = ty.get("inner") if isinstance(ty, dict) else getattr(ty, "inner", None)
    tag = _field_type_tag(inner)
    if tag in ("string", "id", "bytes"):
        ok = isinstance(value, str)
    elif tag == "number":
        ok = isinstance(value, float | int) and not isinstance(value, bool)
    elif tag == "int64":
        # RT-002: exact int64 — a parseable decimal string or an integral
        # number, no f64 rounding, same kinds as the indexed path. A
        # non-numeric string or fractional number stays rejected (the server
        # rejects them at bind time).
        from .store import is_int64_string

        ok = (
            is_int64_string(value)
            or (isinstance(value, int) and not isinstance(value, bool))
            or (isinstance(value, float) and value.is_integer())
        )
    elif tag == "boolean":
        ok = isinstance(value, bool)
    else:
        # any / literal / union / array / object / record / vector / null:
        # no reliable static check; accept any scalar (server behavior).
        ok = isinstance(value, str | float | int | bool)
    if not ok:
        raise RtDbError(
            ErrorCode.BAD_REQUEST,
            f"filter on field '{field}' value kind does not match declared field type",
        )


def _in_value_kind(value: Any) -> str:
    if isinstance(value, str):
        return "string"
    if isinstance(value, float | int) and not isinstance(value, bool):
        return "number"
    return "boolean"


def _eval_filter_expr(
    expr: FilterExpr, doc: dict[str, Any], fields: Mapping[str, Any], now: int | None = None
) -> bool:
    """Evaluate a ``FilterExpr`` predicate against a stored doc. The filter
    value's kind picks the comparison domain — string compares the doc field's
    ``->>`` text, number compares it as ``float8``, boolean as ``boolean`` —
    EXCEPT on a declared ``int64`` field, where a string value (the wire form
    the server types as a ``bigint`` bind) compares numerically: decimal
    strings must order ``-605 < -1 < 15``, not lexicographically (ENH-027
    parity fix). A null/absent field never matches (SQL NULL exclusion).
    ``fields`` is the table's declared field map (pass an empty mapping for
    type-less evaluation, e.g. unit tests). ``now`` is the execution clock the
    ``olderThan`` cutoff derives from — the by-query step evaluation passes the
    engine's injected clock; every other caller leaves it ``None``, where an
    ``olderThan`` leaf fail-closes to ``False`` (mirrors the server's
    ``filter_matches`` unreachable arm — validation keeps it off those paths).
    Assumes ``_validate_filter`` passed."""
    match expr:
        case _FilterAnd(exprs=exprs):
            return all(_eval_filter_expr(e, doc, fields, now) for e in exprs)
        case _FilterOr(exprs=exprs):
            return any(_eval_filter_expr(e, doc, fields, now) for e in exprs)
        case _FilterIn(field=fld, values=values):
            return any(_compare_leaf("eq", fld, v, doc, fields) for v in values)
        case (
            _FilterEq(field=fld, value=val)
            | _FilterNeq(field=fld, value=val)
            | _FilterGt(field=fld, value=val)
            | _FilterGte(field=fld, value=val)
            | _FilterLt(field=fld, value=val)
            | _FilterLte(field=fld, value=val)
        ):
            return _compare_leaf(expr.op, fld, val, doc, fields)
        case _FilterNot(expr=inner):
            return not _eval_filter_expr(inner, doc, fields, now)
        case _FilterContains(field=fld, value=val):
            arr = doc.get(fld)
            want = json.dumps(val, sort_keys=True)
            return isinstance(arr, list) and any(json.dumps(v, sort_keys=True) == want for v in arr)
        case _FilterExists(field=fld):
            return doc.get(fld) is not None
        case _FilterOlderThan(field=fld, ms=ms):
            return now is not None and _older_than_matches(doc.get(fld), ms, now, fields.get(fld))
        case _:
            return False


def _older_than_matches(doc_val: Any, ms: int, now: int, ty: Any) -> bool:
    """One ``olderThan`` leaf: ``doc_val < now − ms``, strict. A null, absent,
    boolean, or non-numeric value never matches (SQL NULL / cast failure). A
    declared ``int64`` field holds its decimal-string wire form end to end, so
    string values parse exactly as i64 (``_parse_i64_exact`` — ASCII-strict);
    a ``number`` field's string values parse through the strict decimal
    grammar (``value_expr._NUMERIC_RE``, mirroring ``f64::from_str`` — Python
    ``float()`` alone would accept forms Rust rejects)."""
    if doc_val is None or isinstance(doc_val, bool):
        return False
    cutoff = now - ms
    if isinstance(doc_val, int):
        return doc_val < cutoff
    if isinstance(doc_val, float):
        return math.isfinite(doc_val) and doc_val < cutoff
    if isinstance(doc_val, str):
        if _is_int64_field(ty):
            n = _parse_i64_exact(doc_val)
            return n is not None and n < cutoff
        # Deferred import: value_expr imports this module at load time.
        from .value_expr import _NUMERIC_RE

        s = doc_val.strip()
        if _NUMERIC_RE.fullmatch(s) is None:
            return False
        f = float(s)
        return math.isfinite(f) and f < cutoff
    return False


def _compare_leaf(
    op: str, field: str, filter_value: Any, doc: dict[str, Any], fields: Mapping[str, Any]
) -> bool:
    doc_val = doc.get(field)
    if doc_val is None:
        return False
    # A field with no fixed scalar kind compares by JSON kind, as the server's
    # jsonb comparison does.
    if op in ("eq", "neq") and not _has_scalar_kind(fields.get(field)):
        return _untyped_eq(doc_val, filter_value) == (op == "eq")
    if _is_int64_field(fields.get(field)) and (
        isinstance(filter_value, str)
        or (isinstance(filter_value, int) and not isinstance(filter_value, bool))
        or (isinstance(filter_value, float) and filter_value.is_integer())
    ):
        # RT-002: the server binds int64 filter comparisons (decimal string
        # OR integral number) as exact ``int8``/i64 on both paths. Parse both
        # sides exactly as i64 (i64::MAX is not float-exact); an unparseable
        # value never matches.
        if isinstance(doc_val, str):
            lhs = _parse_i64_exact(doc_val)
        elif isinstance(doc_val, bool):
            lhs = None
        elif isinstance(doc_val, int):
            lhs = doc_val
        elif isinstance(doc_val, float) and doc_val.is_integer():
            lhs = int(doc_val)
        else:
            lhs = None
        if lhs is None:
            return False
        rhs = _parse_i64_exact(filter_value) if isinstance(filter_value, str) else int(filter_value)
        return False if rhs is None else _compare_values(op, lhs, rhs)
    if isinstance(filter_value, str):
        return _compare_values(op, _doc_to_text(doc_val), filter_value)
    if isinstance(filter_value, bool):
        return isinstance(doc_val, bool) and _compare_values(op, doc_val, filter_value)
    if isinstance(filter_value, float | int):
        lhs = _doc_to_number(doc_val)
        if lhs is None:
            return False
        return _compare_values(op, lhs, float(filter_value))
    return False


def _untyped_eq(lhs: Any, rhs: Any) -> bool:
    """Equality on a field with no fixed scalar kind. Two numbers that are both
    integers in stored form compare exactly, any other pair of numbers as doubles."""
    if isinstance(lhs, bool) or isinstance(rhs, bool):
        return lhs is rhs
    if isinstance(lhs, float | int) and isinstance(rhs, float | int):
        # Deferred import: value_expr imports this module at load time.
        from .value_expr import stored_form

        a, b = stored_form(lhs), stored_form(rhs)
        if isinstance(a, int) and isinstance(b, int):
            return a == b
        return float(a) == float(b)
    return lhs == rhs


def _has_scalar_kind(ty: Any) -> bool:
    if ty is None:
        return True
    if _field_type_tag(ty) == "optional":
        ty = ty["inner"] if isinstance(ty, dict) else ty.inner
    return _field_type_tag(ty) in ("string", "id", "bytes", "number", "int64", "boolean")


def _field_type_tag(ty: Any) -> Any:
    """The ``type`` discriminator of a declared field type — a pydantic
    ``FieldType`` instance (production, via ``TableDef.fields``) or the raw
    dict the schema builders emit."""
    if isinstance(ty, dict):
        return ty.get("type")
    return getattr(ty, "type", None)


def _is_int64_field(ty: Any) -> bool:
    """Whether a declared field type is ``int64`` (an ``optional<int64>``
    unwraps to it — mirrors the rust ``is_int64_field`` / the server's
    ``eq_bind_for`` Optional unwrap)."""
    if ty is None:
        return False
    tag = _field_type_tag(ty)
    if tag == "int64":
        return True
    if tag == "optional":
        inner = ty.get("inner") if isinstance(ty, dict) else getattr(ty, "inner", None)
        return _field_type_tag(inner) == "int64"
    return False


_I64_RE = re.compile(r"[+-]?\d+", re.ASCII)


def _parse_i64_exact(s: str) -> int | None:
    """Exact ``i64::from_str`` mirror: an optional ``+``/``-`` sign then one
    or more ASCII digits, within the i64 range. Returns ``None`` when ``s`` is
    not a strict i64 decimal string (unlike store's ordering fallback
    ``_parse_i64``, which maps unparseable to ``i64::MIN``)."""
    if _I64_RE.fullmatch(s) is None:
        return None
    n = int(s)
    return n if -(2**63) <= n <= 2**63 - 1 else None


def _doc_to_text(doc_val: Any) -> str:
    """Mirrors Postgres ``doc->>'field'``: the JSON text of the value."""
    if isinstance(doc_val, bool):
        return "true" if doc_val else "false"
    if isinstance(doc_val, int):
        return str(doc_val)
    if isinstance(doc_val, float):
        if math.isfinite(doc_val) and doc_val == int(doc_val) and abs(doc_val) <= 2**53:
            return str(int(doc_val))
        return json.dumps(doc_val)
    if isinstance(doc_val, str):
        return doc_val
    return json.dumps(doc_val)


def _doc_to_number(doc_val: Any) -> float | None:
    """Mirrors Postgres ``(doc->>'field')::float8``: a finite number, or a parsed
    numeric string."""
    if isinstance(doc_val, bool):
        return None
    if isinstance(doc_val, float | int):
        f = float(doc_val)
        return f if math.isfinite(f) else None
    if isinstance(doc_val, str):
        s = doc_val.strip()
        if not s:
            return None
        try:
            f = float(s)
        except ValueError:
            return None
        return f if math.isfinite(f) else None
    return None


def _compare_values(op: str, lhs: Any, rhs: Any) -> bool:
    if op == "eq":
        return lhs == rhs
    if op == "neq":
        return lhs != rhs
    if op == "gt":
        return lhs > rhs
    if op == "gte":
        return lhs >= rhs
    if op == "lt":
        return lhs < rhs
    if op == "lte":
        return lhs <= rhs
    return False
